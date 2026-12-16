//! Receiver state (`Core`): sources, tables T1-T4, data path, manifest fetch, loss recovery, liveness, exit rules.
//! Everything here runs under the single `Mutex<Core>`; methods mirror udp.py's `Receiver` one to one.
use super::files::FileCache;
use super::{err, event, inc, log, Cfg, Res, Stats, VerifyQ};
use crate::manifest::*;
use crate::wire::*;
use crate::{dbg_line, xtrace};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{mpsc, Arc};

/// A finished receiver waits this long (s) for a re-asked DONE when `--exit-after idle:0` disables idle.
const DONE_LINGER: f64 = 5.0;

/// Piece hashes are uniformly random already: use their first 8 bytes as the table hash.
#[derive(Default)]
pub struct PrefixHasher(u64);
impl Hasher for PrefixHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, b: &[u8]) {
        let mut v = 0u64;
        for (i, x) in b.iter().take(8).enumerate() {
            v |= (*x as u64) << (8 * i);
        }
        self.0 ^= v;
    }
}
type HMap<V> = HashMap<Hash, V, BuildHasherDefault<PrefixHasher>>;

// ── per-source immutable data ──────────────────────────────────────────

pub struct SrcInfo {
    pub idx: u32,
    pub label: String,
    pub save_root: PathBuf,
    pub paths: Vec<PathBuf>,
    pub fsizes: Vec<u64>,
    pub offsets: Vec<u64>,
    pub piece_size: u64,
    pub piece_count: u64,
    pub size: u64,
    pub pieces: Vec<u8>,
    pub cpp: u64,
    pub target: u64,
    pub hasher: PieceHasher,
    pub hash_mode: String,
    pub full_hash: Option<Vec<u8>>,
}

impl SrcInfo {
    pub fn ph(&self, pid: u64) -> Hash {
        let o = pid as usize * 32;
        let mut h = [0u8; 32];
        h.copy_from_slice(&self.pieces[o..o + 32]);
        h
    }
    pub fn piece_len(&self, pid: u64) -> u64 {
        self.piece_size.min(self.size - pid * self.piece_size)
    }
    /// Write `data` at a stream offset, split across files (`Source.write_at`).
    pub fn write_at(&self, files: &FileCache, stream_off: u64, data: &[u8]) -> io::Result<()> {
        if self.paths.is_empty() {
            return Ok(()); // @discard
        }
        let (mut got, total) = (0usize, data.len());
        while got < total {
            let pos = stream_off + got as u64;
            let idx = self.offsets.partition_point(|o| *o <= pos);
            if idx == 0 {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("stream offset {pos} outside any file")));
            }
            let idx = idx - 1;
            let local = pos - self.offsets[idx];
            let avail = self.fsizes[idx].saturating_sub(local);
            if avail == 0 {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("stream offset {pos} outside any file")));
            }
            let take = ((total - got) as u64).min(avail) as usize;
            files.write(&self.paths[idx], local, &data[got..got + take])?;
            got += take;
        }
        Ok(())
    }
    fn tombstone(&self) -> SrcInfo {
        SrcInfo {
            idx: self.idx,
            label: self.label.clone(),
            save_root: self.save_root.clone(),
            paths: vec![],
            fsizes: vec![],
            offsets: vec![],
            piece_size: self.piece_size,
            piece_count: 0,
            size: 0,
            pieces: vec![],
            cpp: self.cpp,
            target: self.target,
            hasher: self.hasher.clone(),
            hash_mode: String::new(),
            full_hash: None,
        }
    }
}

// ── buffers ────────────────────────────────────────────────────────────

pub struct PieceBuf {
    pub src: u32,
    pub pid: u32,
    pub nb: u32,
    pub data: Vec<u8>,
    bits: Vec<u64>,
    pub n_arr: u32,
    pub last_t: f64,
    pub addr: SocketAddr,
    pub info: Arc<SrcInfo>,
}

impl PieceBuf {
    fn has(&self, ci: u32) -> bool {
        self.bits[(ci >> 6) as usize] >> (ci & 63) & 1 != 0
    }
    fn set(&mut self, ci: u32) {
        self.bits[(ci >> 6) as usize] |= 1u64 << (ci & 63);
        self.n_arr += 1;
    }
}

// ── slots, sources, fetch ──────────────────────────────────────────────

/// Table 2 row.
pub struct Slot {
    pub label: String,
    pub save_path: PathBuf,
    pub ip: Option<SocketAddr>,
    pub src: Option<usize>,
    pub retired: bool,
    pub auto: bool,
}

impl Slot {
    pub fn new(label: &str, save_path: PathBuf, auto: bool) -> Slot {
        Slot { label: label.to_string(), save_path, ip: None, src: None, retired: false, auto }
    }
}

#[derive(PartialEq, Clone, Copy)]
pub enum Fin {
    Idle,
    Running,
    Ok,
}

pub struct Source {
    pub info: Arc<SrcInfo>,
    pub slot: usize,
    pub retired: bool,
    pub tab4: Vec<u8>,
    pub n_written: u64,
    pub inflight: HashMap<u32, PieceBuf>,
    pub peers: HashSet<SocketAddr>,
    pub last_peer: Option<SocketAddr>,
    pub done_at: Option<f64>,
    pub done_left: u32,
    pub next_done: f64,
    pub notified: bool,
    pub redone: bool,
    pub last_redone: f64,
    pub dead: bool,
    pub terminal: bool,
    pub last_act: f64,
    pub last_ping: f64,
    pub ping_seq: u32,
    pub outstanding: HashMap<u32, (f64, u32)>,
    pub parked: BTreeSet<u32>,
    pub failed: BTreeSet<u32>,
    pub bad_verify: HashMap<u32, u32>,
    pub lastmile_t: Option<f64>,
    pub last_info_t: f64,
    pub scan_pos: u64,
    pub gap_peak: f64,
    pub last_req_t: f64,
    pub fatal_left: u32,
    pub fail_next: f64,
    pub low: u64,
    pub pending: Vec<u32>,
    pub last_mnck: f64,
    pub max_seen: i64,
    pub got_first: bool,
    pub last_data_t: f64,
    pub last_ack: HashMap<u32, f64>,
    pub fin: Fin,
}

impl Source {
    fn new(info: Arc<SrcInfo>, slot: usize, now: f64) -> Source {
        Source {
            tab4: vec![0u8; info.piece_count as usize],
            info,
            slot,
            retired: false,
            n_written: 0,
            inflight: HashMap::new(),
            peers: HashSet::new(),
            last_peer: None,
            done_at: None,
            done_left: 0,
            next_done: 0.0,
            notified: false,
            redone: false,
            last_redone: 0.0,
            dead: false,
            terminal: false,
            last_act: now,
            last_ping: 0.0,
            ping_seq: 0,
            outstanding: HashMap::new(),
            parked: BTreeSet::new(),
            failed: BTreeSet::new(),
            bad_verify: HashMap::new(),
            lastmile_t: None,
            last_info_t: now,
            scan_pos: 0,
            gap_peak: 0.0,
            last_req_t: -1e9,
            fatal_left: 0,
            fail_next: 0.0,
            low: 0,
            pending: Vec::new(),
            last_mnck: now,
            max_seen: -1,
            got_first: false,
            last_data_t: now,
            last_ack: HashMap::new(),
            fin: Fin::Idle,
        }
    }
    pub fn has(&self, pid: u32) -> bool {
        self.tab4[pid as usize] != 0
    }
    /// Atomic test-and-set (we hold the Core lock).
    pub fn tab4_add(&mut self, pid: u32) -> bool {
        if self.tab4[pid as usize] != 0 {
            return false;
        }
        self.tab4[pid as usize] = 1;
        self.n_written += 1;
        true
    }
    pub fn complete(&self) -> bool {
        self.n_written + self.failed.len() as u64 >= self.info.target
    }
    pub fn all_written(&self) -> bool {
        self.n_written >= self.info.target
    }
    pub fn clear_state(&mut self, pid: u32) {
        self.outstanding.remove(&pid);
        self.parked.remove(&pid);
        self.failed.remove(&pid);
        self.bad_verify.remove(&pid);
    }
    fn next_unwritten(&self, start: u64, end: u64) -> Option<u64> {
        let (s, e) = (start as usize, (end as usize).min(self.tab4.len()));
        if s >= e {
            return None;
        }
        self.tab4[s..e].iter().position(|b| *b == 0).map(|p| (s + p) as u64)
    }
}

#[derive(PartialEq, Clone, Copy)]
enum Phase {
    Polite,
    Hard,
    Forbidden,
    Rejected,
}

/// Manifest-fetch state for one unbound peer.
struct Fetch {
    phase: Phase,
    first_req: Option<f64>,
    last_req: f64,
    last_mf: f64,
    last_creq: f64,
    need_t: f64,
    chunks: Option<HashMap<u32, Vec<u8>>>,
    nbytes: u64,
    maxid: u32,
    total_n: Option<u32>,
    term_hash: Option<Hash>,
    forbid_t: Option<f64>,
    last_forbid: f64,
    done: bool,
}

impl Fetch {
    fn new() -> Fetch {
        Fetch {
            phase: Phase::Polite,
            first_req: None,
            last_req: -1e9,
            last_mf: -1e9,
            last_creq: -1e9,
            need_t: 1e18,
            chunks: None,
            nbytes: 0,
            maxid: 0,
            total_n: None,
            term_hash: None,
            forbid_t: None,
            last_forbid: -1e9,
            done: false,
        }
    }
    /// `total_n or maxid`: how many chunks the manifest has (0 = unknown).
    fn n_chunks(&self) -> u32 {
        match self.total_n {
            Some(n) if n > 0 => n,
            _ => self.maxid,
        }
    }
    fn first_missing(&self, limit: usize) -> Vec<u32> {
        let Some(ch) = &self.chunks else { return vec![] };
        let mut v = Vec::new();
        for i in 1..=self.n_chunks() {
            if !ch.contains_key(&i) {
                v.push(i);
                if v.len() >= limit {
                    break;
                }
            }
        }
        v
    }
}

enum Rows {
    One(u32, u32),
    Many(Vec<(u32, u32)>),
}

// ── send helper ────────────────────────────────────────────────────────

/// NACK and MNCK echo the address they are sent to (`to`, protocol rev 2).
pub fn tx(sock: &UdpSocket, addr: SocketAddr, op: u8, payload: &[u8]) {
    let to = if op == OP_NACK || op == OP_MNCK { Some(addr_to_wire(&addr)) } else { None };
    let frame = pack_ctrl(op, payload, to.as_deref());
    match sock.send_to(&frame, addr) {
        Ok(_) => xtrace!("tx {} -> {} payload={}B", op_name(op), fmt_addr(&addr), payload.len()),
        Err(e) => xtrace!("tx {} -> {} FAILED {e}", op_name(op), fmt_addr(&addr)),
    }
}

// ── Core ───────────────────────────────────────────────────────────────

pub struct Core {
    pub cfg: Arc<Cfg>,
    pub sock: Arc<UdpSocket>,
    pub st: Arc<Stats>,
    pub vq: Arc<VerifyQ>,
    pub files: Arc<FileCache>,
    pub res_tx: mpsc::Sender<Res>,
    pub slots: Vec<Slot>,
    pub srcs: Vec<Source>,
    t1: HMap<Rows>,
    multi: HashSet<Hash>,
    pub dups: HashSet<Hash>,
    pub dup_written: HashSet<Hash>,
    t3: HMap<HashMap<(u32, u32), HashSet<SocketAddr>>>,
    peer_srcs: HashMap<SocketAddr, Vec<u32>>,
    fetch: HashMap<SocketAddr, Fetch>,
    claimed: HashMap<PathBuf, String>,
    pub max_alive: usize,
    pub alive: usize,
    last_drop_t: f64,
    pub fatal: Option<String>,
    fatal_all: bool,
    dead_addrs: HashSet<SocketAddr>,
    after_death_t: HashMap<SocketAddr, f64>,
    bad_by_addr: HashMap<SocketAddr, u32>,
    good_addrs: HashSet<SocketAddr>,
    forbid_addrs: HashSet<SocketAddr>,
    forbid_q: Vec<SocketAddr>,
    last_rx: f64,
    first_rx_t: f64,
    pub last_progress: f64,
    got_first: bool,
    last_prog: f64,
    nsaved: u32,
    samples: VecDeque<(f64, u64, u64)>,
    last_sample: f64,
    retired: Vec<(String, u64, u64)>,
    pool: Vec<Vec<u8>>,
}

impl Core {
    pub fn new(cfg: Arc<Cfg>, sock: Arc<UdpSocket>, st: Arc<Stats>, vq: Arc<VerifyQ>, files: Arc<FileCache>, res_tx: mpsc::Sender<Res>, slots: Vec<Slot>) -> Core {
        let now = crate::util::now();
        Core {
            max_alive: cfg.recv_limit.max(1) as usize,
            cfg,
            sock,
            st,
            vq,
            files,
            res_tx,
            slots,
            srcs: Vec::new(),
            t1: HMap::default(),
            multi: HashSet::new(),
            dups: HashSet::new(),
            dup_written: HashSet::new(),
            t3: HMap::default(),
            peer_srcs: HashMap::new(),
            fetch: HashMap::new(),
            claimed: HashMap::new(),
            alive: 0,
            last_drop_t: -1e9,
            fatal: None,
            fatal_all: false,
            dead_addrs: HashSet::new(),
            after_death_t: HashMap::new(),
            bad_by_addr: HashMap::new(),
            good_addrs: HashSet::new(),
            forbid_addrs: HashSet::new(),
            forbid_q: Vec::new(),
            last_rx: now,
            first_rx_t: now,
            last_progress: now,
            got_first: false,
            last_prog: 0.0,
            nsaved: 0,
            samples: VecDeque::new(),
            last_sample: 0.0,
            retired: Vec::new(),
            pool: Vec::new(),
        }
    }

    pub fn slot_labels(&self) -> Vec<String> {
        self.slots.iter().map(|s| s.label.clone()).collect()
    }
    pub fn prebound_labels(&self) -> Vec<String> {
        self.active().map(|s| self.slots[s.slot].label.clone()).collect()
    }
    pub fn has_addr_filter(&self) -> bool {
        !self.dead_addrs.is_empty() || !self.forbid_addrs.is_empty()
    }
    fn active(&self) -> impl Iterator<Item = &Source> {
        self.srcs.iter().filter(|s| !s.retired)
    }
    fn active_idx(&self) -> Vec<usize> {
        (0..self.srcs.len()).filter(|i| !self.srcs[*i].retired).collect()
    }
    pub fn send(&self, addr: SocketAddr, op: u8, payload: &[u8]) {
        tx(&self.sock, addr, op, payload);
    }
    fn label(&self, si: usize) -> &str {
        &self.srcs[si].info.label
    }

    // -- tables ----------------------------------------------------------

    /// Build a Source, append its rows to T1, create its files (`_register`).
    pub fn register(&mut self, slot_i: usize, m: &Manifest) -> Result<usize, String> {
        m.engine_supported()?;
        let slot = &self.slots[slot_i];
        // "@discard[/label]": no paths, so nothing is created, written or claimed; pieces are still hash-checked
        let discard = slot.save_path.starts_with("@discard");
        let save_root = if discard { slot.save_path.clone() } else { resolve_save_root(&slot.save_path, &m.files) };
        let paths = if discard { Vec::new() } else { check_paths(&save_root, &m.files)? };
        let canon: Vec<PathBuf> = paths.iter().map(|p| canon_path(p)).collect();
        for c in &canon {
            if let Some(owner) = self.claimed.get(c) {
                return Err(format!("save-path collision: {c:?} is claimed by source {owner:?} and source {:?}; give them distinct roots", slot.label));
            }
        }
        let seg = self.cfg.seg;
        let cpp = m.piece_size.div_ceil(seg);
        if m.piece_count.saturating_mul(cpp) >= 1u64 << 32 {
            return Err("block_id would overflow uint32; raise --segment-size or use bigger pieces".into());
        }
        // spec 8.4: non-destructive precreate
        for (p, f) in paths.iter().zip(&m.files) {
            if let Some(d) = p.parent() {
                std::fs::create_dir_all(d).map_err(|e| format!("{}: {e}", d.display()))?;
            }
            let want = f.size;
            match std::fs::metadata(p) {
                Ok(md) => {
                    if md.len() != want {
                        std::fs::OpenOptions::new().write(true).open(p).and_then(|fh| fh.set_len(want)).map_err(|e| format!("{}: {e}", p.display()))?;
                    }
                }
                Err(_) => {
                    std::fs::File::create(p).and_then(|fh| fh.set_len(want)).map_err(|e| format!("{}: {e}", p.display()))?;
                }
            }
        }
        let idx = self.srcs.len() as u32;
        let target = if self.cfg.max_pieces > 0 { m.piece_count.min(self.cfg.max_pieces) } else { m.piece_count };
        let info = Arc::new(SrcInfo {
            idx,
            label: slot.label.clone(),
            save_root,
            paths,
            fsizes: m.files.iter().map(|f| f.size).collect(),
            offsets: m.files.iter().map(|f| f.offset).collect(),
            piece_size: m.piece_size,
            piece_count: m.piece_count,
            size: m.size,
            pieces: m.pieces.clone(),
            cpp,
            target,
            hasher: m.hasher(),
            hash_mode: m.hash_mode.clone(),
            full_hash: m.full_hash.clone(),
        });
        for pid in 0..m.piece_count as u32 {
            let h = info.ph(pid as u64);
            match self.t1.remove(&h) {
                None => {
                    self.t1.insert(h, Rows::One(idx, pid));
                }
                Some(cur) => {
                    let mut rows = match cur {
                        Rows::One(s, p) => vec![(s, p)],
                        Rows::Many(v) => v,
                    };
                    self.dups.insert(h);
                    if rows.iter().any(|(s, _)| *s != idx) {
                        self.multi.insert(h);
                    }
                    rows.push((idx, pid));
                    self.t1.insert(h, Rows::Many(rows));
                }
            }
        }
        for c in canon {
            self.claimed.insert(c, self.slots[slot_i].label.clone());
        }
        self.srcs.push(Source::new(info, slot_i, crate::util::now()));
        if discard {
            self.srcs[idx as usize].fin = Fin::Ok; // nothing to re-read
        }
        self.slots[slot_i].src = Some(idx as usize);
        let maxcpp = self.active().map(|s| s.info.cpp).max().unwrap_or(1);
        let buf = (maxcpp * seg).max(1);
        let cap = if self.cfg.max_inflight > 0 { self.cfg.max_inflight } else { 1 << 30 };
        self.max_alive = (cap.min(self.cfg.recv_limit / buf)).max(1) as usize;
        Ok(idx as usize)
    }

    fn prune(&mut self, h: &Hash, si: u32, pid: u32) {
        let Some(cur) = self.t1.remove(h) else { return };
        match cur {
            Rows::One(s, p) => {
                if !(s == si && p == pid) {
                    self.t1.insert(*h, Rows::One(s, p));
                }
            }
            Rows::Many(v) => {
                let new: Vec<(u32, u32)> = v.into_iter().filter(|r| !(r.0 == si && r.1 == pid)).collect();
                match new.len() {
                    0 => {}
                    1 => {
                        self.t1.insert(*h, Rows::One(new[0].0, new[0].1));
                    }
                    _ => {
                        self.t1.insert(*h, Rows::Many(new));
                    }
                }
            }
        }
    }

    /// Table 3 (sparse: shared hashes only; rows exist once received).
    fn mark_received(&mut self, h: &Hash, si: u32, pid: u32, addr: SocketAddr) {
        if self.multi.contains(h) {
            self.t3.entry(*h).or_default().entry((si, pid)).or_default().insert(addr);
        }
    }

    fn free_slot(&mut self) -> Option<usize> {
        let free = self.slots.iter().position(|s| s.src.is_none() && !s.retired);
        if free.is_some() || !self.cfg.open_ended {
            return free;
        }
        // no ceiling: one spare slot, made when needed
        let n = self.slots.len();
        self.slots.push(Slot::new(&format!("auto{}", n + 1), self.cfg.save_path.clone().unwrap_or_default(), true));
        Some(n)
    }

    /// `--max-sources`: the slot takes the sender's IP as its label (path-unsafe characters become `_`), unique via -2, -3..
    fn name_auto_slot(&mut self, slot_i: usize, addr: SocketAddr) {
        let base: String = addr.ip().to_string().chars().map(|c| if c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-' { c } else { '_' }).collect();
        let used: HashSet<&str> = self.slots.iter().enumerate().filter(|(i, _)| *i != slot_i).map(|(_, s)| s.label.as_str()).collect();
        let (mut label, mut n) = (base.clone(), 1);
        while used.contains(label.as_str()) {
            n += 1;
            label = format!("{base}-{n}");
        }
        let multi = self.slots.len() > 1 || self.cfg.open_ended;
        let sp = self.cfg.save_path.clone().unwrap_or_default();
        let slot = &mut self.slots[slot_i];
        slot.save_path = if multi { sp.join(&label) } else { sp };
        slot.label = label;
    }

    fn nrows(&self, h: &Hash) -> usize {
        match self.t1.get(h) {
            None => 0,
            Some(Rows::One(..)) => 1,
            Some(Rows::Many(v)) => v.len(),
        }
    }

    /// Duplicate delivery of a written piece: ACK, at most 1/s per piece.
    fn reack(&mut self, si: u32, pid: u32, now: f64) {
        let s = &mut self.srcs[si as usize];
        if now - s.last_ack.get(&pid).copied().unwrap_or(0.0) > 1.0 {
            if s.last_ack.len() > 50000 {
                s.last_ack.clear();
            }
            s.last_ack.insert(pid, now);
            let _ = self.res_tx.send(Res::Ok(si, pid));
        }
    }

    // -- control in ------------------------------------------------------

    pub fn on_ctrl(&mut self, op: u8, payload: &[u8], addr: SocketAddr, now: f64) {
        xtrace!("ctrl {} from {} payload={}B", op_name(op), fmt_addr(&addr), payload.len());
        self.last_rx = now;
        if !self.got_first {
            self.got_first = true;
            self.first_rx_t = now;
            self.last_progress = now;
        }
        if op == OP_PING && payload.len() == 4 {
            self.send(addr, OP_PONG, payload);
        } else if op == OP_DEATH {
            self.dead_addrs.insert(addr);
        }
        for s in self.srcs.iter_mut().filter(|s| !s.retired) {
            if s.peers.contains(&addr) {
                if op == OP_PONG {
                    s.last_act = now;
                }
                if s.all_written() {
                    s.redone = true;
                }
            }
        }
    }

    pub fn note_bad(&mut self, addr: SocketAddr) {
        if self.bad_by_addr.len() > 4096 && !self.bad_by_addr.contains_key(&addr) {
            self.bad_by_addr.clear(); // bound spoofed-source growth
        }
        let c = self.bad_by_addr.entry(addr).or_insert(0);
        *c += 1;
        if *c >= 256 && !self.good_addrs.contains(&addr) && !self.forbid_addrs.contains(&addr) {
            self.forbid_addrs.insert(addr);
            self.forbid_q.push(addr);
        }
    }

    /// First-contact binding (Table 2) + revival bookkeeping.
    fn touch(&mut self, si: u32, addr: SocketAddr, now: f64) {
        let i = si as usize;
        if !self.srcs[i].peers.contains(&addr) {
            self.srcs[i].peers.insert(addr);
            let slot_i = self.srcs[i].slot;
            if self.slots[slot_i].ip.is_none() {
                self.slots[slot_i].ip = Some(addr);
            }
            let v = self.peer_srcs.entry(addr).or_default();
            if !v.contains(&si) {
                v.push(si);
            }
            event("peer_bound", json!({"source": self.label(i), "peer": format!("{}:{}", addr.ip(), addr.port())}));
            dbg_line!("peer {} bound to source {:?} (first datagram that matched one of its pieces)", fmt_addr(&addr), self.label(i));
        }
        let s = &mut self.srcs[i];
        s.last_peer = Some(addr);
        s.last_act = now;
        if s.dead {
            s.dead = false;
            let l = s.info.label.clone();
            dbg_line!("live {l}: data from {} -> REVIVED", fmt_addr(&addr));
            log(&format!("source {l:?} revived"));
            event("source_revived", json!({ "source": l }));
        }
        let s = &mut self.srcs[i];
        if s.terminal {
            s.terminal = false; // a peer that did not send DEATH
        }
        if s.all_written() {
            s.redone = true;
        }
    }

    // -- data in -----------------------------------------------------------

    /// Pre-lock filter for datagrams from an address that sent DEATH / was forbidden. true = drop.
    pub fn filter_addr(&mut self, addr: SocketAddr, now: f64) -> bool {
        if !self.dead_addrs.is_empty() && self.dead_addrs.contains(&addr) {
            inc(&self.st.after_death); // spec I: terminal, no revival
            if now - self.after_death_t.get(&addr).copied().unwrap_or(0.0) > 5.0 {
                self.after_death_t.insert(addr, now);
                err(&format!("warn: data from {}:{} after its DEATH frame; dropped", addr.ip(), addr.port()));
            }
            return true;
        }
        !self.forbid_addrs.is_empty() && self.forbid_addrs.contains(&addr)
    }

    /// A CRC-checked data datagram `d` (header already parsed).
    pub fn on_data(&mut self, d: &[u8], hdr: &DataHdr, addr: SocketAddr, now: f64) {
        self.last_rx = now;
        if !self.got_first {
            self.got_first = true;
            self.first_rx_t = now;
            self.last_progress = now;
        }
        let (h, bid, dlen) = (hdr.hash, hdr.block_id, hdr.data_len);
        let payload = &d[HDR_SIZE..HDR_SIZE + dlen];
        let hit = match self.t1.get(&h) {
            None => None,
            Some(Rows::One(s, p)) => Some(vec![(*s, *p)]),
            Some(Rows::Many(v)) => Some(v.clone()),
        };
        xtrace!("data hash {:02x}{:02x}.. block {bid} len {dlen}: T1 {}", h[0], h[1], if hit.is_none() { "MISS" } else { "hit" });
        let Some(rows) = hit else {
            self.miss(&h, bid, d, dlen, addr, now);
            return;
        };
        // the block_id range selects the row; no division by cpp
        let mut m: Vec<(u32, u32)> = rows
            .into_iter()
            .filter(|(s, pid)| {
                let cpp = self.srcs[*s as usize].info.cpp;
                (*pid as u64) * cpp <= bid as u64 && (bid as u64) < (*pid as u64 + 1) * cpp
            })
            .collect();
        if m.is_empty() {
            inc(&self.st.bad_index);
            self.note_bad(addr);
            return;
        }
        if m.len() > 1 {
            // same content in several sources: prefer the sources this peer already feeds
            if let Some(bound) = self.peer_srcs.get(&addr) {
                let pref: Vec<(u32, u32)> = m.iter().copied().filter(|r| bound.contains(&r.0)).collect();
                if !pref.is_empty() {
                    m = pref;
                }
            }
        }
        for (si, pid) in m {
            let cpp = self.srcs[si as usize].info.cpp;
            self.accept(si, pid, (bid as u64 - pid as u64 * cpp) as u32, &h, dlen, payload, addr, now);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn accept(&mut self, si: u32, pid: u32, ci: u32, h: &Hash, dlen: usize, payload: &[u8], addr: SocketAddr, now: f64) {
        let seg = self.cfg.seg;
        let (target, plen) = {
            let i = &self.srcs[si as usize].info;
            (i.target, i.piece_len(pid as u64))
        };
        if pid as u64 >= target {
            inc(&self.st.bad_index);
            return;
        }
        let nb = plen.div_ceil(seg) as u32;
        if ci >= nb {
            inc(&self.st.bad_index);
            self.note_bad(addr);
            return;
        }
        if dlen as u64 != seg.min(plen - ci as u64 * seg) {
            inc(&self.st.bad_len);
            self.note_bad(addr);
            return;
        }
        self.good_addrs.insert(addr);
        self.touch(si, addr, now);
        let rw = self.cfg.reply_window;
        let s = &mut self.srcs[si as usize];
        if s.got_first && now - s.last_req_t > rw {
            // adaptive quiet threshold (RTO-style): learn the sender's OWN cadence; an arrival right after one of our
            // requests is a reply, its gap was set by our request interval, and counting it would stretch the threshold
            let g = now - s.last_data_t;
            s.gap_peak = g.max(s.gap_peak * 0.995);
        }
        s.last_data_t = now;
        s.got_first = true;
        if s.has(pid) {
            inc(&self.st.dup_blocks);
            self.reack(si, pid, now);
            return;
        }
        if let Some(rows) = self.t3.get(h) {
            if rows.get(&(si, pid)).map(|x| !x.is_empty()).unwrap_or(false) {
                inc(&self.st.dup_blocks); // T3: this chunk was already delivered
                return;
            }
        }
        if !self.srcs[si as usize].inflight.contains_key(&pid) {
            if self.alive >= self.max_alive {
                inc(&self.st.dropped);
                self.last_drop_t = now;
                xtrace!("blk piece {pid} chunk {ci}: DROPPED, no free buffer ({}/{})", self.alive, self.max_alive);
                return;
            }
            let need = nb as usize * seg as usize;
            let mut data = self.pool.pop().unwrap_or_default();
            if data.len() < need {
                data.resize(need, 0);
            }
            let info = self.srcs[si as usize].info.clone();
            self.srcs[si as usize].inflight.insert(pid, PieceBuf { src: si, pid, nb, data, bits: vec![0u64; (nb as usize).div_ceil(64)], n_arr: 0, last_t: now, addr, info });
            self.alive += 1;
        }
        let s = &mut self.srcs[si as usize];
        let pb = s.inflight.get_mut(&pid).unwrap();
        if pb.has(ci) {
            inc(&self.st.dup_blocks);
            pb.last_t = now;
            return; // duplicate: learned nothing
        }
        let off = ci as usize * seg as usize;
        pb.data[off..off + dlen].copy_from_slice(payload);
        pb.set(ci);
        pb.last_t = now;
        pb.addr = addr;
        let done = pb.n_arr == pb.nb;
        xtrace!("blk piece {pid} chunk {ci}: NEW ({}/{}){}", pb.n_arr, pb.nb, if done { " -> complete, to verify" } else { "" });
        let complete = if done { s.inflight.remove(&pid) } else { None };
        // information gain: the only thing that resets --exit-after nprogress, and it answers outstanding requests
        self.last_progress = now;
        let s = &mut self.srcs[si as usize];
        s.last_info_t = now;
        if !s.outstanding.is_empty() || !s.parked.is_empty() {
            if let Some(o) = s.outstanding.get_mut(&pid) {
                o.1 = 1; // a reply: consecutive-miss count restarts
            } else if s.parked.remove(&pid) {
                s.outstanding.insert(pid, (now, 1)); // it is moving again
            }
        }
        inc(&self.st.accepted);
        let b = pid as i64 * s.info.cpp as i64 + ci as i64;
        if b > s.max_seen {
            s.max_seen = b;
        }
        if let Some(pb) = complete {
            self.vq.push(pb);
        }
    }

    // -- Table 1 miss: pruned (written) pieces, manifest chunks, strangers --

    /// After a T1 miss: T3, then each source's own piece table (see udp.py `_resolve_pruned`).
    fn resolve_pruned(&mut self, h: &Hash, bid: u32, addr: SocketAddr, now: f64) -> bool {
        let mut cands: Vec<(u32, u32)> = Vec::new();
        if let Some(rows3) = self.t3.get(h) {
            for (sidx, pid) in rows3.keys() {
                if let Some(s) = self.srcs.get(*sidx as usize).filter(|s| !s.retired) {
                    let cpp = s.info.cpp;
                    if (*pid as u64) * cpp <= bid as u64 && (bid as u64) < (*pid as u64 + 1) * cpp {
                        cands.push((*sidx, *pid));
                    }
                }
            }
        }
        if cands.is_empty() {
            let bound: Vec<u32> = self.peer_srcs.get(&addr).cloned().unwrap_or_default();
            let order: Vec<u32> = bound.iter().copied().chain((0..self.srcs.len() as u32).filter(|i| !self.srcs[*i as usize].retired && !bound.contains(i))).collect();
            for si in order {
                let s = &self.srcs[si as usize];
                if s.retired {
                    continue;
                }
                let pid = bid as u64 / s.info.cpp;
                if pid < s.info.piece_count && s.info.ph(pid) == *h && s.has(pid as u32) {
                    cands.push((si, pid as u32));
                    if bound.contains(&si) {
                        break;
                    }
                }
            }
        }
        if cands.is_empty() {
            return false;
        }
        for (si, pid) in cands {
            self.touch(si, addr, now);
            inc(&self.st.dup_blocks);
            self.reack(si, pid, now);
        }
        true
    }

    fn miss(&mut self, h: &Hash, bid: u32, d: &[u8], dlen: usize, addr: SocketAddr, now: f64) {
        if is_manifest_magic(h) {
            self.mf_chunk(addr, bid, d, dlen, now);
            return;
        }
        let terminator = self.fetch.get(&addr).map(|f| f.chunks.is_some() && !f.done).unwrap_or(false) && bid == 0 && (dlen == 0 || dlen == 4);
        if terminator {
            // Before the manifest is known it is indistinguishable from piece 0's first chunk; the hash check in
            // try_assemble tells them apart. An absurd chunk count is not a terminator.
            let n = if dlen == 4 { Some(u32::from_be_bytes([d[44], d[45], d[46], d[47]])) } else { None };
            if n.map(|n| n <= MAX_MANIFEST_CHUNKS).unwrap_or(true) {
                let f = self.fetch.get_mut(&addr).unwrap();
                f.term_hash = Some(*h);
                f.total_n = n;
                self.try_assemble(addr, now);
                return;
            }
        }
        if self.resolve_pruned(h, bid, addr, now) {
            return;
        }
        inc(&self.st.unknown_hash);
        if self.peer_srcs.contains_key(&addr) || self.free_slot().is_none() {
            self.note_bad(addr); // bound peer: drop
            return;
        }
        // unbound peer, unknown hash -> manifest request (rate-limited)
        if !self.fetch.contains_key(&addr) {
            if self.fetch.len() >= 64 {
                return;
            }
            self.fetch.insert(addr, Fetch::new());
        }
        let f = self.fetch.get_mut(&addr).unwrap();
        if f.done {
            return;
        }
        if matches!(f.phase, Phase::Hard | Phase::Forbidden | Phase::Rejected) {
            if f.phase == Phase::Hard && now - f.need_t < 1.0 {
                return; // grace: data already in flight
            }
            if now - f.last_forbid >= 1.0 {
                f.last_forbid = now;
                tx(&self.sock, addr, OP_FORBIDDEN, &[]);
                match f.forbid_t {
                    None => {
                        f.forbid_t = Some(now);
                        if f.phase == Phase::Hard {
                            f.phase = Phase::Forbidden;
                        }
                    }
                    Some(t) => {
                        if now - t > 2.0 {
                            self.fatal_all = true; // peer ignores FORBIDDEN
                        }
                    }
                }
            }
            return;
        }
        if now - f.last_req >= 1.0 && now - f.last_mf >= 2.0 {
            if f.first_req.is_none() {
                f.first_req = Some(now);
            }
            f.last_req = now;
            dbg_line!("fetch unknown hash from unbound peer {}: NACK 'manifest'", fmt_addr(&addr));
            tx(&self.sock, addr, OP_NACK, &NACK_MANIFEST);
        }
    }

    // -- manifest fetch (receiver side) --------------------------------------

    fn mf_chunk(&mut self, addr: SocketAddr, bid: u32, d: &[u8], dlen: usize, now: f64) {
        if self.free_slot().is_none() || self.peer_srcs.contains_key(&addr) {
            return;
        }
        if !self.fetch.contains_key(&addr) {
            if self.fetch.len() >= 64 {
                return;
            }
            self.fetch.insert(addr, Fetch::new());
        }
        let max_manifest = self.cfg.max_manifest;
        let f = self.fetch.get_mut(&addr).unwrap();
        if f.done || f.phase == Phase::Rejected || !(1..=MAX_MANIFEST_CHUNKS).contains(&bid) {
            return;
        }
        if f.chunks.is_none() {
            f.chunks = Some(HashMap::new());
            dbg_line!("fetch first manifest chunk from {}", fmt_addr(&addr));
        }
        f.last_mf = now;
        let have = f.chunks.as_ref().unwrap().contains_key(&bid);
        xtrace!("fetch manifest chunk {bid} ({dlen}B) {}", if have { "dup" } else { "new" });
        if !have {
            if f.nbytes + dlen as u64 > max_manifest {
                err(&format!("manifest from {}:{} exceeds --max-manifest; refusing", addr.ip(), addr.port()));
                f.phase = Phase::Rejected;
                f.chunks = None;
                tx(&self.sock, addr, OP_FORBIDDEN, &[]);
                return;
            }
            f.chunks.as_mut().unwrap().insert(bid, d[HDR_SIZE..HDR_SIZE + dlen].to_vec());
            f.nbytes += dlen as u64;
            f.maxid = f.maxid.max(bid);
            self.last_progress = now; // a new manifest chunk is new information
        }
        if self.fetch.get(&addr).map(|f| f.term_hash.is_some()).unwrap_or(false) {
            self.try_assemble(addr, now);
        }
    }

    fn try_assemble(&mut self, addr: SocketAddr, now: f64) {
        let Some(f) = self.fetch.get_mut(&addr) else { return };
        if f.chunks.is_none() || f.done || !f.first_missing(1).is_empty() {
            return; // the supervisor asks (MNCK)
        }
        let n = f.n_chunks();
        let ch = f.chunks.as_ref().unwrap();
        let mut raw: Vec<u8> = Vec::with_capacity(f.nbytes as usize);
        for i in 1..=n {
            raw.extend_from_slice(&ch[&i]);
        }
        if Some(blake2b_256(&raw)) != f.term_hash {
            log(&format!("manifest from {}:{}: hash mismatch; sending 'need manifest'", addr.ip(), addr.port()));
            f.chunks = None;
            f.nbytes = 0;
            f.maxid = 0;
            f.term_hash = None;
            f.total_n = None;
            f.phase = Phase::Hard;
            f.last_req = now;
            f.need_t = now;
            tx(&self.sock, addr, OP_NACK, &NACK_NEED);
            return;
        }
        let res = self.register_fetched(&raw, addr);
        let f = self.fetch.get_mut(&addr).unwrap();
        let (slot_i, si) = match res {
            Ok(x) => x,
            Err(e) => {
                err(&format!("manifest from {}:{} rejected: {e}", addr.ip(), addr.port()));
                f.phase = Phase::Rejected;
                f.chunks = None;
                tx(&self.sock, addr, OP_FORBIDDEN, &[]);
                return;
            }
        };
        f.done = true;
        f.chunks = None;
        self.touch(si as u32, addr, now);
        self.slots[slot_i].ip = Some(addr);
        self.srcs[si].last_data_t = now;
        self.last_progress = now;
        inc(&self.st.manifests_fetched);
        let mut saved: Option<String> = None;
        if let Some(base) = self.cfg.save_manifest.clone() {
            let p = if self.nsaved > 0 { format!("{base}.{}", self.nsaved) } else { base };
            self.nsaved += 1;
            match std::fs::write(&p, &raw) {
                Ok(()) => saved = Some(p),
                Err(e) => err(&format!("could not save manifest: {e}")),
            }
        }
        let (label, np) = (self.srcs[si].info.label.clone(), self.srcs[si].info.piece_count);
        log(&format!("manifest fetched from {}:{} -> source {label:?} ({np} pieces)", addr.ip(), addr.port()));
        event("manifest_fetched", json!({"source": label, "peer": format!("{}:{}", addr.ip(), addr.port()), "pieces": np, "bytes": raw.len(), "file": saved}));
    }

    fn register_fetched(&mut self, raw: &[u8], addr: SocketAddr) -> Result<(usize, usize), String> {
        let slot_i = self.free_slot().ok_or("no free --sourceid slot")?;
        if self.slots[slot_i].auto {
            self.name_auto_slot(slot_i, addr);
        }
        let m = Manifest::parse(raw)?;
        let si = self.register(slot_i, &m)?;
        Ok((slot_i, si))
    }

    pub fn fetch_tick(&mut self, now: f64) {
        let addrs: Vec<SocketAddr> = self.fetch.keys().copied().collect();
        let start = self.cfg.policy.start;
        for addr in addrs {
            let f = self.fetch.get_mut(&addr).unwrap();
            if f.done || f.phase == Phase::Rejected {
                continue;
            }
            if f.phase == Phase::Polite && f.first_req.map(|t| t > 0.0 && now - t > start).unwrap_or(false) {
                f.phase = Phase::Hard; // escalate
                f.last_req = now;
                f.need_t = now;
                tx(&self.sock, addr, OP_NACK, &NACK_NEED);
                continue;
            }
            if f.chunks.as_ref().map(|c| !c.is_empty()).unwrap_or(false) {
                // assembly in progress
                if now - f.last_mf >= 1.0 && now - f.last_creq >= 1.0 {
                    f.last_creq = now;
                    let miss = f.first_missing(256);
                    if !miss.is_empty() {
                        for c in miss.chunks(MNCK_MAX_ENTRIES) {
                            let mut body = Vec::with_capacity(c.len() * 36);
                            for id in c {
                                body.extend_from_slice(&MANIFEST_MAGIC);
                                body.extend_from_slice(&id.to_be_bytes());
                            }
                            tx(&self.sock, addr, OP_MNCK, &body);
                        }
                    } else if f.term_hash.is_none() && now - f.last_mf >= 3.0 {
                        tx(&self.sock, addr, OP_NACK, if f.phase == Phase::Hard { &NACK_NEED } else { &NACK_MANIFEST });
                    }
                }
            } else if f.first_req.map(|t| t > 0.0).unwrap_or(false) && now - f.last_req >= 2.0 && now - f.last_mf >= 2.0 {
                f.last_req = now; // sender went quiet
                dbg_line!("fetch manifest not complete yet; asking {} again", fmt_addr(&addr));
                tx(&self.sock, addr, OP_NACK, if matches!(f.phase, Phase::Hard | Phase::Forbidden) { &NACK_NEED } else { &NACK_MANIFEST });
            }
        }
    }

    // -- verify / deliver bookkeeping (called by the workers, which hash and write outside the lock) ----

    /// Rows that still need this content. With --reuse-buffer every loaded (source, pid) sharing the hash;
    /// otherwise just the delivering one.
    pub fn deliver_targets(&self, h: &Hash, si: u32, pid: u32, plen: u64) -> Vec<(u32, u32, Arc<SrcInfo>)> {
        let rows: Vec<(u32, u32)> = if self.cfg.reuse_buffer {
            match self.t1.get(h) {
                None => vec![],
                Some(Rows::One(s, p)) => vec![(*s, *p)],
                Some(Rows::Many(v)) => v.clone(),
            }
        } else {
            vec![(si, pid)]
        };
        rows.into_iter()
            .filter_map(|(s, p)| {
                let src = &self.srcs[s as usize];
                if !src.retired && (p as u64) < src.info.target && !src.has(p) && src.info.piece_len(p as u64) == plen {
                    Some((s, p, src.info.clone()))
                } else {
                    None
                }
            })
            .collect()
    }

    /// A piece reached disk for target (t, p). false = another worker won the race.
    pub fn mark_written(&mut self, h: &Hash, t: u32, p: u32, orig: (u32, u32), addr: SocketAddr, now: f64) -> bool {
        let s = &mut self.srcs[t as usize];
        if !s.tab4_add(p) {
            return false;
        }
        s.clear_state(p);
        if s.all_written() && s.done_at.is_none() {
            s.done_at = Some(now);
        }
        let stray = s.inflight.remove(&p);
        self.prune(h, t, p);
        self.mark_received(h, t, p, addr);
        if let Some(pb) = stray {
            // a stray buffer for this piece (fan-out target, or a late duplicate after completion) can never finish
            self.alive = self.alive.saturating_sub(1);
            self.recycle(pb.data);
        }
        if (t, p) != orig {
            inc(&self.st.fanout_writes);
        }
        xtrace!("disk {} piece {p}: written", self.label(t as usize));
        true
    }

    fn recycle(&mut self, data: Vec<u8>) {
        if self.pool.len() < self.max_alive.min(512) {
            self.pool.push(data);
        }
    }

    /// Verification failed: release the buffer, count it, tell the supervisor to NACK.
    pub fn deliver_bad(&mut self, si: u32, pid: u32, data: Vec<u8>) {
        self.alive = self.alive.saturating_sub(1);
        inc(&self.st.pieces_bad);
        self.recycle(data);
        let _ = self.res_tx.send(Res::Bad(si, pid));
    }

    /// Always called once per delivered buffer (also after an error): releases the buffer slot.
    pub fn deliver_release(&mut self, data: Vec<u8>) {
        self.alive = self.alive.saturating_sub(1);
        self.recycle(data);
    }

    pub fn deliver_ok(&mut self, h: &Hash, si: u32, pid: u32, wrote: u64, plen: u64, now: f64) {
        let mut first = wrote > 0;
        if first && self.dups.contains(h) {
            first = !self.dup_written.contains(h);
            self.dup_written.insert(*h);
        }
        inc(&self.st.pieces_ok);
        self.st.bytes_written.fetch_add(wrote * plen, Relaxed);
        if first {
            self.st.unique_bytes.fetch_add(plen, Relaxed);
        }
        self.last_progress = now;
        let _ = self.res_tx.send(Res::Ok(si, pid)); // ACK on delivery, not on write
    }

    // -- supervisor ------------------------------------------------------

    pub fn handle_result(&mut self, r: Res) {
        match r {
            Res::Ok(si, pid) => {
                inc(&self.st.acks);
                let s = &self.srcs[si as usize];
                if let Some(p) = s.last_peer {
                    tx(&self.sock, p, OP_ACK, &s.info.ph(pid as u64));
                }
            }
            Res::Bad(si, pid) => {
                let max_retries = self.cfg.max_retries;
                let s = &mut self.srcs[si as usize];
                let n = s.bad_verify.entry(pid).or_insert(0);
                *n += 1;
                let n = *n;
                if n > max_retries {
                    // the same bytes keep failing the hash: waiting will not fix it
                    s.outstanding.remove(&pid);
                    s.parked.remove(&pid);
                    s.failed.insert(pid);
                    err(&format!("warn: piece {pid} of {:?} failed verification {n} times; giving up (source changed after the manifest was built?)", s.info.label));
                } else {
                    inc(&self.st.nacks);
                    if let Some(p) = s.last_peer {
                        tx(&self.sock, p, OP_NACK, &s.info.ph(pid as u64));
                    }
                }
            }
        }
    }

    fn release_buffers(&mut self, si: usize) {
        let n = self.srcs[si].inflight.len();
        let bufs: Vec<PieceBuf> = self.srcs[si].inflight.drain().map(|(_, v)| v).collect();
        self.alive = self.alive.saturating_sub(n);
        for b in bufs {
            self.recycle(b.data);
        }
    }

    fn flush_mnck(&mut self, si: usize, now: f64, mult: u32, force: bool) {
        let s = &self.srcs[si];
        if s.pending.is_empty() {
            return;
        }
        let cpp = s.info.cpp;
        let x = match self.cfg.mnck_blocks {
            None => 512u64.min(32u64.max(cpp / 64)),
            Some(n) => n,
        } as usize;
        if !(force || s.pending.len() >= x || now - s.last_mnck >= self.cfg.mnck_y * mult as f64) {
            return;
        }
        let peer = s.last_peer;
        let pending = std::mem::take(&mut self.srcs[si].pending);
        let info = self.srcs[si].info.clone();
        for chunk in pending.chunks(MNCK_MAX_ENTRIES) {
            let mut body = Vec::with_capacity(chunk.len() * 36);
            for b in chunk {
                body.extend_from_slice(&info.ph(*b as u64 / cpp));
                body.extend_from_slice(&b.to_be_bytes());
            }
            if let Some(p) = peer {
                tx(&self.sock, p, OP_MNCK, &body);
            }
            inc(&self.st.mncks);
        }
        self.st.mnck_blocks.fetch_add(pending.len() as u64, Relaxed);
        let s = &mut self.srcs[si];
        s.last_mnck = now;
        s.last_req_t = now;
    }

    /// What to ask for: the missing blocks of a partial piece, or a whole piece (NACK by hash when the hash is
    /// unambiguous, else block ids).
    fn send_request(&mut self, si: usize, pid: u32) {
        let seg = self.cfg.seg;
        let cpp = self.srcs[si].info.cpp;
        if let Some(pb) = self.srcs[si].inflight.get(&pid) {
            if pb.n_arr > 0 {
                let base = pid as u64 * cpp;
                let miss: Vec<u32> = (0..pb.nb).filter(|i| !pb.has(*i)).map(|i| (base + i as u64) as u32).collect();
                self.srcs[si].pending.extend(miss);
                return;
            }
        }
        inc(&self.st.hole_reqs);
        let h = self.srcs[si].info.ph(pid as u64);
        if self.nrows(&h) == 1 {
            if let Some(p) = self.srcs[si].last_peer {
                tx(&self.sock, p, OP_NACK, &h);
            }
            inc(&self.st.nacks);
        } else {
            // shared hash: NACK(hash) is ambiguous
            let nb = self.srcs[si].info.piece_len(pid as u64).div_ceil(seg);
            let base = pid as u64 * cpp;
            self.srcs[si].pending.extend((0..nb).map(|i| (base + i) as u32));
        }
    }

    /// How long a source must be silent before we believe it has nothing more to send: never below --stall; stretched
    /// to 2.5x the largest gap the sender's own cadence has shown (replies to our requests are excluded).
    fn quiet_after(&self, si: usize) -> f64 {
        self.cfg.stall.max(2.5 * self.srcs[si].gap_peak)
    }

    /// One step of the retry machine: untouched -> active -> parked. true if a request went out.
    fn request(&mut self, si: usize, pid: u32, now: f64, cooldown: f64, qt: f64, room_ok: bool) -> bool {
        let max_retries = self.cfg.max_retries;
        let last_drop = self.last_drop_t;
        let s = &mut self.srcs[si];
        if s.has(pid) || s.failed.contains(&pid) || s.parked.contains(&pid) {
            return false;
        }
        let buffered = s.inflight.contains_key(&pid);
        match s.outstanding.get_mut(&pid) {
            None => {
                if !buffered && !room_ok {
                    xtrace!("retry piece {pid}: first request deferred, no free buffer");
                    return false;
                }
                s.outstanding.insert(pid, (now, 1)); // untouched -> active
            }
            Some(o) => {
                if now - o.0 < cooldown {
                    return false;
                }
                if !buffered && (now - s.last_info_t < qt || now - last_drop < qt) {
                    xtrace!("retry piece {pid}: re-request held back (quiet threshold {qt:.1}s)");
                    return false;
                }
                if o.1 >= max_retries {
                    // active -> parked
                    s.outstanding.remove(&pid);
                    s.parked.insert(pid);
                    inc(&self.st.parked);
                    dbg_line!("retry {} piece {pid}: active -> PARKED after {max_retries} unanswered requests", s.info.label);
                    return false;
                }
                o.0 = now;
                o.1 += 1;
            }
        }
        self.send_request(si, pid);
        self.srcs[si].last_req_t = now;
        true
    }

    /// Once nothing is untouched or active, give every parked piece one final request; whatever is still missing after
    /// --stall of silence has failed. true while the last-mile pass is in progress.
    fn last_mile(&mut self, si: usize, now: f64) -> bool {
        let max_retries = self.cfg.max_retries;
        let s = &self.srcs[si];
        match s.lastmile_t {
            None => {
                if !s.parked.is_empty() && s.n_written + s.parked.len() as u64 + s.failed.len() as u64 >= s.info.target {
                    let parked: Vec<u32> = s.parked.iter().copied().collect();
                    let s = &mut self.srcs[si];
                    s.lastmile_t = Some(now);
                    s.parked.clear();
                    for pid in &parked {
                        self.srcs[si].outstanding.insert(*pid, (now, max_retries)); // parked -> active, last attempt
                        self.send_request(si, *pid);
                    }
                    let label = self.srcs[si].info.label.clone();
                    log(&format!("source {label:?}: last-mile request for {} parked piece(s)", parked.len()));
                    dbg_line!("retry {label}: nothing untouched/active left; last-mile request for pieces {:?}", &parked[..parked.len().min(12)]);
                    event("last_mile", json!({"source": label, "pieces": parked.len()}));
                    return true;
                }
                false
            }
            Some(t) => {
                if now - t.max(s.last_info_t) >= self.quiet_after(si) {
                    let s = &mut self.srcs[si];
                    let gone: Vec<u32> = s.outstanding.keys().copied().chain(s.parked.iter().copied()).collect();
                    s.outstanding.clear();
                    s.parked.clear();
                    for p in gone {
                        if !s.has(p) {
                            s.failed.insert(p);
                        }
                    }
                    event("source_failed", json!({"source": s.info.label, "failed": s.failed.len()}));
                    dbg_line!("retry {}: last-mile expired, FAILED pieces {:?}", s.info.label, s.failed.iter().take(12).collect::<Vec<_>>());
                }
                true
            }
        }
    }

    /// Spec 9.5 + per-piece retry states. A dead source is asked at 1/5 the rate.
    fn recovery(&mut self, si: usize, now: f64) {
        let mult: u32 = if self.srcs[si].dead { 5 } else { 1 };
        let cooldown = self.cfg.cooldown * mult as f64;
        if self.srcs[si].last_peer.is_none() {
            return; // nobody to ask yet
        }
        if self.last_mile(si, now) {
            self.flush_mnck(si, now, mult, true);
            return;
        }
        let mut sent = 0usize;
        let qt = self.quiet_after(si);
        let items: Vec<(u32, f64)> = self.srcs[si].inflight.values().map(|pb| (pb.pid, pb.last_t)).collect();
        for (pid, last_t) in items {
            // partial piece idle for the quiet threshold
            if self.srcs[si].has(pid) {
                // written meanwhile: release the stray buffer
                if let Some(pb) = self.srcs[si].inflight.remove(&pid) {
                    self.alive = self.alive.saturating_sub(1);
                    self.recycle(pb.data);
                }
                continue;
            }
            if now - last_t >= qt && self.request(si, pid, now, cooldown, qt, true) {
                sent += 1;
            }
        }
        self.flush_mnck(si, now, mult, false);
        // zero-arrival pieces never hold an inflight slot: holes behind the frontier, or (stream quiet: tail loss)
        // every unfinished piece
        let (cpp, target) = (self.srcs[si].info.cpp, self.srcs[si].info.target);
        let stalled = now - self.srcs[si].last_data_t > qt;
        let hi_pid = self.srcs[si].max_seen.div_euclid(cpp as i64);
        let lag = 2u64.max(self.cfg.reorder_window / cpp) as i64;
        let end: i64 = if stalled { target as i64 } else { (target as i64).min(hi_pid - lag) };
        {
            let s = &mut self.srcs[si];
            while s.low < target && s.has(s.low as u32) {
                s.low += 1;
            }
        }
        let low = self.srcs[si].low;
        if end > low as i64 {
            let end = end as u64;
            // bounded, rotating scan: a million missing pieces must not be re-inspected on every tick
            let s = &self.srcs[si];
            let mut p = if low <= s.scan_pos && s.scan_pos < end { s.scan_pos } else { low };
            let mut wrapped = false;
            // flow control: first requests only for as many pieces as free buffers can absorb
            let unbuffered = s.outstanding.keys().filter(|x| !s.inflight.contains_key(x)).count() as i64;
            let mut room: i64 = self.max_alive as i64 - self.alive as i64 - unbuffered;
            for _ in 0..4096 {
                match self.srcs[si].next_unwritten(p, end) {
                    None => {
                        if wrapped || p == low {
                            break;
                        }
                        p = low;
                        wrapped = true;
                        continue;
                    }
                    Some(q) => {
                        let q32 = q as u32;
                        if !self.srcs[si].inflight.contains_key(&q32) {
                            let first = !self.srcs[si].outstanding.contains_key(&q32);
                            if self.request(si, q32, now, cooldown, qt, room > 0) {
                                dbg_line!(
                                    "zero-arrival piece {q32} requested: {} (frontier piece {hi_pid}, lag {lag} pieces, \
                                     data gap {:.2}s, request #{})",
                                    if stalled { "stream quiet" } else { "behind frontier" },
                                    now - self.srcs[si].last_data_t,
                                    self.srcs[si].outstanding.get(&q32).map_or(0, |o| o.1)
                                );
                                sent += 1;
                                if first {
                                    room -= 1;
                                }
                                if sent >= 256 || self.srcs[si].pending.len() > 8192 {
                                    p = q + 1;
                                    break;
                                }
                            }
                        }
                        p = q + 1;
                    }
                }
            }
            self.srcs[si].scan_pos = p;
        }
        if !self.srcs[si].pending.is_empty() && stalled {
            self.flush_mnck(si, now, mult, true);
        }
    }

    /// Spec I. PING when quiet for T/3 (3 missed pings = T = dead).
    fn liveness(&mut self, si: usize, now: f64) {
        let t = self.cfg.source_timeout;
        let s = &self.srcs[si];
        if t <= 0.0 || s.peers.is_empty() {
            return;
        }
        let quiet = now - s.last_act;
        let due = match self.cfg.ping_cont {
            Some(c) => now - s.last_ping >= c,
            None => quiet > t / 3.0 && now - s.last_ping > t / 3.0,
        };
        if due {
            if let Some(p) = s.last_peer {
                let s = &mut self.srcs[si];
                s.ping_seq = s.ping_seq.wrapping_add(1);
                s.last_ping = now;
                let seq = s.ping_seq;
                inc(&self.st.pings);
                tx(&self.sock, p, OP_PING, &seq.to_be_bytes());
            }
        }
        if quiet > t && !self.srcs[si].dead {
            self.srcs[si].dead = true;
            self.release_buffers(si);
            let label = self.srcs[si].info.label.clone();
            dbg_line!("live {label}: silent {quiet:.1}s > {t}s -> DEAD, buffers released");
            log(&format!("source {label:?} silent for {t} s: marked dead (revives on data)"));
            event("source_dead", json!({"source": label, "quiet_s": (quiet * 10.0).round() / 10.0}));
        }
    }

    fn close_source_files(&self, si: usize) {
        self.files.close_paths(&self.srcs[si].info.paths);
    }

    fn tick_source(&mut self, si: usize, now: f64, spawn_final: &mut Vec<u32>) {
        if self.srcs[si].complete() {
            if self.srcs[si].all_written() {
                if self.srcs[si].done_at.is_none() {
                    self.srcs[si].done_at = Some(now);
                }
                if !self.srcs[si].notified {
                    if self.cfg.verify_final && self.srcs[si].fin != Fin::Ok {
                        // full re-hash of the files on disk first; DONE and source_done come only after it passed
                        let s = &mut self.srcs[si];
                        if s.fin == Fin::Idle {
                            s.fin = Fin::Running;
                            s.last_ping = now;
                            spawn_final.push(si as u32);
                            if let Some(p) = s.last_peer {
                                // tell the sender right away that DONE is coming after the re-read (its --done-grace)
                                s.ping_seq = s.ping_seq.wrapping_add(1);
                                tx(&self.sock, p, OP_PING, &s.ping_seq.to_be_bytes());
                            }
                        } else if now - s.last_ping >= 5.0 {
                            if let Some(p) = s.last_peer {
                                s.last_ping = now;
                                s.ping_seq = s.ping_seq.wrapping_add(1);
                                tx(&self.sock, p, OP_PING, &s.ping_seq.to_be_bytes()); // keepalive for the sender's silence timer
                            }
                        }
                        return;
                    }
                    // start the DONE burst
                    let s = &mut self.srcs[si];
                    s.notified = true;
                    s.done_left = 3;
                    s.next_done = now;
                    self.close_source_files(si); // release the files first: the daemon moves them
                    let s = &self.srcs[si];
                    event("source_done", json!({"source": s.info.label, "pieces": s.n_written, "save_root": s.info.save_root.to_string_lossy()}));
                }
                let s = &mut self.srcs[si];
                if s.done_left > 0 && now >= s.next_done {
                    for pr in s.peers.iter() {
                        tx(&self.sock, *pr, OP_DONE, &[]);
                    }
                    s.done_left -= 1;
                    s.next_done = now + 0.2;
                } else if s.redone && now - s.last_redone > 0.25 {
                    s.redone = false;
                    s.last_redone = now;
                    for pr in s.peers.iter() {
                        tx(&self.sock, *pr, OP_DONE, &[]);
                    }
                }
            } else {
                // Done trying with pieces failed: tell the sender (ufixable issue) instead of leaving it to its timer.
                if !self.srcs[si].notified {
                    let s = &mut self.srcs[si];
                    s.notified = true;
                    s.fatal_left = 3;
                    s.fail_next = now;
                    self.close_source_files(si);
                    let s = &self.srcs[si];
                    err(&format!("error: source {:?}: {} piece(s) never arrived after {} requests each", s.info.label, s.failed.len(), self.cfg.max_retries));
                    event("source_gave_up", json!({"source": s.info.label, "failed": s.failed.len(), "written": s.n_written, "save_root": s.info.save_root.to_string_lossy()}));
                }
                let s = &mut self.srcs[si];
                if s.fatal_left > 0 && now >= s.fail_next {
                    for pr in s.peers.iter() {
                        tx(&self.sock, *pr, OP_NACK, &NACK_FATAL);
                    }
                    s.fatal_left -= 1;
                    s.fail_next = now + 0.2;
                }
            }
            return;
        }
        if self.srcs[si].terminal {
            return;
        }
        if !self.srcs[si].peers.is_empty() && self.srcs[si].peers.iter().all(|p| self.dead_addrs.contains(p)) {
            // every peer sent DEATH
            self.srcs[si].terminal = true;
            self.release_buffers(si);
            let label = self.srcs[si].info.label.clone();
            log(&format!("source {label:?}: peers sent DEATH (terminal)"));
            event("source_terminal", json!({ "source": label }));
            return;
        }
        self.liveness(si, now);
        self.recovery(si, now);
    }

    /// --delete-completed-sources: free a source after it is 100% done.
    fn retire(&mut self, now: f64) {
        let Some(grace) = self.cfg.delete_grace else { return };
        for si in self.active_idx() {
            let s = &self.srcs[si];
            if !(s.all_written() && s.done_at.map(|t| now - t > grace).unwrap_or(false) && s.done_left == 0 && s.notified) {
                continue;
            }
            self.close_source_files(si);
            let (label, n, target, idx) = (s.info.label.clone(), s.n_written, s.info.target, si as u32);
            self.retired.push((label.clone(), n, target));
            let hashes: Vec<Hash> = self.t3.iter().filter(|(_, d)| d.keys().any(|k| k.0 == idx)).map(|(h, _)| *h).collect();
            for h in hashes {
                if let Some(d) = self.t3.get_mut(&h) {
                    d.retain(|k, _| k.0 != idx);
                    if d.is_empty() {
                        self.t3.remove(&h);
                    }
                }
            }
            for v in self.peer_srcs.values_mut() {
                v.retain(|x| *x != idx);
            }
            let slot_i = self.srcs[si].slot;
            self.slots[slot_i].retired = true;
            self.slots[slot_i].src = None;
            let tomb = Arc::new(self.srcs[si].info.tombstone());
            let s = &mut self.srcs[si];
            s.retired = true;
            s.info = tomb;
            s.tab4 = Vec::new();
            s.inflight.clear();
            log(&format!("source {label:?} retired (memory released)"));
            event("source_retired", json!({ "source": label }));
        }
    }

    fn sources_done(&self) -> usize {
        self.active().filter(|s| s.complete()).count() + self.retired.len()
    }

    fn check_exit(&self, now: f64, t0: f64) -> Option<String> {
        let pol = &self.cfg.policy;
        let any_active = self.active().next().is_some();
        let all_complete = (any_active || !self.retired.is_empty()) && self.active().all(|s| s.complete());
        let fin = all_complete && self.sources_done() >= self.cfg.expect;
        let completed = fin && self.active().all(|s| s.notified && s.done_left == 0 && s.fatal_left == 0);
        if completed {
            if self.active().any(|s| !s.all_written()) {
                return Some(format!("pieces failed after {} requests each", self.cfg.max_retries));
            }
            if self.cfg.auto_exit {
                return Some("done".into());
            }
        }
        if any_active && !all_complete && self.active().all(|s| s.complete() || s.terminal) {
            return Some("sender gave up (DEATH)".into());
        }
        if pol.total > 0.0 && now - t0 > pol.total {
            return Some(format!("total {} s elapsed", pol.total));
        }
        if !self.got_first {
            if now - t0 > pol.start {
                return Some(format!("nothing received within --start-timeout {} s", pol.start));
            }
            return None;
        }
        if self.active().any(|s| s.fin == Fin::Running) {
            return None; // the final full-hash pass is running: silence is expected
        }
        // idle:0 turns idle off while receiving, but a finished receiver must still be able to end:
        // after completion fall back to a short linger (it only waits for a lost DONE to be re-asked).
        let idle = if pol.idle > 0.0 { pol.idle } else if completed { DONE_LINGER } else { 0.0 };
        if idle > 0.0 && now - self.last_rx > idle {
            return Some(format!("idle {} s", idle));
        }
        if fin {
            return None;
        }
        if pol.nprogress > 0.0 && now - self.last_progress > pol.nprogress {
            return Some(format!("nothing new learned for {} s (nprogress)", pol.nprogress));
        }
        for (label, spec, col) in [("wire speed (unique delivered)", pol.speed, 1usize), ("disk write speed", pol.speed_write, 2usize)] {
            let Some((rate, win)) = spec else { continue };
            if now - self.first_rx_t < win {
                continue;
            }
            let Some(base) = self.samples.iter().find(|x| x.0 >= now - win) else { continue };
            if now - base.0 < win * 0.9 {
                continue;
            }
            let cur = if col == 1 { self.st.unique_bytes.load(Relaxed) } else { self.st.bytes_written.load(Relaxed) };
            let b = if col == 1 { base.1 } else { base.2 };
            let got = cur.saturating_sub(b) as f64 / (now - base.0);
            if got < rate as f64 {
                return Some(format!("{label} {got:.0} B/s below {rate} B/s over {win} s"));
            }
        }
        None
    }

    fn sample(&mut self, now: f64) {
        let pol = &self.cfg.policy;
        if now - self.last_sample < 1.0 || !(pol.speed.is_some() || pol.speed_write.is_some()) {
            return;
        }
        self.last_sample = now;
        self.samples.push_back((now, self.st.unique_bytes.load(Relaxed), self.st.bytes_written.load(Relaxed)));
        let keep = [pol.speed, pol.speed_write].iter().flatten().map(|x| x.1).fold(0.0, f64::max) + 2.0;
        while self.samples.len() > 2 && self.samples[0].0 < now - keep {
            self.samples.pop_front();
        }
    }

    fn progress(&mut self, now: f64) {
        if now - self.last_prog < 1.0 {
            return;
        }
        self.last_prog = now;
        let srcs: Vec<&Source> = self.active().collect();
        if crate::util::debug_on() {
            for s in &srcs {
                dbg_line!(
                    "state {}: written {}/{} active {} parked {} failed {} partial {} | idle {:.1}/{}s nprogress {:.1}/{}s | buffers {}/{} dgrams {}",
                    s.info.label, s.n_written, s.info.target, s.outstanding.len(), s.parked.len(), s.failed.len(), s.inflight.len(),
                    now - self.last_rx, self.cfg.policy.idle, now - self.last_progress, self.cfg.policy.nprogress, self.alive, self.max_alive,
                    self.st.datagrams.load(Relaxed)
                );
            }
        }
        let done: u64 = srcs.iter().map(|s| s.n_written).sum::<u64>() + self.retired.iter().map(|r| r.1).sum::<u64>();
        let tgt: u64 = srcs.iter().map(|s| s.info.target).sum::<u64>() + self.retired.iter().map(|r| r.2).sum::<u64>();
        let dead: Vec<&str> = srcs.iter().filter(|s| s.dead).map(|s| s.info.label.as_str()).collect();
        let term: Vec<&str> = srcs.iter().filter(|s| s.terminal).map(|s| s.info.label.as_str()).collect();
        event(
            "progress",
            json!({
                "pieces_done": done, "target": tgt, "sources": srcs.len(), "registered": self.srcs.len(), "slots": self.slots.len(),
                "datagrams": self.st.datagrams.load(Relaxed), "crc_fail": self.st.crc_fail.load(Relaxed), "dropped": self.st.dropped.load(Relaxed),
                "inflight": self.alive, "parked": srcs.iter().map(|s| s.parked.len()).sum::<usize>(), "failed": srcs.iter().map(|s| s.failed.len()).sum::<usize>(),
                "dead": dead, "terminal": term,
            }),
        );
    }

    /// One pass of the supervisor loop body (spec 5.8), after the results were drained. Some(reason) ends the run.
    pub fn supervise_tick(&mut self, now: f64, t0: f64, spawn_final: &mut Vec<u32>) -> Option<String> {
        if self.fatal.is_some() || self.fatal_all {
            let mut peers: HashSet<SocketAddr> = self.fetch.keys().copied().collect();
            for s in self.active() {
                peers.extend(s.peers.iter().copied());
            }
            for _ in 0..3 {
                for p in &peers {
                    tx(&self.sock, *p, OP_NACK, &NACK_FATAL);
                }
            }
            let reason = self.fatal.clone().unwrap_or_else(|| "peer ignored FORBIDDEN (ufixable issue)".into());
            self.fatal = Some(reason.clone());
            return Some(reason);
        }
        for addr in std::mem::take(&mut self.forbid_q) {
            for _ in 0..3 {
                tx(&self.sock, addr, OP_FORBIDDEN, &[]);
            }
        }
        if !self.forbid_addrs.is_empty() && !self.active().any(|s| s.got_first) {
            return Some("data does not match any loaded manifest (wrong manifest or --segment-size?)".into());
        }
        self.fetch_tick(now);
        for si in self.active_idx() {
            self.tick_source(si, now, spawn_final);
        }
        self.retire(now);
        self.sample(now);
        if let Some(w) = self.check_exit(now, t0) {
            return Some(w);
        }
        self.progress(now);
        None
    }

    /// Final report: (summary map, ok, error message when not ok).
    pub fn summary(&self, el: f64, reason: &str) -> (serde_json::Map<String, Value>, bool, String) {
        let mut m = self.st.to_json();
        m.insert("elapsed_s".into(), json!((el * 1000.0).round() / 1000.0));
        let bw = self.st.bytes_written.load(Relaxed) as f64;
        m.insert("MBps".into(), json!(if el > 0.0 { (bw / el / 1e6 * 10.0).round() / 10.0 } else { 0.0 }));
        let srcs: Vec<&Source> = self.active().collect();
        if !srcs.is_empty() && srcs.iter().all(|s| s.info.paths.is_empty()) {
            m.insert("bytes_written".into(), json!(0)); // @discard: MBps is the receive rate, nothing went to disk
        }
        let mut sources = serde_json::Map::new();
        for s in &srcs {
            let mut t = format!("{}/{}", s.n_written, s.info.target);
            if !s.failed.is_empty() {
                t += &format!(" failed {}", s.failed.len());
            }
            sources.insert(s.info.label.clone(), json!(t));
        }
        m.insert("failed".into(), json!(srcs.iter().map(|s| s.failed.len()).sum::<usize>()));
        let now = crate::util::now();
        let mut ps = serde_json::Map::new();
        for s in &srcs {
            let unwritten: Vec<Value> = (0..s.info.target as u32)
                .filter(|x| !s.has(*x))
                .take(6)
                .map(|x| json!([x, s.outstanding.get(&x).map(|o| json!([o.0, o.1])), s.inflight.get(&x).map(|b| json!([b.n_arr, b.nb]))]))
                .collect();
            ps.insert(
                s.info.label.clone(),
                json!({
                    "written": s.n_written, "active": s.outstanding.len(), "parked": s.parked.len(), "failed": s.failed.len(),
                    "partial": s.inflight.len(), "quiet_after_s": (self.quiet_after(s.info.idx as usize) * 100.0).round() / 100.0,
                    "gap_peak_s": (s.gap_peak * 100.0).round() / 100.0,
                    "stale_active": s.outstanding.keys().filter(|x| s.has(**x)).count(),
                    "alive": self.alive, "max_alive": self.max_alive, "unwritten": unwritten,
                    "last_req_ago_s": ((now - s.last_req_t) * 10.0).round() / 10.0, "last_info_ago_s": ((now - s.last_info_t) * 10.0).round() / 10.0,
                    "mncks": self.st.mncks.load(Relaxed), "pending_blocks": s.pending.len(),
                    "untouched": (s.info.target as i64 - s.n_written as i64 - s.outstanding.len() as i64 - s.parked.len() as i64 - s.failed.len() as i64).max(0),
                }),
            );
        }
        for (lab, d, t) in &self.retired {
            sources.insert(lab.clone(), json!(format!("{d}/{t}")));
        }
        m.insert("sources".into(), Value::Object(sources));
        m.insert("piece_states".into(), Value::Object(ps));
        let done = srcs.iter().map(|s| s.n_written).sum::<u64>() + self.retired.iter().map(|r| r.1).sum::<u64>();
        let tgt = srcs.iter().map(|s| s.info.target).sum::<u64>() + self.retired.iter().map(|r| r.2).sum::<u64>();
        m.insert("pieces_done".into(), json!(done));
        m.insert("t1_rows".into(), json!(self.t1.len()));
        m.insert("t3_hashes".into(), json!(self.t3.len()));
        m.insert("exit_reason".into(), json!(reason));
        let got_n = self.sources_done();
        let ok = !self.srcs.is_empty() && done >= tgt && self.fatal.is_none() && srcs.iter().all(|s| s.all_written());
        let mut msg = String::new();
        if !ok {
            msg = format!("incomplete: {done}/{tgt} pieces ({reason})");
        }
        if got_n < self.cfg.expect {
            // a shortfall is reported, it does not fail the run
            let w = format!("only {got_n} of {} expected sources finished ({reason})", self.cfg.expect);
            err(&format!("warning: {w}"));
            event("warning", json!({"msg": w}));
        }
        (m, ok, msg)
    }

    /// Worker-side access to a source's immutable data.
    pub fn info(&self, si: u32) -> Arc<SrcInfo> {
        self.srcs[si as usize].info.clone()
    }
}

/// realpath, case-folded where the file system is (Windows), so two spellings of one file collide.
fn canon_path(p: &Path) -> PathBuf {
    let r = realpath(p);
    if cfg!(windows) {
        PathBuf::from(r.to_string_lossy().to_lowercase())
    } else {
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn piece_bitset_and_unwritten_scan() {
        let info = Arc::new(SrcInfo {
            idx: 0, label: "t".into(), save_root: PathBuf::new(), paths: vec![], fsizes: vec![], offsets: vec![], piece_size: 10, piece_count: 8,
            size: 80, pieces: vec![0; 256], cpp: 1, target: 8, hasher: unreachable_hasher(), hash_mode: String::new(), full_hash: None,
        });
        let mut s = Source::new(info, 0, 0.0);
        assert!(s.tab4_add(2) && !s.tab4_add(2));
        assert_eq!(s.next_unwritten(0, 8), Some(0));
        assert_eq!(s.next_unwritten(2, 3), None);
        assert_eq!(s.next_unwritten(2, 8), Some(3));
        assert_eq!(s.n_written, 1);
        assert!(!s.complete());
        s.failed.insert(0);
        assert_eq!(s.complete(), false);
    }

    fn unreachable_hasher() -> PieceHasher {
        // a minimal valid manifest just to obtain a hasher
        let raw: Vec<u8> = {
            use std::io::Write;
            let mut v = Vec::new();
            v.write_all(&[0x87]).unwrap();
            let kv_str = |v: &mut Vec<u8>, k: &str| {
                v.push(0xa0 | k.len() as u8);
                v.extend_from_slice(k.as_bytes());
            };
            kv_str(&mut v, "files");
            v.extend_from_slice(&[0x91, 0x83]);
            kv_str(&mut v, "path");
            v.extend_from_slice(&[0xa1, b'a']);
            kv_str(&mut v, "size");
            v.push(1);
            kv_str(&mut v, "offset");
            v.push(0);
            kv_str(&mut v, "size");
            v.push(1);
            kv_str(&mut v, "piece_size");
            v.push(1);
            kv_str(&mut v, "piece_count");
            v.push(1);
            kv_str(&mut v, "pieces");
            v.extend_from_slice(&[0xc4, 32]);
            v.extend_from_slice(&[0u8; 32]);
            kv_str(&mut v, "salt");
            v.extend_from_slice(&[0xc4, 1, 7]);
            kv_str(&mut v, "hash_alg");
            v.extend_from_slice(&[0xa7]);
            v.extend_from_slice(b"blake2b");
            v
        };
        Manifest::parse(&raw).unwrap().hasher()
    }

    #[test]
    fn prefix_hasher_table() {
        let mut t: HMap<u32> = HMap::default();
        for i in 0..1000u32 {
            let mut h = [0u8; 32];
            h[..4].copy_from_slice(&i.to_le_bytes());
            h[31] = 9;
            t.insert(h, i);
        }
        let mut k = [0u8; 32];
        k[..4].copy_from_slice(&777u32.to_le_bytes());
        k[31] = 9;
        assert_eq!(t.get(&k), Some(&777));
    }
}
