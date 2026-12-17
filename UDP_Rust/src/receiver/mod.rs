//! Receiver (spec section 5): a re-implementation of udp.py's `Receiver`.
//!
//! Threads: recv (parse, T1 lookup, buffer copy) | verify workers x N (verify, write, ACK) | supervisor = the calling
//! thread (results, per-source tick, fetch tick, exit checks, progress). One `Mutex<Core>` guards all state; verify
//! hashing and disk writes run outside it.
mod state;
mod files;
mod worker;

use self::state::{Core, Slot};
use crate::util::{self, Args};
use crate::{events, manifest::Manifest};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

// ── configuration ──────────────────────────────────────────────────────

/// `--exit-after` (spec 5.11). 0 / None disables a mode.
#[derive(Clone, Debug)]
pub struct Policy {
    pub idle: f64,
    pub nprogress: f64,
    pub total: f64,
    pub speed: Option<(u64, f64)>,
    pub speed_write: Option<(u64, f64)>,
    pub start: f64,
}

impl Policy {
    fn parse(items: &[&str], start: f64) -> Result<Policy, String> {
        let mut p = Policy { idle: 5.0, nprogress: 30.0, total: 0.0, speed: None, speed_write: None, start };
        for it in items {
            let (mode, val) = it.split_once(':').ok_or_else(|| format!("--exit-after {it:?}: expected MODE:VALUE"))?;
            let mode = mode.trim().to_ascii_lowercase();
            match mode.as_str() {
                "idle" => p.idle = util::parse_time(val)?,
                "nprogress" => p.nprogress = util::parse_time(val)?,
                "total" => p.total = util::parse_time(val)?,
                "speed" | "speed-write" => {
                    let (rate, win) = match val.split_once('@') {
                        Some((r, w)) => (r, util::parse_time(w)?),
                        None => (val, 30.0),
                    };
                    let spec = Some((util::parse_size(rate)?, win));
                    if mode == "speed" {
                        p.speed = spec
                    } else {
                        p.speed_write = spec
                    }
                }
                _ => return Err(format!("--exit-after: unknown mode {mode:?} (idle, nprogress, total, speed, speed-write)")),
            }
        }
        Ok(p)
    }
    fn describe(&self) -> Value {
        let f = |s: &Option<(u64, f64)>| match s {
            Some((r, w)) => json!(format!("{r}B/s@{w}s")),
            None => json!(0),
        };
        json!({"idle": self.idle, "nprogress": self.nprogress, "total": self.total, "speed": f(&self.speed), "speed-write": f(&self.speed_write)})
    }
}

pub struct Cfg {
    pub seg: u64,
    pub max_retries: u32,
    pub max_pieces: u64,
    pub policy: Policy,
    pub auto_exit: bool,
    pub source_timeout: f64,
    pub ping_cont: Option<f64>,
    pub ping_label: String,
    pub stall: f64,
    pub mnck_blocks: Option<u64>, // None = auto
    pub mnck_y: f64,
    pub cooldown: f64,
    pub reply_window: f64,
    pub reorder_window: u64,
    pub max_inflight: u64,
    pub recv_limit: u64,
    pub verify_workers: usize,
    pub reuse_buffer: bool,
    pub max_manifest: u64,
    pub delete_grace: Option<f64>,
    pub save_manifest: Option<String>,
    pub open_files: usize,
    pub max_sources: usize,
    pub expect: usize,
    pub open_ended: bool, // --expect-sources with no --max-sources and no named slots: no ceiling
    pub verify_final: bool,
    pub save_path: Option<PathBuf>,
}

impl Cfg {
    fn from_args(a: &Args) -> Result<Cfg, String> {
        let seg = a.size("--segment-size", 1200)?;
        if !(1..=65000).contains(&seg) {
            return Err("--segment-size out of range".into());
        }
        let max_retries = a.int("--max-retries", 16)?;
        if max_retries < 1 {
            return Err("--max-retries must be >= 1".into());
        }
        let pi = a.get("--ping-interval").unwrap_or("adaptive").trim().to_ascii_lowercase();
        let ping_cont = if let Some(v) = pi.strip_prefix("continuous:") {
            Some(util::parse_time(v)?)
        } else if pi != "adaptive" {
            return Err("--ping-interval: adaptive | continuous:DURATION".into());
        } else {
            None
        };
        let start = a.secs("--start-timeout", 60.0)?;
        let stall = a.secs("--stall", 2.0)?;
        let mnck_y = a.secs("--mnck-interval", 1.0)?;
        let mnck_blocks = match a.get("--mnck-blocks") {
            None | Some("auto") => None,
            Some(v) => Some(v.trim().parse::<u64>().map_err(|_| format!("--mnck-blocks: not a number: {v:?}"))?.max(1)),
        };
        let cooldown = stall.max(mnck_y);
        let max_sources = a.int("--max-sources", 0)?;
        let expect = a.int("--expect-sources", 0)?;
        let open_files = a.int("--open-files", 64)?;
        if max_sources < 0 || expect < 0 || open_files < 1 {
            return Err("--max-sources / --expect-sources must be >= 0 and --open-files >= 1".into());
        }
        let vw = a.int("--verify-workers", 0)?;
        let verify_workers = if vw > 0 { vw as usize } else { std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1) };
        Ok(Cfg {
            seg,
            max_retries: max_retries as u32,
            max_pieces: a.int("--max-pieces", 0)?.max(0) as u64,
            policy: Policy::parse(&a.all("--exit-after"), start)?,
            auto_exit: a.flag("--auto-exit"),
            source_timeout: a.secs("--source-timeout", 30.0)?,
            ping_cont,
            ping_label: pi,
            stall,
            mnck_blocks,
            mnck_y,
            cooldown,
            reply_window: 0.05f64.max(0.5f64.min(0.5 * cooldown)),
            reorder_window: a.size("--reorder-window", 16384)?,
            max_inflight: a.size("--max-inflight", 0)?,
            recv_limit: a.size("--recv-limit", 64 << 20)?,
            verify_workers,
            reuse_buffer: !a.flag("--no-reuse-buffer"),
            max_manifest: a.size("--max-manifest", 64 << 20)?,
            delete_grace: match a.get("--delete-completed-sources") {
                None => None,
                Some(v) => Some(util::parse_time(v)?),
            },
            save_manifest: a.get("--save-manifest").map(|s| s.to_string()),
            open_files: open_files as usize,
            max_sources: max_sources as usize,
            expect: expect as usize,
            open_ended: expect > 0 && max_sources == 0 && a.all("--sourceid").is_empty() && a.get("--manifest").is_none(),
            verify_final: a.flag("--verify-final"),
            save_path: a.get("--save-path").map(PathBuf::from),
        })
    }
}

// ── shared state ───────────────────────────────────────────────────────

macro_rules! stats {
    ($($f:ident),* $(,)?) => {
        #[derive(Default)]
        pub struct Stats { $(pub $f: AtomicU64),* }
        impl Stats {
            pub fn to_json(&self) -> serde_json::Map<String, Value> {
                let mut m = serde_json::Map::new();
                $(m.insert(stringify!($f).to_string(), json!(self.$f.load(Relaxed)));)*
                m
            }
        }
    };
}
stats!(datagrams, crc_fail, bad_frame, bad_len, bad_index, unknown_hash, dropped, dup_blocks, accepted, pieces_ok, pieces_bad,
       bytes_written, fanout_writes, acks, nacks, mncks, mnck_blocks, hole_reqs, manifests_fetched, pings, after_death, parked,
       unique_bytes);

pub fn inc(a: &AtomicU64) {
    a.fetch_add(1, Relaxed);
}

/// Result of a delivery, consumed by the supervisor (it owns replies to the sender).
pub enum Res {
    Ok(u32, u32),
    Bad(u32, u32),
}

/// Completed partial-piece buffers waiting for a verify worker.
pub struct VerifyQ {
    q: Mutex<VecDeque<state::PieceBuf>>,
    cv: Condvar,
    closed: AtomicBool,
}

impl VerifyQ {
    fn new() -> VerifyQ {
        VerifyQ { q: Mutex::new(VecDeque::new()), cv: Condvar::new(), closed: AtomicBool::new(false) }
    }
    pub fn push(&self, pb: state::PieceBuf) {
        self.q.lock().unwrap_or_else(|e| e.into_inner()).push_back(pb);
        self.cv.notify_one();
    }
    /// None = closed and drained.
    pub fn pop(&self) -> Option<state::PieceBuf> {
        let mut g = self.q.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(x) = g.pop_front() {
                return Some(x);
            }
            if self.closed.load(Relaxed) {
                return None;
            }
            g = self.cv.wait_timeout(g, Duration::from_millis(200)).unwrap_or_else(|e| e.into_inner()).0;
        }
    }
    fn len(&self) -> usize {
        self.q.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
    fn close(&self) {
        self.closed.store(true, Relaxed);
        self.cv.notify_all();
    }
}

pub struct Shared {
    pub cfg: Arc<Cfg>,
    pub sock: Arc<UdpSocket>,
    pub core: Mutex<Core>,
    pub files: Arc<files::FileCache>,
    pub st: Arc<Stats>,
    pub vq: Arc<VerifyQ>,
    pub halt: AtomicBool,
    /// Set while `dead_addrs` / `forbid_addrs` are non-empty, so the recv hot path skips the extra lock.
    pub addr_filter: AtomicBool,
}

impl Shared {
    pub fn lock(&self) -> std::sync::MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }
}

// ── event helpers (udp.py `Out`) ───────────────────────────────────────

pub fn log(msg: &str) {
    events::emit("log", json!({ "msg": msg }));
}
/// Plain line on stderr (udp.py `out.err`).
pub fn err(msg: &str) {
    eprintln!("{msg}");
}
pub fn event(name: &str, fields: Value) {
    events::emit(name, fields);
}

// ── socket ─────────────────────────────────────────────────────────────

/// `--listen`: bare number = 0.0.0.0:PORT, `[v6]:PORT`, `host:PORT` (v4 host, empty = any).
fn parse_listen(s: &str) -> Result<SocketAddr, String> {
    let bad = || format!("bad listen: {s:?}");
    if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(SocketAddr::from(([0, 0, 0, 0], s.parse::<u16>().map_err(|_| bad())?)));
    }
    if let Some(rest) = s.strip_prefix('[') {
        let (host, port) = rest.split_once("]:").ok_or_else(|| format!("bad IPv6 (need [host]:port): {s:?}"))?;
        let ip: std::net::Ipv6Addr = host.parse().map_err(|_| bad())?;
        return Ok(SocketAddr::from((ip, port.parse::<u16>().map_err(|_| bad())?)));
    }
    if let Some((host, port)) = s.rsplit_once(':') {
        let port: u16 = port.parse().map_err(|_| bad())?;
        let host = if host.is_empty() { "0.0.0.0" } else { host };
        if let Ok(ip) = host.parse::<std::net::Ipv4Addr>() {
            return Ok(SocketAddr::from((ip, port)));
        }
        return (host, port).to_socket_addrs().map_err(|_| bad())?.find(|a| a.is_ipv4()).ok_or_else(bad);
    }
    Err(bad())
}

#[cfg(windows)]
fn disable_udp_connreset(sock: &socket2::Socket) {
    // SIO_UDP_CONNRESET = _WSAIOW(IOC_VENDOR, 12): without this an ICMP port-unreachable makes recvfrom fail with WSAECONNRESET
    use std::os::windows::io::AsRawSocket;
    use windows_sys::Win32::Networking::WinSock::WSAIoctl;
    const SIO_UDP_CONNRESET: u32 = 0x9800000C;
    let off: u32 = 0;
    let mut ret: u32 = 0;
    unsafe {
        WSAIoctl(sock.as_raw_socket() as usize, SIO_UDP_CONNRESET, &off as *const u32 as *const _, 4, std::ptr::null_mut(), 0, &mut ret, std::ptr::null_mut(), None);
    }
}

fn bind_socket(addr: SocketAddr) -> Result<(UdpSocket, usize), String> {
    use socket2::{Domain, Protocol, Socket, Type};
    let dom = if addr.is_ipv4() { Domain::IPV4 } else { Domain::IPV6 };
    let s = Socket::new(dom, Type::DGRAM, Some(Protocol::UDP)).map_err(|e| e.to_string())?;
    let _ = s.set_reuse_address(true);
    let _ = s.set_recv_buffer_size(8 << 20);
    #[cfg(windows)]
    disable_udp_connreset(&s);
    s.bind(&addr.into()).map_err(|e| format!("cannot bind {addr}: {e}"))?;
    let rcvbuf = s.recv_buffer_size().unwrap_or(0);
    let sock: UdpSocket = s.into();
    sock.set_read_timeout(Some(Duration::from_millis(200))).map_err(|e| e.to_string())?;
    Ok((sock, rcvbuf))
}

// ── entry ──────────────────────────────────────────────────────────────

pub fn run(a: &Args) -> i32 {
    let cfg = match Cfg::from_args(a) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            err(&format!("error: {e}"));
            return crate::EXIT_USAGE;
        }
    };
    match setup_and_run(a, cfg) {
        Ok(code) => code,
        Err((code, msg)) => {
            err(&format!("error: {msg}"));
            code
        }
    }
}

/// Slot / prebound-manifest setup exactly as udp.py `main()`.
fn build_slots(a: &Args, cfg: &Cfg) -> Result<(Vec<Slot>, Vec<(usize, Manifest, Vec<u8>)>), (i32, String)> {
    let usage = |m: String| (crate::EXIT_USAGE, m);
    let ids: Vec<String> = a.all("--sourceid").iter().map(|s| s.to_string()).collect();
    let manis = a.pairs("--manisource");
    if manis.len() > ids.len() {
        return Err(usage(format!("--manisource without a matching --sourceid ({} manisource, {} sourceid)", manis.len(), ids.len())));
    }
    let mut seen = std::collections::HashSet::new();
    if !ids.iter().all(|i| seen.insert(i.clone())) {
        return Err(usage("duplicate --sourceid".into()));
    }
    let mut slots: Vec<Slot> = Vec::new();
    let mut pre: Vec<(usize, Manifest, Vec<u8>)> = Vec::new();
    let load = |p: &str| -> Result<(Manifest, Vec<u8>), (i32, String)> {
        let raw = std::fs::read(p).map_err(|e| (crate::EXIT_FAIL, format!("{p}: {e}")))?;
        Manifest::parse(&raw).map(|m| (m, raw)).map_err(|e| (crate::EXIT_FAIL, format!("{p}: {e}")))
    };
    if let Some(mp) = a.get("--manifest") {
        let sp = cfg.save_path.clone().ok_or_else(|| usage("--save-path is required with --manifest".into()))?;
        let (m, raw) = load(mp)?;
        slots.push(Slot::new("manifest", sp, false));
        pre.push((slots.len() - 1, m, raw));
    }
    for (lab, (mp, root)) in ids.iter().zip(manis.iter()) {
        let (m, raw) = load(mp)?;
        slots.push(Slot::new(lab, PathBuf::from(root), false));
        pre.push((slots.len() - 1, m, raw));
    }
    let mut deferred: Vec<String> = ids.iter().skip(manis.len()).cloned().collect();
    if deferred.is_empty() && pre.is_empty() && cfg.max_sources == 0 && cfg.expect == 0 {
        deferred.push("default".into());
    }
    if !deferred.is_empty() {
        let sp = cfg.save_path.clone().ok_or_else(|| usage("deferred --sourceid slots need --save-path".into()))?;
        let many = deferred.len() > 1;
        for lab in &deferred {
            let p = if many { sp.join(lab) } else { sp.clone() };
            slots.push(Slot::new(lab, p, false));
        }
    }
    if cfg.max_sources > 0 && slots.len().max(cfg.expect) > cfg.max_sources {
        return Err(usage(format!("--max-sources {} is below the named slots or --expect-sources", cfg.max_sources)));
    }
    let want = if cfg.open_ended { cfg.expect } else { cfg.max_sources };
    if want > slots.len() {
        let sp = cfg.save_path.clone().ok_or_else(|| usage("--max-sources / --expect-sources need --save-path".into()))?;
        for i in slots.len() + 1..=want {
            slots.push(Slot::new(&format!("auto{i}"), sp.clone(), true));
        }
    }
    if cfg.expect > slots.len() {
        return Err(usage(format!("--expect-sources {} is more than the {} slot(s)", cfg.expect, slots.len())));
    }
    Ok((slots, pre))
}

fn setup_and_run(a: &Args, cfg: Arc<Cfg>) -> Result<i32, (i32, String)> {
    let (slots, prebound) = build_slots(a, &cfg)?;
    let listen = parse_listen(a.get("--listen").unwrap_or("9000")).map_err(|e| (crate::EXIT_FAIL, e))?;
    let (sock, rcvbuf) = bind_socket(listen).map_err(|e| (crate::EXIT_FAIL, e))?;
    let sock = Arc::new(sock);
    let local = sock.local_addr().map_err(|e| (crate::EXIT_FAIL, e.to_string()))?;
    crate::dbg_line!("receiver bound {local}; SO_RCVBUF={rcvbuf}");
    // the very first event: udp.py waits for it (a calling program may wait on it to learn the port)
    event("listening", json!({"addr": format!("{}:{}", local.ip(), local.port()), "ip": local.ip().to_string(), "port": local.port()}));

    let st = Arc::new(Stats::default());
    let vq = Arc::new(VerifyQ::new());
    let (res_tx, res_rx) = mpsc::channel::<Res>();
    let files = Arc::new(files::FileCache::new(cfg.open_files));
    let mut core = Core::new(cfg.clone(), sock.clone(), st.clone(), vq.clone(), files.clone(), res_tx, slots);
    for (si, m, _raw) in &prebound {
        core.register(*si, m).map_err(|e| (crate::EXIT_FAIL, e))?;
    }
    let sh = Arc::new(Shared { cfg: cfg.clone(), sock: sock.clone(), core: Mutex::new(core), files, st, vq, halt: AtomicBool::new(false), addr_filter: AtomicBool::new(false) });
    let code = supervise(&sh, res_rx, rcvbuf);
    Ok(code)
}

fn supervise(sh: &Arc<Shared>, res_rx: mpsc::Receiver<Res>, rcvbuf: usize) -> i32 {
    let cfg = sh.cfg.clone();
    let sn = sh.sock.local_addr().unwrap();
    {
        let c = sh.lock();
        event(
            "start",
            json!({
                "mode": "receiver", "listening": format!("{}:{}", sn.ip(), sn.port()), "rcvbuf": rcvbuf,
                "slots": c.slot_labels(), "prebound": c.prebound_labels(),
                "segment_size": cfg.seg, "verify_workers": cfg.verify_workers, "reuse_buffer": cfg.reuse_buffer,
                "exit_after": cfg.policy.describe(), "source_timeout": cfg.source_timeout, "ping": cfg.ping_label,
                "expect_sources": cfg.expect, "open_files": cfg.open_files, "engine": "rust",
            }),
        );
    }
    if rcvbuf < (4 << 20) {
        log(&format!("note: SO_RCVBUF is only {rcvbuf} B (kernel clamp net.core.rmem_max); expect drops at high send rates"));
    }
    let recv_t = {
        let sh = sh.clone();
        std::thread::Builder::new().name("recv".into()).spawn(move || worker::recv_loop(&sh)).expect("spawn recv")
    };
    let workers: Vec<_> = (0..cfg.verify_workers)
        .map(|i| {
            let sh = sh.clone();
            std::thread::Builder::new().name(format!("verify{i}")).spawn(move || worker::verify_loop(&sh)).expect("spawn verify")
        })
        .collect();

    let t0 = util::now();
    #[allow(unused_assignments)]
    let mut reason = String::from("?");
    let mut last_work = 0.0f64;
    let mut stopped_by_signal = false;
    loop {
        // results: wait up to 50 ms for the first, then drain
        match res_rx.recv_timeout(Duration::from_millis(50)) {
            Ok(first) => {
                let mut c = sh.lock();
                c.handle_result(first);
                while let Ok(r) = res_rx.try_recv() {
                    c.handle_result(r);
                }
            }
            Err(_) => {}
        }
        let now = util::now();
        if util::stopping() {
            reason = "signal".into();
            stopped_by_signal = true;
            break;
        }
        if now - last_work < 0.02 {
            continue; // coalesce: under an ACK storm the tick work still runs ~50x/s
        }
        last_work = now;
        let mut spawn_final: Vec<u32> = Vec::new();
        let why = {
            let mut c = sh.lock();
            let why = c.supervise_tick(now, t0, &mut spawn_final);
            sh.addr_filter.store(c.has_addr_filter(), Relaxed);
            why
        };
        for si in spawn_final {
            let sh2 = sh.clone();
            std::thread::Builder::new().name(format!("final{si}")).spawn(move || worker::final_verify(&sh2, si)).ok();
        }
        if let Some(w) = why {
            reason = w;
            crate::dbg_line!("receiver stopping: {reason}");
            break;
        }
    }
    sh.halt.store(true, Relaxed);
    let deadline = util::now() + 3.0;
    while sh.vq.len() > 0 && util::now() < deadline {
        util::sleep(0.05);
    }
    sh.vq.close();
    for w in workers {
        let _ = w.join();
    }
    let _ = recv_t.join();
    sh.files.close_all();

    let el = util::now() - t0;
    let (summary, ok, msg) = {
        let c = sh.lock();
        c.summary(el, &reason)
    };
    log("");
    event("summary", Value::Object(summary));
    if !ok {
        err(&format!("error: {msg}"));
        event("error", json!({ "msg": msg }));
    }
    if ok {
        crate::EXIT_OK
    } else if stopped_by_signal {
        crate::stop_code()
    } else {
        crate::EXIT_FAIL
    }
}
