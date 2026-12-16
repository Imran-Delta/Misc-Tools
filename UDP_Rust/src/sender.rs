//! Sender (spec section 4): a re-implementation of udp.py's `SenderRun`.
//!
//! Threads: main (reads blocks, packs GSO batches, runs `service`, the end-game loop), a small pool of send workers
//! (FREE vs Python's thread per batch: memory is still bounded by `--gso-limit` through the queue depth), and a listener.
//! Output: JSON events on stdout (`start`, `progress`, `log`, `summary`, `error`), warnings on stderr.
use crate::events::{self, emit};
use crate::manifest::{blake2b_256, resolve_send_paths, Geo, Manifest};
use crate::util::{self, now, stopping, Args};
use crate::wire::*;
use crate::{EXIT_FAIL, EXIT_OK, EXIT_USAGE};
use serde_json::json;
use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::thread;
use std::time::Duration;

const SEND_RETRIES: usize = 500; // ENOBUFS / EAGAIN: 500 x 1 ms (spec 4.1)
const OPEN_FILES: usize = 64; // source files kept open by the reader (bounded handle set)
const JOIN_WAIT: f64 = 5.0; // in-flight batches get this long to leave before DEATH / exit
const PING_PATIENCE: f64 = 15.0; // all pieces ACKed: keep waiting for DONE this long after the receiver's last PING

#[cfg(unix)]
const E_NOBUFS: i32 = libc::ENOBUFS;
#[cfg(windows)]
const E_NOBUFS: i32 = 10055; // WSAENOBUFS

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Python's `{:g}` for the values we print (timers).
fn fmt_g(x: f64) -> String {
    if x == x.trunc() && x.abs() < 1e15 {
        format!("{}", x as i64)
    } else {
        format!("{x}")
    }
}

fn note(msg: &str) {
    emit("log", json!({ "msg": msg }));
}
fn warn(msg: &str) {
    eprintln!("{msg}");
}

struct AtomF(AtomicU64);
impl AtomF {
    fn new(v: f64) -> Self {
        AtomF(AtomicU64::new(v.to_bits()))
    }
    fn get(&self) -> f64 {
        f64::from_bits(self.0.load(Relaxed))
    }
    fn set(&self, v: f64) {
        self.0.store(v.to_bits(), Relaxed)
    }
}

// ── GSO ────────────────────────────────────────────────────────────────

/// One `sendmsg` with a UDP_SEGMENT control message: the kernel cuts `buf` into `seg`-byte datagrams.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn gso_sendmsg(fd: std::os::fd::RawFd, buf: &[u8], seg: u16, to: Option<&socket2::SockAddr>) -> io::Result<()> {
    const SOL_UDP: libc::c_int = 17;
    const UDP_SEGMENT: libc::c_int = 103;
    unsafe {
        let mut iov = libc::iovec { iov_base: buf.as_ptr() as *mut libc::c_void, iov_len: buf.len() };
        let mut cbuf = [0u64; 4]; // CMSG_SPACE(2) is 24 on 64-bit, 20 on 32-bit
        let mut msg: libc::msghdr = std::mem::zeroed();
        if let Some(name) = to {
            msg.msg_name = name.as_ptr() as *mut libc::c_void;
            msg.msg_namelen = name.len();
        }
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = cbuf.as_mut_ptr() as *mut libc::c_void;
        msg.msg_controllen = libc::CMSG_SPACE(2) as _;
        let cm = libc::CMSG_FIRSTHDR(&msg);
        (*cm).cmsg_level = SOL_UDP;
        (*cm).cmsg_type = UDP_SEGMENT;
        (*cm).cmsg_len = libc::CMSG_LEN(2) as _;
        std::ptr::copy_nonoverlapping(seg.to_ne_bytes().as_ptr(), libc::CMSG_DATA(cm), 2);
        if libc::sendmsg(fd, &msg, libc::MSG_NOSIGNAL) < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
}

/// Ok if UDP_SEGMENT really splits one sendmsg into several datagrams (Linux 4.18+). Older kernels (many Android
/// phones run 4.14) accept the option and send ONE big IP-fragmented datagram, which the receiver reads as a single
/// block: 51 of every 52 blocks silently vanish. Checked once at start-up over loopback.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn gso_selftest() -> Result<(), String> {
    use std::os::fd::AsRawFd;
    let bind = || UdpSocket::bind(("127.0.0.1", 0)).map_err(|e| format!("self-test socket: {e}"));
    let (rx, tx) = (bind()?, bind()?);
    rx.set_read_timeout(Some(Duration::from_millis(500))).ok();
    tx.connect(rx.local_addr().map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    gso_sendmsg(tx.as_raw_fd(), &[0u8; 32], 16, None).map_err(|e| format!("self-test sendmsg failed ({e})"))?;
    let mut got = [0u8; 64];
    match rx.recv(&mut got) {
        Ok(16) => Ok(()),
        Ok(n) => Err(format!("this kernel ignores UDP_SEGMENT (one {n} B datagram arrived instead of two 16 B)")),
        Err(e) => Err(format!("self-test receive failed ({e})")),
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn gso_selftest() -> Result<(), String> {
    Err("not Linux".into())
}

// ── pacing ─────────────────────────────────────────────────────────────

/// `--rate` pacing (spec 4.1): per batch `next_t = max(next_t, now) + n*(slot+28)/rate`. 28 also for IPv6 (parity).
#[derive(Default)]
struct Pacer {
    next_t: f64,
    adapt: Option<Adapt>,
}
impl Pacer {
    /// Seconds to wait before this batch may leave (<= 0: none).
    fn lag(&mut self, now: f64, n: usize, slot: usize, rate: u64) -> f64 {
        self.next_t = self.next_t.max(now) + (n * (slot + 28)) as f64 / rate as f64;
        self.next_t - now
    }
}

/// Sender-side adaptive rate (`--adapt on`, the default; `--rate` is the ceiling). The receiver never says "slow
/// down", but every lost datagram comes back as a resend request, so `requested blocks / blocks sent` is the loss
/// signal. The controller brackets the link's capacity: `lo` is the highest rate that stayed clean, `hi` the lowest
/// that lost. It ramps x1.5 per step until the first loss, falls back to `lo`, then halves the gap one 3 s probe at a
/// time until `hi` is within 5% of `lo`, and probes 5% above `lo` after 20 s without a change in case the link got
/// faster. A step is judged only when its own sends and the requests they cause (about 1 s later) are in: 3 s.
/// Guards: if the target is not what limits the send rate (sender CPU, a full socket buffer) it stops chasing it;
/// if cutting the rate does not lower the loss it stops cutting; it freezes for the last 3% of the first pass.
const ADAPT_START: f64 = 4.0 * 1048576.0;
const ADAPT_MIN: f64 = 262144.0;
const ADAPT_MAX: f64 = 17179869184.0;
const ADAPT_GROW: f64 = 1.5;
const ADAPT_SAMPLE: u64 = 500; // fewer blocks than this in a window: no verdict
const ADAPT_STEP_TICKS: usize = 3; // seconds before a new rate can be judged
const ADAPT_REPROBE_TICKS: usize = 20;

struct Adapt {
    tol: f64,
    cap: f64,
    wire: f64, // bytes per block on the wire
    rate: f64,
    lo: f64,
    hi: f64, // infinity until a loss is seen
    ring: std::collections::VecDeque<(f64, u64, u64)>, // (time, blocks sent, blocks requested), cumulative, one per second
    next_tick: f64,
    ticks: usize,
    step_at: usize,
    amb: u32,
    futile: u32,
    gave_up: bool,
    first_loss: f64,
    last_loss: (f64, f64),
}
impl Adapt {
    fn new(cap: u64, tol: f64, start: u64, wire: f64) -> Adapt {
        let cap = if cap > 0 { cap as f64 } else { ADAPT_MAX };
        let start = if start > 0 { start as f64 } else { ADAPT_START };
        Adapt {
            tol,
            cap,
            wire,
            rate: start.clamp(ADAPT_MIN.min(cap), cap),
            lo: 0.0,
            hi: f64::INFINITY,
            ring: Default::default(),
            next_tick: 0.0,
            ticks: 0,
            step_at: 0,
            amb: 0,
            futile: 0,
            gave_up: false,
            first_loss: 0.0,
            last_loss: (0.0, 0.0),
        }
    }
    /// Current rate in bytes/s; samples the counters once a second. `frozen`: the first pass is nearly done.
    fn rate(&mut self, now: f64, sent: u64, req: u64, frozen: bool) -> u64 {
        if self.ring.is_empty() {
            self.ring.push_back((now, sent, req));
            self.next_tick = now + 1.0;
        } else if now >= self.next_tick {
            self.next_tick = now + 1.0;
            self.ring.push_back((now, sent, req));
            if self.ring.len() > 6 {
                self.ring.pop_front();
            }
            self.ticks += 1;
            if !frozen && !self.gave_up {
                self.step();
            }
        }
        self.rate as u64
    }
    fn step(&mut self) {
        let n = self.ring.len();
        if n < 4 || self.ticks < self.step_at + ADAPT_STEP_TICKS {
            return;
        }
        // sends over the last two whole seconds before the previous tick, the requests they caused over the last two
        let (t3, s3, _) = self.ring[n - 4];
        let (t1, s1, _) = self.ring[n - 2];
        let (q2, q0) = (self.ring[n - 3].2, self.ring[n - 1].2);
        let ds = s1.saturating_sub(s3);
        let (d1, d2) = (self.ring[n - 3].1.saturating_sub(s3), s1.saturating_sub(self.ring[n - 3].1));
        // a window with a stalled second (the start-up wait, a pause) says nothing about the rate: no verdict
        if ds < ADAPT_SAMPLE || d1.min(d2) * 10 < d1.max(d2) {
            return;
        }
        let f = q0.saturating_sub(q2) as f64 / ds as f64;
        let actual = ds as f64 * self.wire / (t1 - t3).max(0.5);
        let limited = actual < 0.8 * self.rate;
        let eff = if limited { self.rate.min(actual * 1.1) } else { self.rate };
        let loss = if f > 3.0 * self.tol {
            true
        } else if f > self.tol {
            self.amb += 1;
            self.amb >= 2
        } else {
            self.amb = 0;
            false
        };
        if loss {
            self.amb = 0;
            self.on_loss(f, eff);
        } else if f <= self.tol {
            self.on_clean(eff, actual, limited);
        }
    }
    fn on_loss(&mut self, f: f64, eff: f64) {
        if self.first_loss == 0.0 {
            self.first_loss = eff;
        }
        let (lr, lf) = self.last_loss;
        self.futile = if lr > 0.0 && eff < 0.8 * lr && f >= 0.8 * lf { self.futile + 1 } else { 0 };
        self.last_loss = (eff, f);
        if self.futile >= 2 {
            self.gave_up = true;
            let to = self.first_loss;
            self.set(to, &format!("loss {:.0}% no longer follows the rate: stopped adapting", f * 100.0));
            return;
        }
        self.hi = self.hi.min(eff);
        if self.lo >= self.hi {
            self.lo = 0.85 * self.hi;
        }
        let to = if self.lo > 0.0 { self.lo } else { 0.7 * self.hi };
        self.set(to, &format!("loss {:.1}% at {:.2} MiB/s", f * 100.0, eff / 1048576.0));
    }
    fn on_clean(&mut self, eff: f64, actual: f64, limited: bool) {
        self.futile = 0;
        self.lo = self.lo.max(eff.min(actual)); // credit only what was really sent without loss
        if self.lo >= self.hi {
            self.hi = f64::INFINITY;
        }
        let idle = self.ticks - self.step_at >= ADAPT_REPROBE_TICKS;
        let (next, why) = if limited {
            // the target is not what limits the send rate: hug what the sender really achieves, probe up now and then
            (if idle { self.rate * 1.3 } else { (actual * 1.3).min(self.rate) }, "target not reached, following the real rate")
        } else if self.hi.is_infinite() {
            (self.rate * ADAPT_GROW, "clean, ramping")
        } else if self.hi > self.lo * 1.05 {
            (0.5 * (self.lo + self.hi), "clean, narrowing")
        } else if idle {
            self.hi *= 1.15;
            ((self.lo * 1.05).min(self.hi), "settled, probing a little higher")
        } else {
            return;
        };
        self.set(next, why);
    }
    fn set(&mut self, to: f64, why: &str) {
        let to = to.clamp(ADAPT_MIN.min(self.cap), self.cap);
        if (to - self.rate).abs() < 1.0 {
            return;
        }
        let hi = if self.hi.is_finite() { format!("{:.2}", self.hi / 1048576.0) } else { "none".into() };
        crate::dbg_line!("adapt: {:.2} -> {:.2} MiB/s ({why}; clean up to {:.2}, loss from {hi})", self.rate / 1048576.0, to / 1048576.0, self.lo / 1048576.0);
        self.rate = to;
        self.step_at = self.ticks;
    }
}

// ── disk reader ────────────────────────────────────────────────────────

#[cfg(unix)]
fn read_exact_at(f: &File, buf: &mut [u8], off: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(f, buf, off)
}
#[cfg(windows)]
fn read_exact_at(f: &File, buf: &mut [u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut got = 0;
    while got < buf.len() {
        let n = f.seek_read(&mut buf[got..], off)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        got += n;
        off += n as u64;
    }
    Ok(())
}

/// Stream reader over the manifest's files: positional reads (no shared cursor), at most `OPEN_FILES` handles open,
/// least recently used closed first. Main thread only.
struct Reader {
    paths: Vec<PathBuf>,
    fsizes: Vec<u64>,
    offsets: Vec<u64>,
    open: HashMap<usize, File>,
    lru: VecDeque<usize>,
    cap: usize,
}

impl Reader {
    fn new(m: &Manifest, paths: Vec<PathBuf>) -> Reader {
        Reader {
            paths,
            fsizes: m.files.iter().map(|f| f.size).collect(),
            offsets: m.files.iter().map(|f| f.offset).collect(),
            open: HashMap::new(),
            lru: VecDeque::new(),
            cap: OPEN_FILES,
        }
    }

    fn file(&mut self, idx: usize) -> Result<&File, String> {
        if self.open.contains_key(&idx) {
            if self.lru.back() != Some(&idx) {
                self.lru.retain(|x| *x != idx);
                self.lru.push_back(idx);
            }
        } else {
            while self.open.len() >= self.cap {
                match self.lru.pop_front() {
                    Some(old) => {
                        self.open.remove(&old);
                    }
                    None => break,
                }
            }
            let f = File::open(&self.paths[idx]).map_err(|e| format!("cannot open {}: {e}", self.paths[idx].display()))?;
            self.open.insert(idx, f);
            self.lru.push_back(idx);
        }
        Ok(&self.open[&idx])
    }

    /// Fill `buf` with stream bytes starting at `off`, across file boundaries.
    fn read_into(&mut self, mut off: u64, buf: &mut [u8]) -> Result<(), String> {
        let mut got = 0usize;
        while got < buf.len() {
            let idx = self.offsets.partition_point(|o| *o <= off);
            if idx == 0 {
                return Err(format!("stream offset {off} outside any file"));
            }
            let idx = idx - 1;
            let local = off - self.offsets[idx];
            if self.fsizes[idx] <= local {
                return Err(format!("stream offset {off} outside any file"));
            }
            let take = ((buf.len() - got) as u64).min(self.fsizes[idx] - local) as usize;
            let path = self.paths[idx].display().to_string();
            let f = self.file(idx)?;
            read_exact_at(f, &mut buf[got..got + take], local).map_err(|e| {
                if e.kind() == io::ErrorKind::UnexpectedEof {
                    format!("short read from {path} at {local}: wanted {take}")
                } else {
                    format!("read error on {path} at {local}: {e}")
                }
            })?;
            got += take;
            off += take as u64;
        }
        Ok(())
    }
}

// ── socket ─────────────────────────────────────────────────────────────

fn is_refused(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset)
}

fn retry<T>(mut f: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    for _ in 0..SEND_RETRIES {
        match f() {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock || e.raw_os_error() == Some(E_NOBUFS) => util::sleep(0.001),
            r => return r,
        }
    }
    Err(io::Error::from_raw_os_error(E_NOBUFS))
}

/// The sender's UDP socket. connected (default): the kernel filters replies by source and reports ICMP port-unreachable
/// as ConnectionRefused. reroute: unconnected, so every reply to our port arrives; `accept_frame` filters by `to`, and
/// ICMP errors are read from the error queue (Linux).
struct Tx {
    sock: UdpSocket,
    dest: SocketAddr,
    reroute: bool,
    slot: usize,
    port: u16,
    local: SocketAddr,
    local_wire: Vec<u8>,
    errq: bool,
    gso_ok: AtomicBool,
    gso_note: Mutex<Option<String>>,
    gso_why: Option<String>, // why the start-up self-test turned GSO off (None: GSO verified, or not Linux)
}

impl Tx {
    fn new(dest: SocketAddr, slot: usize, reroute: bool) -> io::Result<Tx> {
        use socket2::{Domain, Protocol, Socket, Type};
        let v6 = dest.is_ipv6();
        let s = Socket::new(if v6 { Domain::IPV6 } else { Domain::IPV4 }, Type::DGRAM, Some(Protocol::UDP))?;
        let wild: SocketAddr = if v6 { "[::]:0".parse().unwrap() } else { "0.0.0.0:0".parse().unwrap() };
        s.bind(&wild.into())?;
        let _ = s.set_send_buffer_size(8 << 20);
        let mut errq = false;
        if reroute {
            errq = enable_errqueue(&s, v6);
            if !errq {
                crate::dbg_line!("IP_RECVERR unavailable; ICMP port-unreachable cannot be detected");
            }
        } else {
            s.connect(&dest.into())?;
        }
        let sock: UdpSocket = s.into();
        sock.set_read_timeout(Some(Duration::from_millis(200)))?;
        let port = sock.local_addr()?.port();
        let my_ip = if reroute {
            // routing decision only: connect() on a throw-away socket sends nothing
            let probe = UdpSocket::bind(wild)?;
            probe.connect(dest)?;
            probe.local_addr()?.ip()
        } else {
            sock.local_addr()?.ip()
        };
        let local = SocketAddr::new(my_ip, port);
        let gso_why = gso_selftest().err();
        if let Some(w) = &gso_why {
            crate::dbg_line!("GSO not used: {w}");
        }
        Ok(Tx {
            sock,
            dest,
            reroute,
            slot,
            port,
            local,
            local_wire: addr_to_wire(&local),
            errq,
            gso_ok: AtomicBool::new(gso_why.is_none()),
            gso_note: Mutex::new(None),
            gso_why,
        })
    }

    fn send1(&self, data: &[u8]) -> io::Result<()> {
        crate::xtrace!("tx {}B -> {} head={}", data.len(), fmt_addr(&self.dest), hex(data, 12));
        retry(|| if self.reroute { self.sock.send_to(data, self.dest) } else { self.sock.send(data) }).map(|_| ())
    }

    /// `n` full slots from `buf`: one GSO sendmsg on Linux, else (or after GSO failed) one datagram at a time.
    fn send_batch(&self, buf: &[u8], n: usize) -> io::Result<()> {
        let slot = self.slot;
        if n > 1 && self.gso_ok.load(Relaxed) {
            match retry(|| self.gso_send(&buf[..n * slot])) {
                Ok(()) => return Ok(()),
                Err(e) if is_refused(&e) => return Err(e),
                Err(e) => {
                    if !gso_fatal_errno(e.raw_os_error()) {
                        return Err(e);
                    }
                    self.gso_ok.store(false, Relaxed);
                    let m = format!("GSO disabled after {e}; using send() loop");
                    crate::dbg_line!("{m}");
                    *lock(&self.gso_note) = Some(m);
                }
            }
        }
        for i in 0..n {
            self.send1(&buf[i * slot..(i + 1) * slot])?;
        }
        Ok(())
    }

    fn ctrl(&self, op: u8, payload: &[u8]) {
        if let Err(e) = self.send1(&pack_ctrl(op, payload, None)) {
            crate::xtrace!("control {} not sent: {e}", op_name(op));
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn gso_fatal_errno(c: Option<i32>) -> bool {
    matches!(c, Some(libc::EINVAL) | Some(libc::ENOPROTOOPT) | Some(libc::EOPNOTSUPP) | Some(libc::EIO) | Some(libc::EMSGSIZE))
}
#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn gso_fatal_errno(_c: Option<i32>) -> bool {
    true
}

#[cfg(any(target_os = "linux", target_os = "android"))]
const IP_RECVERR: i32 = 11;
#[cfg(any(target_os = "linux", target_os = "android"))]
const IPV6_RECVERR: i32 = 25;

#[cfg(any(target_os = "linux", target_os = "android"))]
fn enable_errqueue(s: &socket2::Socket, v6: bool) -> bool {
    use std::os::fd::AsRawFd;
    let one: libc::c_int = 1;
    let (lvl, opt) = if v6 { (libc::IPPROTO_IPV6, IPV6_RECVERR) } else { (libc::IPPROTO_IP, IP_RECVERR) };
    unsafe { libc::setsockopt(s.as_raw_fd(), lvl, opt, &one as *const _ as *const libc::c_void, std::mem::size_of::<libc::c_int>() as libc::socklen_t) == 0 }
}
#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn enable_errqueue(_s: &socket2::Socket, _v6: bool) -> bool {
    false
}

#[cfg(any(target_os = "linux", target_os = "android"))]
impl Tx {
    /// One sendmsg carrying `buf.len() / slot` segments (UDP_SEGMENT = slot).
    fn gso_send(&self, buf: &[u8]) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        let name = socket2::SockAddr::from(self.dest);
        gso_sendmsg(self.sock.as_raw_fd(), buf, self.slot as u16, self.reroute.then_some(&name))
    }

    /// Reroute mode: read the queued ICMP errors; returns how many were "connection refused".
    fn drain_errq(&self) -> usize {
        use std::os::fd::AsRawFd;
        let mut refused = 0;
        if !self.errq {
            return 0;
        }
        for _ in 0..64 {
            unsafe {
                let mut data = [0u8; 2048];
                let mut ctl = [0u64; 128];
                let mut iov = libc::iovec { iov_base: data.as_mut_ptr() as *mut libc::c_void, iov_len: data.len() };
                let mut msg: libc::msghdr = std::mem::zeroed();
                msg.msg_iov = &mut iov;
                msg.msg_iovlen = 1;
                msg.msg_control = ctl.as_mut_ptr() as *mut libc::c_void;
                msg.msg_controllen = std::mem::size_of_val(&ctl) as _;
                if libc::recvmsg(self.sock.as_raw_fd(), &mut msg, libc::MSG_ERRQUEUE | libc::MSG_DONTWAIT) < 0 {
                    break;
                }
                let mut cm = libc::CMSG_FIRSTHDR(&msg);
                while !cm.is_null() {
                    let t = (*cm).cmsg_type;
                    let dlen = (*cm).cmsg_len as usize - libc::CMSG_LEN(0) as usize;
                    if (t == IP_RECVERR || t == IPV6_RECVERR) && dlen >= 4 {
                        let mut b = [0u8; 4];
                        std::ptr::copy_nonoverlapping(libc::CMSG_DATA(cm), b.as_mut_ptr(), 4);
                        let code = u32::from_ne_bytes(b) as i32;
                        crate::xtrace!("icmp error queue: errno={code}");
                        if code == libc::ECONNREFUSED {
                            refused += 1;
                        }
                    }
                    cm = libc::CMSG_NXTHDR(&msg, cm);
                }
            }
        }
        refused
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
impl Tx {
    fn gso_send(&self, _buf: &[u8]) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    fn drain_errq(&self) -> usize {
        0
    }
}

// ── job queue (bounded; the reader blocks when it is full) ─────────────

struct Job {
    buf: Vec<u8>,
    n: usize,
}

struct JobQueue {
    q: Mutex<(VecDeque<Job>, bool)>,
    not_empty: Condvar,
    not_full: Condvar,
    cap: usize,
}

impl JobQueue {
    fn new(cap: usize) -> Self {
        JobQueue { q: Mutex::new((VecDeque::new(), false)), not_empty: Condvar::new(), not_full: Condvar::new(), cap: cap.max(1) }
    }
    /// Err(job) when closed or `abort()` turned true while waiting for room.
    fn push(&self, job: Job, abort: &dyn Fn() -> bool) -> Result<(), Job> {
        let mut g = lock(&self.q);
        loop {
            if g.1 {
                return Err(job);
            }
            if g.0.len() < self.cap {
                g.0.push_back(job);
                self.not_empty.notify_one();
                return Ok(());
            }
            if abort() {
                return Err(job);
            }
            g = self.not_full.wait_timeout(g, Duration::from_millis(100)).unwrap_or_else(|e| e.into_inner()).0;
        }
    }
    fn pop(&self) -> Option<Job> {
        let mut g = lock(&self.q);
        loop {
            if let Some(j) = g.0.pop_front() {
                self.not_full.notify_one();
                return Some(j);
            }
            if g.1 {
                return None;
            }
            g = self.not_empty.wait(g).unwrap_or_else(|e| e.into_inner());
        }
    }
    fn close(&self) {
        lock(&self.q).1 = true;
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }
}

// ── shared state ───────────────────────────────────────────────────────

#[derive(Default)]
struct Stats {
    blocks_sent: AtomicU64,
    req_blocks: AtomicU64,
    rate_now: AtomicU64,
    lo_now: AtomicU64,
    hi_now: AtomicU64,
    gave_up: AtomicBool,
    gso_batches: AtomicU64,
    resent: AtomicU64,
    nacks: AtomicU64,
    mnck_blocks: AtomicU64,
    send_err: AtomicU64,
    foreign: AtomicU64,
    manifest_chunks: AtomicU64,
}

#[derive(Default)]
struct Ctl {
    acked: HashSet<Hash>,
    given_up: HashSet<Hash>,
    retries: HashMap<Hash, u32>,
    mf_req: bool,
    mf_chunks_req: BTreeSet<u32>,
    last_mf_served: f64,
}

/// Everything resolved by `setup` (udp.py has already parsed the user's arguments).
struct Cfg {
    manifest_path: String,
    root: String,
    dest_str: String,
    dest: SocketAddr,
    seg: usize,
    batch_req: usize,
    gso_limit: u64,
    rate: u64,
    adapt: bool,
    loss_tol: f64,
    start_rate: u64,
    timer: f64,
    done_grace: f64,
    max_retries: u32,
    max_pieces: u64,
    reroute: bool,
    no_ack: bool,
    /// Pause after the first batch until the receiver says anything (or 1 s), so it can fetch the manifest before the blast.
    start_wait: bool,
}

struct Shared {
    cfg: Cfg,
    tx: Tx,
    m: Manifest,
    raw: Vec<u8>,
    geo: Geo,
    slot: usize,
    batch: usize,
    batch_note: Option<String>,
    max_workers: usize,
    n_workers: usize,
    ovh: u64,
    lim: u64,   // pieces we serve (--max-pieces or all)
    n_lim: u64, // same, clamped to piece_count
    total: u64,
    first_last_bid: u64,
    paths: Vec<PathBuf>,

    hi_block: AtomicI64,
    fatal_flag: AtomicBool,
    fatal: Mutex<Option<(String, i32)>>,
    done: AtomicBool,
    done_by_acks: AtomicBool,
    wake: (Mutex<bool>, Condvar),
    rs: Mutex<(BinaryHeap<Reverse<u32>>, HashSet<u32>)>,
    ctl: Mutex<Ctl>,
    last_rx: AtomF,
    last_ping_rx: AtomF, // last PING from the receiver (it pings while it verifies before DONE)
    timer_on: AtomicBool,
    timer_t0: AtomF,
    got_reply: AtomicBool,
    st: Stats,
    pool: Mutex<Vec<Vec<u8>>>,
    queue: JobQueue,
    pending: AtomicUsize,
    busy: AtomicUsize,
    peak: AtomicUsize,
    h2p: OnceLock<HashMap<Hash, Vec<u32>>>,
    want: OnceLock<usize>,
    warned_err: AtomicBool,
    alt_srcs: Mutex<HashSet<IpAddr>>,
}

impl Shared {
    fn build(cfg: Cfg, m: Manifest, raw: Vec<u8>, paths: Vec<PathBuf>) -> Result<Shared, (String, i32)> {
        let v6 = cfg.dest.is_ipv6();
        let slot = HDR_SIZE + cfg.seg;
        let maxp = if v6 { MAX_UDP_PAYLOAD_V6 } else { MAX_UDP_PAYLOAD_V4 };
        let lim_b = maxp / slot;
        if lim_b < 1 {
            return Err(("segment-size too large for one UDP datagram".into(), EXIT_FAIL));
        }
        let geo = Geo::new(&m, cfg.seg as u64).map_err(|e| (e, EXIT_FAIL))?;
        let want = cfg.batch_req.clamp(1, MAX_GSO_SEGS);
        let batch = want.min(lim_b);
        let batch_note = (batch != cfg.batch_req).then(|| format!("batch_size {} -> {}: one GSO sendmsg must fit {} B", cfg.batch_req, batch, maxp));
        let ovh: u64 = if v6 { 48 } else { 28 };
        let per_gso = (slot as u64 + ovh) * batch as u64;
        let max_workers = ((cfg.gso_limit / per_gso) as usize).max(1);
        let cores = thread::available_parallelism().map(|n| n.get()).unwrap_or(2);
        let n_workers = cores.clamp(2, 4).min(max_workers).max(1);
        let tx = Tx::new(cfg.dest, slot, cfg.reroute).map_err(|e| (e.to_string(), EXIT_FAIL))?;
        let lim = if cfg.max_pieces == 0 { m.piece_count } else { cfg.max_pieces };
        let n_lim = lim.min(m.piece_count);
        let total = geo.total_blocks(cfg.max_pieces);
        let first_last_bid = geo.chunks_in_piece(0) - 1;
        Ok(Shared {
            tx,
            slot,
            batch,
            batch_note,
            max_workers,
            n_workers,
            ovh,
            lim,
            n_lim,
            total,
            first_last_bid,
            paths,
            geo,
            m,
            raw,
            hi_block: AtomicI64::new(-1),
            fatal_flag: AtomicBool::new(false),
            fatal: Mutex::new(None),
            done: AtomicBool::new(false),
            done_by_acks: AtomicBool::new(false),
            wake: (Mutex::new(false), Condvar::new()),
            rs: Mutex::new((BinaryHeap::new(), HashSet::new())),
            ctl: Mutex::new(Ctl { last_mf_served: f64::NEG_INFINITY, ..Ctl::default() }),
            last_rx: AtomF::new(0.0),
            last_ping_rx: AtomF::new(0.0),
            timer_on: AtomicBool::new(false),
            timer_t0: AtomF::new(0.0),
            got_reply: AtomicBool::new(false),
            st: Stats::default(),
            pool: Mutex::new(Vec::new()),
            queue: JobQueue::new((2 * n_workers).min(max_workers)),
            pending: AtomicUsize::new(0),
            busy: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            h2p: OnceLock::new(),
            want: OnceLock::new(),
            warned_err: AtomicBool::new(false),
            alt_srcs: Mutex::new(HashSet::new()),
            cfg,
        })
    }

    fn fatal(&self) -> bool {
        self.fatal_flag.load(Relaxed)
    }
    fn done(&self) -> bool {
        self.done.load(Relaxed)
    }
    fn halted(&self) -> bool {
        stopping() || self.fatal()
    }

    /// Number of unique piece hashes among the pieces we serve.
    fn want(&self) -> usize {
        *self.want.get_or_init(|| (0..self.n_lim).map(|p| self.m.ph(p)).collect::<HashSet<_>>().len())
    }

    fn h2p(&self) -> &HashMap<Hash, Vec<u32>> {
        self.h2p.get_or_init(|| {
            let mut d: HashMap<Hash, Vec<u32>> = HashMap::new();
            for pid in 0..self.m.piece_count {
                let mut h = [0u8; 32];
                h.copy_from_slice(self.m.ph(pid));
                d.entry(h).or_default().push(pid as u32);
            }
            d
        })
    }

    fn wake_set(&self) {
        *lock(&self.wake.0) = true;
        self.wake.1.notify_all();
    }
    /// Wait up to `secs` for a wake-up, then clear it (Python `wake.wait(0.1); wake.clear()`).
    fn wake_wait(&self, secs: f64) {
        let mut g = lock(&self.wake.0);
        if !*g {
            g = self.wake.1.wait_timeout(g, Duration::from_secs_f64(secs)).unwrap_or_else(|e| e.into_inner()).0;
        }
        *g = false;
    }

    fn start_timer(&self) {
        if !self.timer_on.load(Relaxed) && !self.cfg.no_ack {
            let t = now();
            self.last_rx.set(t);
            self.timer_t0.set(t);
            self.timer_on.store(true, Relaxed);
            crate::dbg_line!("silence timer started ({} s)", fmt_g(self.cfg.timer));
        }
    }

    fn set_fatal(&self, msg: &str, code: i32, death: bool) {
        let first = {
            let mut f = lock(&self.fatal);
            if f.is_none() {
                *f = Some((msg.to_string(), code));
                true
            } else {
                false
            }
        };
        if first {
            self.fatal_flag.store(true, Relaxed);
            crate::dbg_line!("fatal: {msg} (exit {code}{})", if death { ", sending DEATH" } else { "" });
            if death {
                for _ in 0..2 {
                    self.tx.ctrl(OP_DEATH, &[]);
                }
            }
        }
        self.wake_set();
    }

    fn on_refused(&self) {
        if self.done() {
            return;
        }
        self.set_fatal("receiver refused (ICMP port unreachable): nothing is listening there", 1, true);
    }

    /// Queue a block for resending. Blocks the first pass has not dispatched yet are ignored (it will send them anyway).
    fn enqueue(&self, bid: u32) {
        if bid as i64 > self.hi_block.load(Relaxed) {
            crate::xtrace!("resend block {bid}: not sent yet, the first pass will");
            return;
        }
        {
            let mut g = lock(&self.rs);
            if g.1.insert(bid) {
                self.st.req_blocks.fetch_add(1, Relaxed);
                g.0.push(Reverse(bid));
                crate::xtrace!("resend block {bid}: queued");
            }
        }
        self.wake_set();
    }

    // -- control frames ---------------------------------------------------

    /// Returns false when the frame must NOT reset the silence timer (requests for a piece already given up on).
    fn on_ctrl(&self, op: u8, payload: &[u8]) -> bool {
        crate::xtrace!("handling {} payload={}B", op_name(op), payload.len());
        let cpp = self.geo.cpp;
        match op {
            OP_ACK if payload.len() == 32 => {
                let mut h = [0u8; 32];
                h.copy_from_slice(payload);
                lock(&self.ctl).acked.insert(h);
            }
            OP_NACK if payload.len() == 32 => {
                if payload == NACK_FATAL {
                    self.set_fatal("receiver reported ufixable issue", 1, false);
                } else if payload == NACK_MANIFEST || payload == NACK_NEED {
                    note(&format!("peer asked for the manifest ({:?})", if payload == NACK_MANIFEST { "manifest" } else { "need manifest" }));
                    lock(&self.ctl).mf_req = true;
                    self.wake_set();
                } else {
                    let mut h = [0u8; 32];
                    h.copy_from_slice(payload);
                    // only pieces already packed count: a receiver that is merely waiting on a slow sender must not burn the retry budget
                    let hi = self.hi_block.load(Relaxed);
                    let pids: Vec<u32> = self
                        .h2p()
                        .get(&h)
                        .map(|v| v.iter().copied().filter(|p| (*p as u64) < self.lim && (*p as u64 * cpp) as i64 <= hi).collect())
                        .unwrap_or_default();
                    {
                        let mut c = lock(&self.ctl);
                        if c.given_up.contains(&h) {
                            return false;
                        }
                        if !pids.is_empty() {
                            let r = c.retries.entry(h).or_insert(0);
                            *r += 1;
                            let r = *r;
                            self.st.nacks.fetch_add(1, Relaxed);
                            // +1: the receiver's last-mile pass is one request beyond its cap
                            if r > self.cfg.max_retries + 1 {
                                c.given_up.insert(h);
                                drop(c);
                                warn(&format!(
                                    "warn: giving up on piece {} (hash {}..) after {} resends; source probably changed since the manifest was built",
                                    pids[0],
                                    hex_prefix(&h),
                                    self.cfg.max_retries + 1
                                ));
                                self.wake_set();
                                return false;
                            }
                        }
                    }
                    for pid in pids {
                        for ci in 0..self.geo.chunks_in_piece(pid as u64) {
                            self.enqueue((pid as u64 * cpp + ci) as u32);
                        }
                    }
                }
            }
            OP_MNCK if payload.len() % 36 == 0 => {
                let mut alive = false;
                let nchunks = self.raw.len().div_ceil(self.cfg.seg) as u64;
                for e in payload.chunks_exact(36) {
                    let h = &e[..32];
                    let bid = u32::from_be_bytes([e[32], e[33], e[34], e[35]]);
                    if is_manifest_magic(h) {
                        if bid >= 1 && bid as u64 <= nchunks {
                            lock(&self.ctl).mf_chunks_req.insert(bid);
                            self.wake_set();
                        }
                        alive = true;
                        continue;
                    }
                    let pid = bid as u64 / cpp;
                    let mut hh = [0u8; 32];
                    hh.copy_from_slice(h);
                    if lock(&self.ctl).given_up.contains(&hh) {
                        continue;
                    }
                    alive = true;
                    if pid < self.lim && pid < self.m.piece_count && self.m.ph(pid) == h {
                        self.st.mnck_blocks.fetch_add(1, Relaxed);
                        self.enqueue(bid);
                    }
                }
                return alive || payload.is_empty();
            }
            OP_DONE => {
                self.done.store(true, Relaxed);
                self.wake_set();
            }
            OP_FORBIDDEN => self.set_fatal("receiver refused further data (FORBIDDEN)", 1, false),
            OP_PING if payload.len() == 4 => {
                self.last_ping_rx.set(now());
                self.tx.ctrl(OP_PONG, payload)
            }
            _ => {}
        }
        true
    }

    /// Is this control frame for us? Connected mode: the kernel already filtered by source. Reroute mode: NACK/MNCK must
    /// echo OUR address in `to` (without one: only from the peer's own address); every other frame from the peer's port.
    fn accept_frame(&self, op: u8, to: Option<&[u8]>, src: &SocketAddr) -> bool {
        let tx = &self.tx;
        if !tx.reroute {
            return true;
        }
        let dest_w = addr_to_wire(&tx.dest);
        let src_w = addr_to_wire(src);
        let same_ip = src_w[..src_w.len() - 2] == dest_w[..dest_w.len() - 2];
        let (ok, why) = if op == OP_NACK || op == OP_MNCK {
            match to {
                Some(t) => (t == &tx.local_wire[..], "`to` is not this socket's address"),
                None => (same_ip && src.port() == tx.dest.port(), "no `to` and not from the peer's address"),
            }
        } else {
            (src.port() == tx.dest.port(), "not from the peer's port")
        };
        if !ok {
            let n = self.st.foreign.fetch_add(1, Relaxed) + 1;
            if n <= 5 || util::xtrace_on() {
                crate::dbg_line!("drop {} from {}: {why} (expected to={})", op_name(op), fmt_addr(src), fmt_addr(&tx.local));
            }
            return false;
        }
        if !same_ip && lock(&self.alt_srcs).insert(src.ip()) {
            note(&format!("note: replies arrive from {}, not from --dest {} (peer is multi-homed / VPN); accepted", src.ip(), tx.dest.ip()));
        }
        true
    }

    fn listen(&self) {
        let tx = &self.tx;
        let mut buf = [0u8; 4096];
        while !(stopping() || self.done() || self.fatal()) {
            let r = if tx.reroute { tx.sock.recv_from(&mut buf) } else { tx.sock.recv(&mut buf).map(|n| (n, tx.dest)) };
            if tx.errq && tx.drain_errq() > 0 {
                self.on_refused();
            }
            let (n, src) = match r {
                Ok(x) => x,
                Err(e) => {
                    match e.kind() {
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted => {}
                        io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset => self.on_refused(),
                        _ => {
                            if self.halted() {
                                return;
                            }
                            util::sleep(0.05);
                        }
                    }
                    continue;
                }
            };
            let Some(c) = parse_ctrl(&buf[..n]) else {
                crate::xtrace!("rx {n}B from {} not a control frame", fmt_addr(&src));
                continue;
            };
            crate::xtrace!("rx {n}B from {} {} payload={}B", fmt_addr(&src), op_name(c.op), c.payload.len());
            if !self.accept_frame(c.op, c.to, &src) {
                continue;
            }
            self.got_reply.store(true, Relaxed);
            if self.on_ctrl(c.op, c.payload) {
                self.last_rx.set(now()); // a valid control frame = alive
            }
        }
    }

    // -- manifest serving (spec 2.8 / 4.4) ----------------------------------

    fn serve_manifest(&self) {
        let seg = self.cfg.seg;
        let t = now();
        let n = self.raw.len().div_ceil(seg) as u32;
        let (ids, full): (Vec<u32>, bool) = {
            let mut c = lock(&self.ctl);
            if c.mf_req && t - c.last_mf_served >= 0.5 {
                c.mf_req = false;
                ((1..=n).collect(), true)
            } else if !c.mf_chunks_req.is_empty() {
                (std::mem::take(&mut c.mf_chunks_req).into_iter().collect(), false)
            } else {
                return;
            }
        };
        if ids.is_empty() {
            return;
        }
        lock(&self.ctl).last_mf_served = t;
        crate::dbg_line!("serving manifest: {} chunk(s) of {n}{} ({} B)", ids.len(), if full { " + terminator" } else { "" }, self.raw.len());
        let mut buf = vec![0u8; self.slot];
        let res = (|| -> io::Result<()> {
            for &i in &ids {
                let a = (i as usize - 1) * seg;
                let b = (a + seg).min(self.raw.len());
                pack_slot(&mut buf, &MANIFEST_MAGIC, i, &self.raw[a..b]);
                self.tx.send1(&buf)?;
            }
            if full {
                pack_slot(&mut buf, &blake2b_256(&self.raw), 0, &n.to_be_bytes());
                self.tx.send1(&buf)?;
            }
            Ok(())
        })();
        match res {
            Err(e) if is_refused(&e) => self.on_refused(),
            Err(_) => {
                self.st.send_err.fetch_add(1, Relaxed);
            }
            Ok(()) => {}
        }
        self.st.manifest_chunks.fetch_add(ids.len() as u64, Relaxed);
    }

    // -- send workers -----------------------------------------------------

    fn take_buf(&self) -> Vec<u8> {
        lock(&self.pool).pop().unwrap_or_else(|| vec![0u8; self.batch * self.slot])
    }

    fn worker(&self) {
        while let Some(job) = self.queue.pop() {
            let b = self.busy.fetch_add(1, Relaxed) + 1;
            self.peak.fetch_max(b, Relaxed);
            match self.tx.send_batch(&job.buf, job.n) {
                Ok(()) => {
                    self.st.blocks_sent.fetch_add(job.n as u64, Relaxed);
                    self.st.gso_batches.fetch_add(1, Relaxed);
                    crate::xtrace!("batch of {} blocks sent ({} total)", job.n, self.st.blocks_sent.load(Relaxed));
                }
                Err(e) if is_refused(&e) => self.on_refused(),
                Err(e) => {
                    self.st.send_err.fetch_add(1, Relaxed);
                    if !self.warned_err.swap(true, Relaxed) {
                        warn(&format!("warn: send error {e} (timer decides)"));
                    }
                }
            }
            self.busy.fetch_sub(1, Relaxed);
            lock(&self.pool).push(job.buf);
            self.pending.fetch_sub(1, Relaxed);
        }
    }

    /// Hand a full buffer to the workers; blocks (stop/fatal aware) while the queue is full; applies `--rate` pacing.
    fn dispatch(&self, buf: Vec<u8>, n: usize, pacer: &mut Pacer) {
        if self.halted() {
            lock(&self.pool).push(buf);
            return;
        }
        let rate = match pacer.adapt.as_mut() {
            Some(ad) => {
                let frozen = self.hi_block.load(Relaxed) >= self.total as i64 / 100 * 97; // only resends are left
                let r = ad.rate(now(), self.st.blocks_sent.load(Relaxed), self.st.req_blocks.load(Relaxed), frozen);
                self.st.rate_now.store(r, Relaxed);
                self.st.lo_now.store(ad.lo as u64, Relaxed);
                self.st.hi_now.store(if ad.hi.is_finite() { ad.hi as u64 } else { 0 }, Relaxed);
                self.st.gave_up.store(ad.gave_up, Relaxed);
                r
            }
            None => self.cfg.rate,
        };
        if rate > 0 {
            let t = now();
            let lag = pacer.lag(t, n, self.slot, rate);
            if lag > 0.0 {
                let end = t + lag;
                while now() < end {
                    if self.halted() {
                        lock(&self.pool).push(buf);
                        return;
                    }
                    util::sleep((end - now()).clamp(0.0, 0.05));
                }
            }
        }
        self.pending.fetch_add(1, Relaxed);
        if let Err(j) = self.queue.push(Job { buf, n }, &|| self.halted()) {
            self.pending.fetch_sub(1, Relaxed);
            lock(&self.pool).push(j.buf);
        }
    }

    /// Wait (bounded) until every dispatched batch has left, so DEATH is the last frame.
    fn drain_inflight(&self) {
        let end = now() + JOIN_WAIT;
        while self.pending.load(Relaxed) > 0 && now() < end {
            util::sleep(0.002);
        }
    }

    // -- main-thread pieces -----------------------------------------------

    fn emit_block(&self, m: &mut Main, bid: u64, off: u64, len: u64) -> Result<bool, String> {
        let slot = self.slot;
        let Main { rd, pk, .. } = m;
        let s = &mut pk.buf[pk.n * slot..(pk.n + 1) * slot];
        let len = len as usize;
        rd.read_into(off, &mut s[HDR_SIZE..HDR_SIZE + len])?;
        finish_slot(s, self.m.ph(bid / self.geo.cpp), bid as u32, len);
        pk.n += 1;
        if bid == self.first_last_bid {
            pk.has_first_end = true;
        }
        if pk.n == self.batch {
            pk.flush(self);
            return Ok(true);
        }
        Ok(false)
    }

    fn drain_resends(&self, m: &mut Main, limit: usize) -> Result<(), String> {
        for _ in 0..limit {
            let bid = {
                let mut g = lock(&self.rs);
                match g.0.pop() {
                    Some(Reverse(b)) => {
                        g.1.remove(&b);
                        b
                    }
                    None => return Ok(()),
                }
            };
            let Some((off, len)) = self.geo.block_info(bid as u64) else { continue };
            self.emit_block(m, bid as u64, off, len)?;
            self.st.resent.fetch_add(1, Relaxed);
        }
        Ok(())
    }

    /// After the first batch: serve the manifest and hold the rest of the first pass back until the receiver has shown that it
    /// took the manifest in (it ACKs or asks about a real piece), at most 2.5 s. Without this a fast sender finishes its whole
    /// first pass before a receiver that fetches the manifest can accept a single block, and everything is recovered by
    /// per-piece NACKs. The first batch, which the receiver had to drop, is sent again once the manifest went out.
    fn start_wait(&self, m: &mut Main) -> Result<(), String> {
        let t0 = now();
        let mut resent = false;
        loop {
            self.service(m, false)?;
            if self.halted() || self.done() {
                return Ok(());
            }
            let t = now();
            let (served, evidence) = {
                let c = lock(&self.ctl);
                (c.last_mf_served, !c.acked.is_empty() || !c.retries.is_empty())
            };
            if evidence {
                return Ok(());
            }
            if !resent && served >= t0 && t - served >= 0.15 {
                resent = true;
                for bid in 0..=self.hi_block.load(Relaxed).max(0) as u32 {
                    self.enqueue(bid);
                }
            }
            if t - t0 > 2.5 {
                crate::dbg_line!("start wait: no sign the receiver is ready within 2.5 s, going on");
                return Ok(());
            }
            // a receiver that already has the manifest never asks for it; it just ACKs piece 0
            self.wake_wait(0.02);
        }
    }

    fn service(&self, m: &mut Main, fin: bool) -> Result<(), String> {
        let t = now();
        if !self.cfg.no_ack {
            self.serve_manifest();
            self.drain_resends(m, 512)?;
        }
        if fin {
            m.pk.flush(self);
        }
        if self.timer_on.load(Relaxed) && !self.got_reply.load(Relaxed) && !m.hinted && t - self.timer_t0.get() > 5.0 && !self.cfg.no_ack {
            m.hinted = true;
            let foreign = self.st.foreign.load(Relaxed);
            warn(&format!(
                "warn: no reply from the receiver 5 s after the first piece went out. {}",
                if self.tx.reroute && foreign > 0 {
                    format!("{foreign} frame(s) were dropped as not addressed to this socket (see --debug).")
                } else if self.tx.reroute {
                    "Nothing is reaching this socket at all (firewall? wrong --dest?).".to_string()
                } else {
                    format!(
                        "If the receiver is running, its replies may come from another address than --dest (VPN/Tailscale/multi-homed): try --allow-reroute, and compare `tcpdump -ni any udp port {}`.",
                        self.tx.port
                    )
                }
            ));
        }
        if self.timer_on.load(Relaxed) && !self.fatal() && !self.done() && t - self.last_rx.get() > self.cfg.timer {
            self.set_fatal(&format!("no ACK/NACK/DONE for {} s; giving up", fmt_g(self.cfg.timer)), 1, true);
        }
        if t - m.last_prog >= 1.0 {
            m.last_prog = t;
            let acked = lock(&self.ctl).acked.len();
            emit(
                "progress",
                json!({
                    "blocks_sent": self.st.blocks_sent.load(Relaxed), "total_blocks": self.total, "acked": acked,
                    "want": self.want(),
                    "resent": self.st.resent.load(Relaxed), "workers": self.busy.load(Relaxed),
                }),
            );
        }
        Ok(())
    }
}

fn hex_prefix(h: &[u8]) -> String {
    h.iter().take(4).map(|b| format!("{b:02x}")).collect()
}

/// Header + CRC for a slot whose payload is already in place at `[44..44+len]`; the tail is zeroed (parity: full slots).
fn finish_slot(s: &mut [u8], ph: &[u8], bid: u32, len: usize) {
    s[..32].copy_from_slice(ph);
    s[32..36].copy_from_slice(&bid.to_be_bytes());
    s[36..40].copy_from_slice(&(len as u32).to_be_bytes());
    let crc = data_crc(&s[..40], &s[HDR_SIZE..HDR_SIZE + len]);
    s[40..44].copy_from_slice(&crc.to_be_bytes());
    s[HDR_SIZE + len..].fill(0);
}

struct Packer {
    buf: Vec<u8>,
    n: usize,
    has_first_end: bool,
    hi_pending: i64,
    pacer: Pacer,
}

impl Packer {
    fn flush(&mut self, sh: &Shared) {
        if self.n == 0 {
            return;
        }
        let (n, fe) = (self.n, self.has_first_end);
        let buf = std::mem::replace(&mut self.buf, sh.take_buf());
        self.n = 0;
        self.has_first_end = false;
        sh.dispatch(buf, n, &mut self.pacer);
        sh.hi_block.store(self.hi_pending, Relaxed); // everything packed so far is now on its way
        if fe {
            sh.start_timer();
        }
    }
}

/// State only the main thread touches.
struct Main {
    rd: Reader,
    pk: Packer,
    hinted: bool,
    last_prog: f64,
}

// ── setup / run ────────────────────────────────────────────────────────

fn parse_dest(s: &str) -> Result<(String, u16, bool), String> {
    let (host, port, v6) = if let Some(rest) = s.strip_prefix('[') {
        match rest.split_once("]:") {
            Some((h, p)) if !p.is_empty() => (h.to_string(), p.to_string(), true),
            _ => return Err(format!("bad IPv6 (need [host]:port): {s:?}")),
        }
    } else {
        match s.rsplit_once(':') {
            Some((h, p)) if !h.is_empty() && !p.is_empty() => (h.to_string(), p.to_string(), false),
            _ => return Err(format!("bad dest (need host:port): {s:?}")),
        }
    };
    let port: u16 = port.parse().map_err(|_| format!("bad port in {s:?}"))?;
    Ok((host, port, v6))
}

fn resolve_dest(s: &str) -> Result<SocketAddr, String> {
    let (host, port, v6) = parse_dest(s)?;
    (host.as_str(), port)
        .to_socket_addrs()
        .map_err(|e| format!("cannot resolve {host}: {e}"))?
        .find(|a| a.is_ipv6() == v6)
        .ok_or_else(|| format!("no {} address for {host}", if v6 { "IPv6" } else { "IPv4" }))
}

fn setup(a: &Args) -> Result<Shared, (String, i32)> {
    let us = |e: String| (e, EXIT_USAGE);
    let mpath = a.get("--manifest").ok_or_else(|| us("--manifest FILE is required".into()))?.to_string();
    let root = a.get("--root").ok_or_else(|| us("--root is required for sender mode".into()))?.to_string();
    let dest_str = a.get("--dest").unwrap_or("127.0.0.1:9000").to_string();
    let seg = a.int("--segment-size", 1200).map_err(us)?;
    if !(1..=65000).contains(&seg) {
        return Err(us("--segment-size out of range".into()));
    }
    let max_retries = a.int("--max-retries", 16).map_err(us)?;
    if max_retries < 1 {
        return Err(us("--max-retries must be >= 1".into()));
    }
    let max_pieces = a.int("--max-pieces", 0).map_err(us)?.max(0) as u64;
    let cfg = Cfg {
        manifest_path: mpath.clone(),
        root: root.clone(),
        dest: resolve_dest(&dest_str).map_err(|e| (e, EXIT_FAIL))?,
        dest_str,
        seg: seg as usize,
        batch_req: a.int("--batch-size", 64).map_err(us)?.max(0) as usize,
        gso_limit: a.size("--gso-limit", 32 << 20).map_err(us)?,
        rate: a.size("--rate", 0).map_err(us)?,
        start_rate: a.size("--start-rate", 0).map_err(us)?,
        adapt: match a.get("--adapt").unwrap_or("on") {
            "on" => true,
            "off" => false,
            v => return Err((format!("--adapt: expected on or off, got {v:?}"), EXIT_USAGE)),
        },
        loss_tol: {
            let t: f64 = a.get("--loss-tolerance").map_or(Ok(3.0), |v| v.trim().trim_end_matches('%').parse().map_err(|_| format!("--loss-tolerance: not a number: {v:?}"))).map_err(us)?;
            if !(0.0..100.0).contains(&t) {
                return Err(("--loss-tolerance: expected 0 to 100 (percent)".into(), EXIT_USAGE));
            }
            t / 100.0
        },
        timer: a.secs("--timer", 30.0).map_err(us)?,
        done_grace: a.secs("--done-grace", 5.0).map_err(us)?,
        max_retries: max_retries as u32,
        max_pieces,
        reroute: a.flag("--allow-reroute"),
        no_ack: a.flag("--no-ack"),
        start_wait: !a.flag("--no-start-wait"),
    };
    let raw = std::fs::read(&mpath).map_err(|e| (format!("cannot read manifest {mpath}: {e}"), EXIT_FAIL))?;
    let m = Manifest::parse(&raw).map_err(|e| (e, EXIT_FAIL))?;
    m.engine_supported().map_err(us)?;
    let paths = resolve_send_paths(&m.files, Path::new(&root)).map_err(|e| (e, EXIT_FAIL))?;
    for (p, f) in paths.iter().zip(&m.files) {
        let have = std::fs::metadata(p).map_err(|e| (format!("{}: {e}", p.display()), EXIT_FAIL))?.len();
        if have != f.size {
            return Err((format!("source file changed since manifest: {} is {have} bytes, manifest says {}", p.display(), f.size), EXIT_FAIL));
        }
    }
    Shared::build(cfg, m, raw, paths)
}

pub fn run(a: &Args) -> i32 {
    match setup(a) {
        Ok(sh) => run_sender(Arc::new(sh)),
        Err((msg, code)) => {
            events::error(&msg);
            code
        }
    }
}

fn run_sender(sh: Arc<Shared>) -> i32 {
    let cfg = &sh.cfg;
    note("opening socket");
    if let Some(n) = &sh.batch_note {
        note(&format!("note: {n}"));
    }
    crate::dbg_line!(
        "send: dest {} slot {}B batch {} workers<={} (pool {}) rate={} {} blocks in {} piece(s)",
        fmt_addr(&sh.tx.dest), sh.slot, sh.batch, sh.max_workers, sh.n_workers,
        if cfg.rate > 0 { cfg.rate.to_string() } else if cfg.adapt { "adaptive".into() } else { "unpaced".into() }, sh.total, sh.m.piece_count
    );
    let gso = sh.tx.gso_ok.load(Relaxed) && sh.batch > 1;
    note(&format!("send path   : {}", if gso { "GSO sendmsg+UDP_SEGMENT" } else { "send() loop" }));
    if let Some(w) = sh.tx.gso_why.as_ref().filter(|_| cfg!(any(target_os = "linux", target_os = "android"))) {
        note(&format!("note: GSO not used: {w}"));
    }
    emit(
        "start",
        json!({
            "mode": "sender", "engine": "rust", "manifest": cfg.manifest_path, "root": cfg.root,
            "piece_size": sh.m.piece_size, "piece_count": sh.m.piece_count, "chunks_per_piece": sh.geo.cpp,
            "total_blocks": sh.total, "size": sh.m.size, "segment_size": cfg.seg, "batch_size": sh.batch,
            "slot_size": sh.slot, "dest": cfg.dest_str, "gso": gso, "max_workers": sh.max_workers,
            "ack_mode": !cfg.no_ack,
            "socket": if cfg.reroute { "unconnected (--allow-reroute)" } else { "connected" },
            "local": fmt_addr(&sh.tx.local),
        }),
    );

    let rd = Reader::new(&sh.m, sh.paths.clone());
    let pk = Packer { buf: sh.take_buf(), n: 0, has_first_end: false, hi_pending: -1, pacer: Pacer { next_t: 0.0, adapt: cfg.adapt.then(|| Adapt::new(cfg.rate, cfg.loss_tol, cfg.start_rate, (sh.slot + 28) as f64)) } };
    let mut mn = Main { rd, pk, hinted: false, last_prog: -1.0 };

    let workers: Vec<_> = (0..sh.n_workers)
        .map(|i| {
            let s = sh.clone();
            thread::Builder::new().name(format!("send{i}")).spawn(move || s.worker()).expect("spawn send worker")
        })
        .collect();
    if !cfg.no_ack {
        let s = sh.clone();
        thread::Builder::new().name("listen".into()).spawn(move || s.listen()).expect("spawn listener");
    }

    let t0 = now();
    let res = main_pass(&sh, &mut mn);
    if let Err(e) = res {
        sh.set_fatal(&format!("read error: {e}"), 1, false);
    }
    // drain in-flight batches first, so DEATH is the last frame sent
    sh.drain_inflight();
    // any end without DONE (signal, read error, pieces given up, ...) tells the receiver; UDP, so twice
    if !sh.done() && !sh.done_by_acks.load(Relaxed) && !cfg.no_ack {
        for _ in 0..2 {
            sh.tx.ctrl(OP_DEATH, &[]);
        }
    }
    let stopped = stopping();
    sh.queue.close();
    drop(workers); // detached: they exit when the queue is empty

    let el = now() - t0;
    let wire = sh.st.blocks_sent.load(Relaxed) * (sh.slot as u64 + sh.ovh);
    if let Some(n) = lock(&sh.tx.gso_note).clone() {
        note(&format!("note: {n}"));
    }
    emit(
        "summary",
        json!({
            "blocks_sent": sh.st.blocks_sent.load(Relaxed), "gso_batches": sh.st.gso_batches.load(Relaxed),
            "resent": sh.st.resent.load(Relaxed), "nacks": sh.st.nacks.load(Relaxed),
            "mnck_blocks": sh.st.mnck_blocks.load(Relaxed), "send_err": sh.st.send_err.load(Relaxed),
            "foreign": sh.st.foreign.load(Relaxed), "rate_final_MBps": (sh.st.rate_now.load(Relaxed) as f64 / 1e5).round() / 10.0,
            "link_MBps": (sh.st.lo_now.load(Relaxed) as f64 / 1e5).round() / 10.0, "loss_point_MBps": (sh.st.hi_now.load(Relaxed) as f64 / 1e5).round() / 10.0,
            "adapt_gave_up": sh.st.gave_up.load(Relaxed), "peak_workers": sh.peak.load(Relaxed), "wire_bytes": wire,
            "elapsed_s": (el * 1000.0).round() / 1000.0,
            "wire_MBps": if el > 0.0 { (wire as f64 / el / 1e5).round() / 10.0 } else { 0.0 },
            "done": sh.done(), "done_by_acks": sh.done_by_acks.load(Relaxed),
        }),
    );
    exit_code(&sh, stopped)
}

fn exit_code(sh: &Shared, stopped: bool) -> i32 {
    if let Some((msg, code)) = lock(&sh.fatal).clone() {
        events::error(&msg);
        return code;
    }
    let done = sh.done();
    if stopped && !done {
        return crate::stop_code();
    }
    let given = lock(&sh.ctl).given_up.len();
    if given > 0 && !done {
        events::error(&format!("{given} piece(s) given up; transfer incomplete"));
        return EXIT_FAIL;
    }
    if sh.cfg.no_ack || done || sh.done_by_acks.load(Relaxed) {
        EXIT_OK
    } else {
        EXIT_FAIL
    }
}

/// First pass over every block, then (ack mode) the end-game loop. Errors are read errors only.
fn main_pass(sh: &Arc<Shared>, mn: &mut Main) -> Result<(), String> {
    let geo = sh.geo;
    let mut waited = false;
    'pass: for pid in 0..sh.n_lim {
        let plen = geo.piece_len(pid);
        for ci in 0..geo.chunks_in_piece(pid) {
            if sh.halted() {
                break 'pass;
            }
            let bid = pid * geo.cpp + ci;
            let off = pid * geo.piece_size + ci * geo.seg;
            let len = geo.seg.min(pid * geo.piece_size + plen - off);
            mn.pk.hi_pending = bid as i64;
            if sh.emit_block(mn, bid, off, len)? {
                sh.service(mn, false)?;
                if !waited && sh.cfg.start_wait && !sh.cfg.no_ack {
                    waited = true;
                    sh.start_wait(mn)?;
                }
            }
        }
    }
    mn.pk.flush(sh);
    if sh.cfg.no_ack {
        return Ok(());
    }
    let mut all_acked_t: Option<f64> = None;
    while !(sh.halted() || sh.done()) {
        sh.service(mn, true)?;
        let want = sh.want();
        let (acked, union, has_given) = {
            let c = lock(&sh.ctl);
            let extra = c.given_up.iter().filter(|h| !c.acked.contains(*h)).count();
            (c.acked.len(), c.acked.len() + extra, !c.given_up.is_empty())
        };
        let rs_empty = lock(&sh.rs).1.is_empty();
        if has_given && rs_empty && union >= want {
            break; // end of job, exit 1
        }
        if acked >= want {
            // every piece ACKed = verified. DONE is unacknowledged: if it was lost, do not wait out the silence timer
            let t = now();
            match all_acked_t {
                None => all_acked_t = Some(t),
                Some(t0) => {
                    // the receiver PINGs while it re-verifies the files before DONE: keep waiting while it does
                    let lp = sh.last_ping_rx.get();
                    let busy = lp > t0 - 1.0; // the first PING can land just before the loop notices the last ACK
                    let (wait, r) = if busy { (sh.cfg.done_grace.max(PING_PATIENCE), lp) } else { (sh.cfg.done_grace, t0) };
                    if t - r > wait {
                        sh.done_by_acks.store(true, Relaxed);
                        note("note: all pieces ACKed but DONE never arrived; treating transfer as complete");
                        break;
                    }
                }
            }
        }
        sh.wake_wait(0.1);
    }
    Ok(())
}

// ── tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn golden() -> (Manifest, Vec<u8>) {
        let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden.json");
        let v: serde_json::Value = serde_json::from_slice(&std::fs::read(p).expect("run tests/gen_golden.py")).unwrap();
        let hexs = v["manifest_hex"].as_str().unwrap();
        let raw: Vec<u8> = (0..hexs.len() / 2).map(|i| u8::from_str_radix(&hexs[2 * i..2 * i + 2], 16).unwrap()).collect();
        (Manifest::parse(&raw).unwrap(), raw)
    }

    fn shared(max_retries: u32, max_pieces: u64) -> (Shared, UdpSocket) {
        let (m, raw) = golden();
        let sink = UdpSocket::bind("127.0.0.1:0").unwrap();
        let dest = sink.local_addr().unwrap();
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden_tree");
        let paths = resolve_send_paths(&m.files, &root).unwrap();
        let cfg = Cfg {
            manifest_path: "m".into(), root: "r".into(), dest_str: dest.to_string(), dest, seg: 1200, batch_req: 64, gso_limit: 32 << 20,
            rate: 0, adapt: false, loss_tol: 0.03, start_rate: 0, timer: 30.0, done_grace: 5.0, max_retries, max_pieces, reroute: false, no_ack: false, start_wait: false,
        };
        (Shared::build(cfg, m, raw, paths).map_err(|e| e.0).unwrap(), sink)
    }

    #[test]
    fn finish_slot_matches_pack_slot() {
        for len in [0usize, 1, 700, 1200] {
            let data: Vec<u8> = (0..len).map(|i| (i * 13) as u8).collect();
            let ph = [7u8; 32];
            let mut a = vec![0xAAu8; 1244];
            let mut b = vec![0u8; 1244];
            a[HDR_SIZE..HDR_SIZE + len].copy_from_slice(&data);
            finish_slot(&mut a, &ph, 99, len);
            pack_slot(&mut b, &ph, 99, &data);
            assert_eq!(a, b, "len {len}");
        }
    }

    /// Drive the controller against a link of capacity `cap` bytes/s: the excess over capacity is lost and requested
    /// a second later (or `flat` of everything is lost, whatever the rate). -> (waste, controller)
    fn sim(mut a: Adapt, cap: f64, secs: usize, flat: f64) -> (f64, Adapt) {
        let wire = 1272.0;
        let (mut sent, mut req, mut prev, mut lost_all) = (0f64, 0f64, 0f64, 0f64);
        let mut r = a.rate(0.0, 0, 0, false) as f64;
        for t in 1..=secs {
            let blocks = r / wire; // the sender sends what it is told to; the link drops the excess
            let lost = if flat > 0.0 { blocks * flat } else { blocks * (1.0 - (cap / r).min(1.0)) };
            sent += blocks;
            req += prev;
            prev = lost;
            lost_all += lost;
            r = a.rate(t as f64, sent as u64, req as u64, false) as f64;
        }
        (lost_all / sent, a)
    }

    #[test]
    fn adapt_finds_the_capacity_without_much_waste() {
        let c = 20.0 * 1048576.0;
        let (waste, a) = sim(Adapt::new(0, 0.03, 0, 1272.0), c, 90, 0.0);
        assert!(a.lo > 0.85 * c && a.lo < 1.05 * c, "clean-up-to estimate {:.1} MiB/s", a.lo / 1048576.0);
        assert!(a.rate > 0.8 * c && a.rate < 1.10 * c, "settled rate {:.1} MiB/s lo {:.1} hi {:.1} waste {waste:.3}", a.rate / 1048576.0, a.lo / 1048576.0, a.hi / 1048576.0);
        assert!(a.hi.is_finite() && a.hi < 1.3 * c, "loss point {:.1} MiB/s", a.hi / 1048576.0);
        assert!(waste < 0.10, "waste {waste:.3}");
    }

    #[test]
    fn adapt_start_hint_skips_the_ramp() {
        let c = 20.0 * 1048576.0;
        let (w_hint, _) = sim(Adapt::new(0, 0.03, (0.8 * c) as u64, 1272.0), c, 30, 0.0);
        let (w_cold, _) = sim(Adapt::new(0, 0.03, 0, 1272.0), c, 30, 0.0);
        assert!(w_hint <= w_cold + 0.02, "hint {w_hint:.3} cold {w_cold:.3}");
        assert_eq!(Adapt::new(0, 0.03, 24 << 20, 1272.0).rate as u64, 24 << 20);
    }

    #[test]
    fn adapt_ignores_a_stalled_window() {
        let mut a = Adapt::new(0, 0.03, 0, 1272.0);
        let r0 = a.rate(0.0, 0, 0, false);
        // 3500 blocks a second (about the 4 MiB/s target) with two stalled seconds (start-up wait) in between
        let mut sent = 0;
        for (t, add) in [(1, 3500), (2, 0), (3, 0), (4, 3500), (5, 3500), (6, 3500)] {
            sent += add;
            a.rate(t as f64, sent, 0, false);
            assert!(a.rate >= r0 as f64 * 0.99, "cut to {} at t={t}", a.rate);
        }
    }

    #[test]
    fn adapt_respects_the_cap() {
        let (_, a) = sim(Adapt::new(10 << 20, 0.03, 0, 1272.0), 40.0 * 1048576.0, 60, 0.0);
        assert!(a.rate <= (10 << 20) as f64 + 1.0 && a.rate > 9.0 * 1048576.0, "{}", a.rate);
    }

    #[test]
    fn adapt_gives_up_when_loss_ignores_the_rate() {
        let (_, a) = sim(Adapt::new(0, 0.03, 0, 1272.0), 1e12, 120, 0.5);
        assert!(a.gave_up, "should stop adapting");
        assert!(a.rate >= 3.9 * 1048576.0, "no collapse to the floor: {}", a.rate);
    }

    #[test]
    fn pacer_spaces_batches() {
        let mut p = Pacer::default();
        // 52 slots of 1244+28 B at 1 MB/s = 66.144 ms per batch
        let per = (52 * 1272) as f64 / 1e6;
        let l1 = p.lag(100.0, 52, 1244, 1_000_000);
        assert!((l1 - per).abs() < 1e-9);
        let l2 = p.lag(100.0, 52, 1244, 1_000_000); // no time passed: the second waits two periods
        assert!((l2 - 2.0 * per).abs() < 1e-9);
        let l3 = p.lag(200.0, 52, 1244, 1_000_000); // long idle: no credit is banked
        assert!((l3 - per).abs() < 1e-9);
    }

    #[test]
    fn reader_crosses_file_boundaries() {
        let (m, _) = golden();
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden_tree");
        let paths = resolve_send_paths(&m.files, &root).unwrap();
        let mut whole = Vec::new();
        for p in &paths {
            whole.extend(std::fs::read(p).unwrap());
        }
        let mut rd = Reader::new(&m, paths);
        rd.cap = 1; // force eviction
        for (off, len) in [(0usize, 100usize), (9990, 40), (10000, 5000), (whole.len() - 7, 7), (0, whole.len())] {
            let mut b = vec![0u8; len];
            rd.read_into(off as u64, &mut b).unwrap();
            assert_eq!(b, whole[off..off + len]);
            assert!(rd.open.len() <= 1);
        }
        assert!(rd.read_into(whole.len() as u64, &mut [0u8; 1]).is_err());
    }

    #[test]
    fn job_queue_bounds_and_closes() {
        let q = JobQueue::new(2);
        assert!(q.push(Job { buf: vec![], n: 1 }, &|| false).is_ok());
        assert!(q.push(Job { buf: vec![], n: 2 }, &|| false).is_ok());
        assert!(q.push(Job { buf: vec![], n: 3 }, &|| true).is_err()); // full + abort
        assert_eq!(q.pop().unwrap().n, 1);
        q.close();
        assert_eq!(q.pop().unwrap().n, 2);
        assert!(q.pop().is_none());
    }

    #[test]
    fn nack_requeues_chunks_and_gives_up() {
        let (sh, _sink) = shared(2, 0);
        sh.hi_block.store(10_000, Relaxed);
        let h = sh.m.ph(1).to_vec();
        assert!(sh.on_ctrl(OP_NACK, &h));
        {
            let g = lock(&sh.rs);
            // piece 1 = blocks 4..8 (cpp 4); a.bin repeats every 256 B, so pieces 0 and 1 share a hash and both are re-queued
            let mut ids: Vec<u32> = g.1.iter().copied().collect();
            ids.sort();
            assert_eq!(ids, vec![0, 1, 2, 3, 4, 5, 6, 7]);
        }
        assert_eq!(sh.st.nacks.load(Relaxed), 1);
        assert!(sh.on_ctrl(OP_NACK, &h)); // 2
        assert!(sh.on_ctrl(OP_NACK, &h)); // 3 = max_retries + 1: still served
        assert!(!sh.on_ctrl(OP_NACK, &h)); // 4 > 3: given up, not alive
        assert!(!sh.on_ctrl(OP_NACK, &h)); // already given up
        assert_eq!(lock(&sh.ctl).given_up.len(), 1);
    }

    #[test]
    fn nack_for_unsent_piece_is_ignored() {
        let (sh, _s) = shared(16, 0);
        sh.hi_block.store(3, Relaxed); // only piece 0 dispatched
        let h = sh.m.ph(2).to_vec();
        assert!(sh.on_ctrl(OP_NACK, &h));
        assert!(lock(&sh.rs).1.is_empty());
        assert_eq!(sh.st.nacks.load(Relaxed), 0);
    }

    #[test]
    fn mnck_manifest_and_blocks() {
        let (sh, _s) = shared(16, 0);
        sh.hi_block.store(10_000, Relaxed);
        let mut p = Vec::new();
        p.extend_from_slice(&MANIFEST_MAGIC);
        p.extend_from_slice(&1u32.to_be_bytes());
        p.extend_from_slice(&MANIFEST_MAGIC_UP);
        p.extend_from_slice(&9999u32.to_be_bytes()); // out of range: ignored but alive
        p.extend_from_slice(sh.m.ph(1));
        p.extend_from_slice(&5u32.to_be_bytes());
        p.extend_from_slice(sh.m.ph(1));
        p.extend_from_slice(&6u32.to_be_bytes()); // a hash that does not match block 99
        p.extend_from_slice(sh.m.ph(1));
        p.extend_from_slice(&99u32.to_be_bytes());
        assert!(sh.on_ctrl(OP_MNCK, &p));
        assert_eq!(lock(&sh.ctl).mf_chunks_req.iter().copied().collect::<Vec<_>>(), vec![1]);
        let mut ids: Vec<u32> = lock(&sh.rs).1.iter().copied().collect();
        ids.sort();
        assert_eq!(ids, vec![5, 6]);
        assert_eq!(sh.st.mnck_blocks.load(Relaxed), 2);
        assert!(sh.on_ctrl(OP_MNCK, &[])); // empty MNCK = keepalive
    }

    #[test]
    fn done_forbidden_ping_fatal() {
        let (sh, sink) = shared(16, 0);
        sink.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
        assert!(sh.on_ctrl(OP_PING, &[0, 0, 0, 9]));
        let mut b = [0u8; 64];
        let (n, _) = sink.recv_from(&mut b).unwrap();
        let c = parse_ctrl(&b[..n]).unwrap();
        assert_eq!((c.op, c.payload), (OP_PONG, &[0u8, 0, 0, 9][..]));
        sh.on_ctrl(OP_NACK, &NACK_FATAL);
        assert!(sh.fatal());
        sh.on_ctrl(OP_DONE, &[]);
        assert!(sh.done());
    }

    #[test]
    fn manifest_serving_frames() {
        let (sh, sink) = shared(16, 0);
        sink.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
        sh.on_ctrl(OP_NACK, &NACK_MANIFEST);
        sh.serve_manifest();
        let nchunks = sh.raw.len().div_ceil(1200);
        let mut got = Vec::new();
        let mut b = vec![0u8; 2000];
        for i in 0..=nchunks {
            let (n, _) = sink.recv_from(&mut b).unwrap();
            let h = parse_data(&b[..n], 1200).ok().unwrap();
            if i < nchunks {
                assert_eq!((&h.hash[..], h.block_id), (&MANIFEST_MAGIC[..], i as u32 + 1));
                got.extend_from_slice(&b[44..44 + h.data_len]);
            } else {
                assert_eq!((h.hash, h.block_id, h.data_len), (blake2b_256(&sh.raw), 0, 4));
                assert_eq!(u32::from_be_bytes([b[44], b[45], b[46], b[47]]) as usize, nchunks);
            }
        }
        assert_eq!(got, sh.raw);
    }
}
