//! Threads other than the supervisor: recv, verify workers, final full-hash pass.
use super::state::{Fin, SrcInfo};
use super::{err, event, inc, log, Shared};
use crate::util;
use crate::wire::*;
use serde_json::json;
use std::fs::File;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::MutexGuard;
use super::state::Core;

// ── recv ───────────────────────────────────────────────────────────────

pub fn recv_loop(sh: &Shared) {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        if mmsg::run(sh) {
            return;
        }
    }
    let mut buf = vec![0u8; 65535];
    while !sh.halt.load(Relaxed) {
        match sh.sock.recv_from(&mut buf) {
            Ok((n, addr)) => handle_datagram(sh, &buf[..n], addr, util::now(), &mut None),
            Err(e) => idle_on_error(&e),
        }
    }
}

fn idle_on_error(e: &std::io::Error) {
    use std::io::ErrorKind::*;
    // timeout (0.2 s tick) / Windows WSAECONNRESET after an ICMP error: just go on
    if !matches!(e.kind(), WouldBlock | TimedOut | ConnectionReset | Interrupted) {
        util::sleep(0.001);
    }
}

/// Spec 5.3, in order. Control frames first (a data frame whose hash starts with "CTRL" fails the CRC and falls through).
/// `g` is the Core lock, taken lazily and kept by the caller across a whole batch (recvmmsg) so a burst costs one lock.
pub fn handle_datagram<'a>(sh: &'a Shared, d: &[u8], addr: SocketAddr, now: f64, g: &mut Option<MutexGuard<'a, Core>>) {
    let n = d.len();
    if n >= CTRL_FIXED && &d[..4] == CTRL_MAGIC {
        if let Some(c) = parse_ctrl(d) {
            g.get_or_insert_with(|| sh.lock()).on_ctrl(c.op, c.payload, addr, now);
            return;
        }
    }
    let st = &sh.st;
    inc(&st.datagrams);
    if sh.addr_filter.load(Relaxed) && g.get_or_insert_with(|| sh.lock()).filter_addr(addr, now) {
        return;
    }
    match parse_data(d, sh.cfg.seg as usize) {
        Err(DataErr::BadFrame) => inc(&st.bad_frame),
        Err(DataErr::BadLen) => {
            inc(&st.bad_len);
            crate::xtrace!("data drop: data_len vs segment {} / datagram {n}B (--segment-size mismatch?)", sh.cfg.seg);
            g.get_or_insert_with(|| sh.lock()).note_bad(addr);
        }
        Err(DataErr::Crc) => inc(&st.crc_fail),
        Ok(hdr) => g.get_or_insert_with(|| sh.lock()).on_data(d, &hdr, addr, now),
    }
}

/// Linux / Android: recvmmsg, up to 32 datagrams per syscall and per lock acquisition.
#[cfg(any(target_os = "linux", target_os = "android"))]
mod mmsg {
    use super::*;
    use std::os::unix::io::AsRawFd;

    const N: usize = 32;

    fn to_addr(ss: &libc::sockaddr_storage) -> Option<SocketAddr> {
        unsafe {
            match ss.ss_family as libc::c_int {
                libc::AF_INET => {
                    let a = &*(ss as *const _ as *const libc::sockaddr_in);
                    Some(SocketAddr::from((std::net::Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr)), u16::from_be(a.sin_port))))
                }
                libc::AF_INET6 => {
                    let a = &*(ss as *const _ as *const libc::sockaddr_in6);
                    Some(SocketAddr::V6(std::net::SocketAddrV6::new(std::net::Ipv6Addr::from(a.sin6_addr.s6_addr), u16::from_be(a.sin6_port), a.sin6_flowinfo, a.sin6_scope_id)))
                }
                _ => None,
            }
        }
    }

    /// false = recvmmsg unavailable (ENOSYS, seccomp): the caller falls back to recv_from.
    pub fn run(sh: &Shared) -> bool {
        let fd = sh.sock.as_raw_fd();
        let slot = ((44 + sh.cfg.seg as usize).max(2048) + 63) & !63;
        let mut data = vec![0u8; slot * N];
        let mut names: Vec<libc::sockaddr_storage> = vec![unsafe { std::mem::zeroed() }; N];
        let mut iovs: Vec<libc::iovec> = (0..N).map(|i| libc::iovec { iov_base: data[i * slot..].as_mut_ptr() as *mut _, iov_len: slot }).collect();
        let mut hdrs: Vec<libc::mmsghdr> = (0..N)
            .map(|i| {
                let mut h: libc::mmsghdr = unsafe { std::mem::zeroed() };
                h.msg_hdr.msg_name = &mut names[i] as *mut _ as *mut _;
                h.msg_hdr.msg_namelen = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
                h.msg_hdr.msg_iov = &mut iovs[i] as *mut _;
                h.msg_hdr.msg_iovlen = 1;
                h
            })
            .collect();
        let mut first = true;
        while !sh.halt.load(Relaxed) {
            for h in hdrs.iter_mut() {
                h.msg_hdr.msg_namelen = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
            }
            let r = unsafe { libc::recvmmsg(fd, hdrs.as_mut_ptr(), N as libc::c_uint, libc::MSG_WAITFORONE as _, std::ptr::null_mut()) };
            if r < 0 {
                let e = std::io::Error::last_os_error();
                if first && e.raw_os_error() == Some(libc::ENOSYS) {
                    return false;
                }
                idle_on_error(&e);
                continue;
            }
            first = false;
            let now = util::now();
            let mut g = None;
            for i in 0..r as usize {
                let len = hdrs[i].msg_len as usize;
                if let Some(addr) = to_addr(&names[i]) {
                    handle_datagram(sh, &data[i * slot..i * slot + len], addr, now, &mut g);
                }
            }
        }
        true
    }
}

// ── verify workers ─────────────────────────────────────────────────────

pub fn verify_loop(sh: &Shared) {
    while let Some(pb) = sh.vq.pop() {
        if let Err(e) = deliver(sh, pb) {
            let mut c = sh.lock();
            if c.fatal.is_none() {
                c.fatal = Some(e);
            }
            return;
        }
    }
}

/// One delivery = one buffer: verify, write to every destination that needs it, mark, release the buffer.
fn deliver(sh: &Shared, pb: super::state::PieceBuf) -> Result<(), String> {
    let (si, pid) = (pb.src, pb.pid);
    let info = pb.info.clone();
    let plen = info.piece_len(pid as u64);
    let h = info.ph(pid as u64);
    let ok = info.hasher.piece(&pb.data[..plen as usize]) == h;
    if !ok {
        crate::dbg_line!("verify {} piece {pid}: HASH MISMATCH (delivery from {}); NACK", info.label, fmt_addr(&pb.addr));
        sh.lock().deliver_bad(si, pid, pb.data);
        return Ok(());
    }
    let targets = sh.lock().deliver_targets(&h, si, pid, plen);
    let view = &pb.data[..plen as usize];
    let mut wrote = 0u64;
    let mut res: Result<(), String> = Ok(());
    for (s2, p2, i2) in targets {
        if let Err(e) = i2.write_at(&sh.files, p2 as u64 * i2.piece_size, view) {
            res = Err(format!("delivery failed for piece {pid}: {e}"));
            break;
        }
        if sh.lock().mark_written(&h, s2, p2, (si, pid), pb.addr, util::now()) {
            wrote += 1;
        }
    }
    let mut c = sh.lock();
    if res.is_ok() {
        c.deliver_ok(&h, si, pid, wrote, plen, util::now());
    }
    c.deliver_release(pb.data);
    res
}

// ── final full-hash pass (--verify-final) ──────────────────────────────

/// Reads the stream back from the files in order.
struct StreamReader<'a> {
    info: &'a SrcInfo,
    idx: usize,
    cur: Option<File>,
    left: u64,
}

impl<'a> StreamReader<'a> {
    fn read(&mut self, out: &mut [u8]) -> Result<(), String> {
        let mut got = 0;
        while got < out.len() {
            if self.left == 0 {
                if self.idx >= self.info.paths.len() {
                    return Err("stream ended early".into());
                }
                let p = &self.info.paths[self.idx];
                self.left = self.info.fsizes[self.idx];
                self.cur = if self.left == 0 { None } else { Some(File::open(p).map_err(|e| format!("{}: {e}", p.display()))?) };
                self.idx += 1;
                continue;
            }
            let take = ((out.len() - got) as u64).min(self.left) as usize;
            let f = self.cur.as_mut().unwrap();
            f.read_exact(&mut out[got..got + take]).map_err(|e| format!("read {}: {e}", self.info.paths[self.idx - 1].display()))?;
            got += take;
            self.left -= take as u64;
        }
        Ok(())
    }
}

fn verify_files(info: &SrcInfo) -> Result<bool, String> {
    let byte_stream = info.hash_mode != "hash(hash)";
    let mut fh = info.hasher.full();
    let mut rd = StreamReader { info, idx: 0, cur: None, left: 0 };
    let mut buf = vec![0u8; info.piece_size as usize];
    for pid in 0..info.target {
        let plen = info.piece_len(pid) as usize;
        rd.read(&mut buf[..plen])?;
        if info.hasher.piece(&buf[..plen]) != info.ph(pid) {
            return Err(format!("full_hash MISMATCH: piece {pid} on disk does not match the manifest"));
        }
        if byte_stream {
            fh.update(&buf[..plen]);
        }
    }
    if !byte_stream {
        fh.update(&info.pieces);
    }
    // a --max-pieces run holds only a prefix: the whole-stream hash cannot be compared
    match (&info.full_hash, info.target == info.piece_count) {
        (Some(want), true) => {
            if &fh.finish() != want {
                return Err("full_hash MISMATCH: the files on disk do not hash to the manifest's full_hash".into());
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

pub fn final_verify(sh: &Shared, si: u32) {
    let info = sh.lock().info(si);
    sh.files.close_paths(&info.paths);
    let t = util::now();
    let r = verify_files(&info);
    let mut c = sh.lock();
    match r {
        Ok(full) => {
            log(&format!("source {:?}: files re-read, {} ({:.1} s)", info.label, if full { "full_hash verified" } else { "pieces verified (no comparable full_hash)" }, util::now() - t));
            c.srcs[si as usize].fin = Fin::Ok;
        }
        Err(msg) => {
            err(&format!("error: source {:?}: {msg}", info.label));
            event("error", json!({"msg": msg, "source": info.label}));
            if c.fatal.is_none() {
                c.fatal = Some(msg);
            }
        }
    }
}
