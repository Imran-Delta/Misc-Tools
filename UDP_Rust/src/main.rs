//! udp-engine: Rust engine behind udp.py (see UDP_ENGINE_SPEC.md section 7). Not a standalone tool:
//! udp.py resolves arguments, builds the manifest, launches this and relays its events.
mod events;
#[cfg(test)]
mod golden;
mod manifest;
mod msgpack;
mod receiver;
mod sender;
mod util;
mod wire;

use std::sync::atomic::Ordering;
use util::Args;

/// Wire protocol revision (spec section 2) and engine contract revision (section 7). udp.py compares both.
pub const PROTOCOL: u32 = 2;
pub const CONTRACT: u32 = 1;

pub const EXIT_OK: i32 = 0;
pub const EXIT_FAIL: i32 = 1;
pub const EXIT_USAGE: i32 = 2;

/// Everything that stops the engine funnels into `util::STOP`: SIGTERM/SIGINT (POSIX), Ctrl-C/Ctrl-Break/close (Windows),
/// and stdin EOF (udp.py died or closed the pipe). Loops poll `util::stopping()`.
#[cfg(unix)]
fn install_stop_handlers() {
    extern "C" fn on_sig(sig: libc::c_int) {
        util::SIGNUM.store(sig, Ordering::Relaxed);
        util::STOP.store(true, Ordering::Relaxed);
    }
    unsafe {
        for s in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            libc::signal(s, on_sig as extern "C" fn(libc::c_int) as usize as libc::sighandler_t);
        }
        // a vanished peer must give EPIPE, not kill us
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }
}

#[cfg(windows)]
fn install_stop_handlers() {
    use windows_sys::Win32::System::Console::{SetConsoleCtrlHandler, CTRL_BREAK_EVENT, CTRL_C_EVENT};
    unsafe extern "system" fn handler(kind: u32) -> i32 {
        let sig = if kind == CTRL_C_EVENT { 2 } else if kind == CTRL_BREAK_EVENT { 21 } else { 15 };
        util::SIGNUM.store(sig, Ordering::Relaxed);
        util::STOP.store(true, Ordering::Relaxed);
        1
    }
    unsafe {
        SetConsoleCtrlHandler(Some(handler), 1);
    }
}

/// Reads stdin until EOF, then stops the engine. udp.py never writes to it; it only keeps the pipe open.
fn spawn_stdin_watchdog() {
    std::thread::Builder::new()
        .name("stdin-watchdog".into())
        .spawn(|| {
            use std::io::Read;
            let mut sink = [0u8; 256];
            let mut si = std::io::stdin().lock();
            loop {
                match si.read(&mut sink) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            util::dbg_line_always("stdin closed, stopping");
            util::STOP.store(true, Ordering::Relaxed);
        })
        .ok();
}

/// Exit code for a stop request: 128 + signal (SIGTERM when it was stdin EOF).
pub fn stop_code() -> i32 {
    let s = util::SIGNUM.load(Ordering::Relaxed);
    128 + if s == 0 { 15 } else { s }
}

fn main() {
    util::init_clock();
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let args = match Args::parse(&argv) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("udp-engine: {e}");
            std::process::exit(EXIT_USAGE);
        }
    };
    if args.flag("--protocol") {
        println!(
            "{}",
            serde_json::json!({
                "engine": "udp-engine", "version": env!("CARGO_PKG_VERSION"), "protocol": PROTOCOL, "contract": CONTRACT, "features": ["discard"],
                "os": std::env::consts::OS, "arch": std::env::consts::ARCH,
            })
        );
        return;
    }
    util::DEBUG.store(args.flag("--debug"), Ordering::Relaxed);
    util::XTRACE.store(args.flag("-x") || args.flag("--xtrace"), Ordering::Relaxed);
    install_stop_handlers();
    spawn_stdin_watchdog();
    // a panic anywhere is a failed run, never a hang: report, then exit 1 even if it happened on a worker thread
    std::panic::set_hook(Box::new(|info| {
        events::error(&format!("internal error: {info}"));
        std::process::exit(EXIT_FAIL);
    }));
    let code = match args.get("--mode") {
        Some("send") => sender::run(&args),
        Some("recv") => receiver::run(&args),
        _ => {
            eprintln!("udp-engine: --mode send|recv required");
            EXIT_USAGE
        }
    };
    std::process::exit(code);
}
