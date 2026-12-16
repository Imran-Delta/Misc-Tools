//! Units, arguments, clock, debug switches. Parsing rules match udp.py (`parse_size`, `parse_time`).
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

pub fn parse_size(s: &str) -> Result<u64, String> {
    let (n, u) = split_num(s).ok_or_else(|| format!("bad size: {s:?}"))?;
    let m: f64 = match u.to_ascii_lowercase().as_str() {
        "" | "b" => 1.0,
        "k" | "kib" => 1024.0,
        "m" | "mib" => 1048576.0,
        "g" | "gib" => 1073741824.0,
        "t" | "tib" => 1099511627776.0,
        "kb" => 1e3,
        "mb" => 1e6,
        "gb" => 1e9,
        "tb" => 1e12,
        _ => return Err(format!("bad size: {s:?}")),
    };
    Ok((n * m) as u64)
}

pub fn parse_time(s: &str) -> Result<f64, String> {
    let (n, u) = split_num(s).ok_or_else(|| format!("bad duration: {s:?}"))?;
    let m = match u.to_ascii_lowercase().as_str() {
        "" | "s" => 1.0,
        "ms" => 0.001,
        "m" => 60.0,
        "h" => 3600.0,
        _ => return Err(format!("bad duration: {s:?}")),
    };
    Ok(n * m)
}

fn split_num(s: &str) -> Option<(f64, &str)> {
    let t = s.trim();
    let end = t.find(|c: char| !(c.is_ascii_digit() || c == '.')).unwrap_or(t.len());
    if end == 0 {
        return None;
    }
    let n: f64 = t[..end].parse().ok()?;
    Some((n, t[end..].trim()))
}

/// Flags the engine accepts. `V` takes one value, `M` may repeat, `B` is a boolean switch, `P2` takes two values and may repeat.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    V,
    M,
    B,
    P2,
}

const FLAGS: &[(&str, Kind)] = &[
    ("--mode", Kind::V),
    ("--manifest", Kind::V),
    ("--root", Kind::V),
    ("--dest", Kind::V),
    ("--segment-size", Kind::V),
    ("--rate", Kind::V),
    ("--adapt", Kind::V),
    ("--start-rate", Kind::V),
    ("--loss-tolerance", Kind::V),
    ("--batch-size", Kind::V),
    ("--gso-limit", Kind::V),
    ("--timer", Kind::V),
    ("--done-grace", Kind::V),
    ("--max-retries", Kind::V),
    ("--max-pieces", Kind::V),
    ("--allow-reroute", Kind::B),
    ("--no-ack", Kind::B),
    ("--no-start-wait", Kind::B),
    ("--listen", Kind::V),
    ("--save-path", Kind::V),
    ("--sourceid", Kind::M),
    ("--manisource", Kind::P2),
    ("--max-sources", Kind::V),
    ("--expect-sources", Kind::V),
    ("--start-timeout", Kind::V),
    ("--auto-exit", Kind::B),
    ("--exit-after", Kind::M),
    ("--source-timeout", Kind::V),
    ("--ping-interval", Kind::V),
    ("--stall", Kind::V),
    ("--mnck-blocks", Kind::V),
    ("--mnck-interval", Kind::V),
    ("--reorder-window", Kind::V),
    ("--max-inflight", Kind::V),
    ("--open-files", Kind::V),
    ("--recv-limit", Kind::V),
    ("--verify-workers", Kind::V),
    ("--reuse-buffer", Kind::B),
    ("--no-reuse-buffer", Kind::B),
    ("--max-manifest", Kind::V),
    ("--delete-completed-sources", Kind::V),
    ("--save-manifest", Kind::V),
    ("--verify-final", Kind::B),
    ("--debug", Kind::B),
    ("-x", Kind::B),
    ("--xtrace", Kind::B),
    ("--protocol", Kind::B),
];

#[derive(Default, Debug)]
pub struct Args {
    vals: HashMap<&'static str, Vec<Vec<String>>>,
}

impl Args {
    pub fn parse(argv: &[String]) -> Result<Args, String> {
        let mut a = Args::default();
        let mut i = 0;
        while i < argv.len() {
            let raw = &argv[i];
            let (name, inline) = match raw.split_once('=') {
                Some((n, v)) if n.starts_with("--") => (n.to_string(), Some(v.to_string())),
                _ => (raw.clone(), None),
            };
            let (key, kind) = FLAGS.iter().find(|(n, _)| *n == name).map(|(n, k)| (*n, *k)).ok_or_else(|| format!("unknown argument {raw:?}"))?;
            i += 1;
            let mut take = |what: &str| -> Result<String, String> {
                if let Some(v) = inline.clone() {
                    return Ok(v);
                }
                let v = argv.get(i).ok_or_else(|| format!("{key} needs {what}"))?.clone();
                i += 1;
                Ok(v)
            };
            let entry = match kind {
                Kind::B => vec![],
                Kind::V | Kind::M => vec![take("a value")?],
                Kind::P2 => {
                    let x = take("two values")?;
                    let y = argv.get(i).ok_or_else(|| format!("{key} needs two values"))?.clone();
                    i += 1;
                    vec![x, y]
                }
            };
            a.vals.entry(key).or_default().push(entry);
        }
        Ok(a)
    }
    pub fn flag(&self, k: &str) -> bool {
        self.vals.contains_key(k)
    }
    pub fn get(&self, k: &str) -> Option<&str> {
        self.vals.get(k).and_then(|v| v.last()).and_then(|v| v.first()).map(|s| s.as_str())
    }
    pub fn all(&self, k: &str) -> Vec<&str> {
        self.vals.get(k).map(|v| v.iter().filter_map(|e| e.first()).map(|s| s.as_str()).collect()).unwrap_or_default()
    }
    pub fn pairs(&self, k: &str) -> Vec<(&str, &str)> {
        self.vals.get(k).map(|v| v.iter().filter(|e| e.len() == 2).map(|e| (e[0].as_str(), e[1].as_str())).collect()).unwrap_or_default()
    }
    pub fn size(&self, k: &str, d: u64) -> Result<u64, String> {
        self.get(k).map(parse_size).unwrap_or(Ok(d)).map_err(|e| format!("{k}: {e}"))
    }
    pub fn secs(&self, k: &str, d: f64) -> Result<f64, String> {
        self.get(k).map(parse_time).unwrap_or(Ok(d)).map_err(|e| format!("{k}: {e}"))
    }
    pub fn int(&self, k: &str, d: i64) -> Result<i64, String> {
        match self.get(k) {
            Some(v) => v.trim().parse().map_err(|_| format!("{k}: not an integer: {v:?}")),
            None => Ok(d),
        }
    }
}

// ── clock ──────────────────────────────────────────────────────────────

static T0: OnceLock<Instant> = OnceLock::new();

pub fn init_clock() {
    let _ = T0.set(Instant::now());
}
/// Monotonic seconds since start.
pub fn now() -> f64 {
    T0.get_or_init(Instant::now).elapsed().as_secs_f64()
}
pub fn unix_time() -> f64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0)
}
pub fn sleep(secs: f64) {
    if secs > 0.0 {
        std::thread::sleep(Duration::from_secs_f64(secs));
    }
}

// ── debug / stop ───────────────────────────────────────────────────────

pub static DEBUG: AtomicBool = AtomicBool::new(false);
pub static XTRACE: AtomicBool = AtomicBool::new(false);
/// Set by SIGTERM / Ctrl-Break / stdin EOF. Every loop polls it.
pub static STOP: AtomicBool = AtomicBool::new(false);
/// Signal that caused the stop (0 = none), for the 128+sig exit code.
pub static SIGNUM: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);

pub fn stopping() -> bool {
    STOP.load(Ordering::Relaxed)
}
pub fn debug_on() -> bool {
    DEBUG.load(Ordering::Relaxed)
}
pub fn xtrace_on() -> bool {
    XTRACE.load(Ordering::Relaxed)
}

/// Debug line on stderr (udp.py's `--debug`).
#[macro_export]
macro_rules! dbg_line {
    ($($a:tt)*) => { if $crate::util::debug_on() { eprintln!("[debug {:.3}] {}", $crate::util::now(), format!($($a)*)); } };
}
#[macro_export]
macro_rules! xtrace {
    ($($a:tt)*) => { if $crate::util::xtrace_on() { eprintln!("[x {:.3}] {}", $crate::util::now(), format!($($a)*)); } };
}

/// Unconditional line on stderr, used for lifecycle notes that matter even without --debug.
pub fn dbg_line_always(s: &str) {
    if debug_on() {
        eprintln!("[debug {:.3}] {}", now(), s);
    }
}
