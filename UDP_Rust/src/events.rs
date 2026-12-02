//! JSON-lines events on stdout (spec section 7). One lock so lines never interleave.
//! udp.py reads these and renders whatever `--emit` asked for. Errors also go to stderr as plain text.
use serde_json::{json, Map, Value};
use std::io::Write;
use std::sync::Mutex;

static OUT: Mutex<()> = Mutex::new(());

pub fn emit(name: &str, fields: Value) {
    let mut m = Map::new();
    m.insert("ev".into(), json!(name));
    m.insert("t".into(), json!(crate::util::unix_time()));
    if let Value::Object(f) = fields {
        for (k, v) in f {
            m.insert(k, v);
        }
    }
    let line = Value::Object(m).to_string();
    let _g = OUT.lock().unwrap_or_else(|e| e.into_inner());
    let so = std::io::stdout();
    let mut so = so.lock();
    let _ = so.write_all(line.as_bytes());
    let _ = so.write_all(b"\n");
    let _ = so.flush();
}

/// Error event + the same text on stderr (errors always reach the person).
pub fn error(msg: &str) {
    eprintln!("error: {msg}");
    emit("error", json!({ "msg": msg }));
}
