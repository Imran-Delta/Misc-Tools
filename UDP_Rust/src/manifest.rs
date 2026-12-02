//! Manifest (spec section 3): parse, validate, geometry, path safety, piece/full hashing.
use crate::msgpack::{self, Value};
use crate::wire::Hash;
use blake2::digest::consts::{U32, U64};
use blake2::digest::{Digest, Mac};
use blake2::{Blake2b, Blake2bMac};
use std::path::{Component, Path, PathBuf};

pub const PIECE_HASH_SIZE: usize = 32;

#[derive(Debug, Clone)]
pub struct FileEnt {
    pub path: String,
    pub size: u64,
    pub offset: u64,
}

#[derive(Debug, Clone)]
pub struct Manifest {
    pub files: Vec<FileEnt>,
    pub size: u64,
    pub piece_size: u64,
    pub piece_count: u64,
    pub pieces: Vec<u8>,
    pub salt: Vec<u8>,
    pub hash_alg: String,
    pub hash_mode: String,
    pub full_hash: Option<Vec<u8>>,
    pub has_hash_map: bool,
    pub raw: Vec<u8>,
}

fn need_int(v: &Value, what: &str) -> Result<u64, String> {
    match v.as_int() {
        Some(i) if i >= 0 && i <= u64::MAX as i128 => Ok(i as u64),
        _ => Err(format!("manifest {what} is not a non-negative integer")),
    }
}

impl Manifest {
    /// Manifests from the wire are untrusted: bounded decode, required keys, then `validate_manifest`.
    pub fn parse(raw: &[u8]) -> Result<Manifest, String> {
        let v = msgpack::decode(raw)?;
        if !matches!(v, Value::Map(_)) {
            return Err("manifest is not a map".into());
        }
        for k in ["files", "size", "piece_size", "piece_count", "pieces", "salt", "hash_alg"] {
            if v.get(k).is_none() {
                return Err(format!("manifest missing {k:?}"));
            }
        }
        let mut files = Vec::new();
        for f in v.get("files").and_then(|x| x.as_array()).ok_or("manifest files is not a list")? {
            let path = f.get("path").and_then(|x| x.as_str()).ok_or("manifest file without a path")?.to_string();
            let size = need_int(f.get("size").ok_or("manifest file without size")?, "file size")?;
            let offset = need_int(f.get("offset").ok_or("manifest file without offset")?, "file offset")?;
            files.push(FileEnt { path, size, offset });
        }
        let m = Manifest {
            files,
            size: need_int(v.get("size").unwrap(), "size")?,
            piece_size: need_int(v.get("piece_size").unwrap(), "piece_size")?,
            piece_count: need_int(v.get("piece_count").unwrap(), "piece_count")?,
            pieces: v.get("pieces").and_then(|x| x.as_bytes()).ok_or("manifest pieces is not bytes")?.to_vec(),
            salt: v.get("salt").and_then(|x| x.as_bytes()).ok_or("manifest salt is not bytes")?.to_vec(),
            hash_alg: v.get("hash_alg").and_then(|x| x.as_str()).ok_or("manifest hash_alg is not a string")?.to_string(),
            hash_mode: v.get("hash_mode").and_then(|x| x.as_str()).unwrap_or("byte_stream").to_string(),
            full_hash: v.get("full_hash").and_then(|x| x.as_bytes()).map(|b| b.to_vec()),
            has_hash_map: v.get("hash_map").is_some(),
            raw: raw.to_vec(),
        };
        m.validate()?;
        Ok(m)
    }

    fn validate(&self) -> Result<(), String> {
        if self.piece_size == 0 {
            return Err("manifest piece_size must be > 0".into());
        }
        if self.piece_count != self.size.div_ceil(self.piece_size) {
            return Err(format!("manifest piece_count {} != ceil(size/piece_size)", self.piece_count));
        }
        if self.pieces.len() as u64 != self.piece_count * PIECE_HASH_SIZE as u64 {
            return Err(format!("manifest pieces blob is {} bytes, expected {}", self.pieces.len(), self.piece_count * 32));
        }
        let mut run = 0u64;
        for f in &self.files {
            if f.offset != run {
                return Err(format!("manifest file offsets not contiguous at {:?}", f.path));
            }
            run = run.checked_add(f.size).ok_or("manifest file sizes overflow")?;
        }
        if run != self.size {
            return Err("manifest file sizes do not sum to size".into());
        }
        if self.size == 0 {
            return Err("manifest describes an empty stream".into());
        }
        Ok(())
    }

    /// The engine only handles keyed blake2b. Anything else must run on the Python path.
    pub fn engine_supported(&self) -> Result<(), String> {
        if self.hash_alg != "blake2b" {
            return Err(format!("hash_alg {:?} needs the Python path", self.hash_alg));
        }
        if self.has_hash_map {
            return Err("embedded hash_map needs the Python path".into());
        }
        if self.salt.len() > 64 {
            return Err("salt longer than 64 bytes".into());
        }
        Ok(())
    }

    pub fn ph(&self, pid: u64) -> &[u8] {
        let o = pid as usize * 32;
        &self.pieces[o..o + 32]
    }

    pub fn piece_len(&self, pid: u64) -> u64 {
        self.piece_size.min(self.size - pid * self.piece_size)
    }

    pub fn hasher(&self) -> PieceHasher {
        PieceHasher { salt: self.salt.clone() }
    }
}

/// Stream geometry for one segment size (spec 2.6).
#[derive(Debug, Clone, Copy)]
pub struct Geo {
    pub seg: u64,
    pub piece_size: u64,
    pub piece_count: u64,
    pub size: u64,
    pub cpp: u64,
}

impl Geo {
    pub fn new(m: &Manifest, seg: u64) -> Result<Geo, String> {
        let cpp = m.piece_size.div_ceil(seg);
        if m.piece_count.saturating_mul(cpp) >= 1u64 << 32 {
            return Err("block_id would overflow uint32; raise --segment-size or use bigger pieces".into());
        }
        Ok(Geo { seg, piece_size: m.piece_size, piece_count: m.piece_count, size: m.size, cpp })
    }
    pub fn piece_len(&self, pid: u64) -> u64 {
        self.piece_size.min(self.size - pid * self.piece_size)
    }
    pub fn chunks_in_piece(&self, pid: u64) -> u64 {
        self.piece_len(pid).div_ceil(self.seg)
    }
    /// (stream offset, length) of a block, None if the id is outside the stream.
    pub fn block_info(&self, bid: u64) -> Option<(u64, u64)> {
        let (pid, ci) = (bid / self.cpp, bid % self.cpp);
        if pid >= self.piece_count || ci >= self.chunks_in_piece(pid) {
            return None;
        }
        let off = pid * self.piece_size + ci * self.seg;
        let end = pid * self.piece_size + self.piece_len(pid);
        Some((off, self.seg.min(end - off)))
    }
    pub fn total_blocks(&self, limit: u64) -> u64 {
        let n = if limit == 0 { self.piece_count } else { self.piece_count.min(limit) };
        let mut tot = n * self.cpp;
        if n == self.piece_count {
            tot -= self.cpp - self.chunks_in_piece(self.piece_count - 1);
        }
        tot
    }
}

/// blake2b(piece, key = salt, digest_size = 32); an empty salt means unkeyed (as hashlib).
#[derive(Clone)]
pub struct PieceHasher {
    salt: Vec<u8>,
}

impl PieceHasher {
    pub fn piece(&self, data: &[u8]) -> Hash {
        let mut out = [0u8; 32];
        if self.salt.is_empty() {
            let mut h = Blake2b::<U32>::new();
            Digest::update(&mut h, data);
            out.copy_from_slice(&h.finalize());
        } else {
            let mut h = Blake2bMac::<U32>::new_from_slice(&self.salt).expect("salt <= 64 bytes");
            Mac::update(&mut h, data);
            out.copy_from_slice(&h.finalize().into_bytes());
        }
        out
    }
    pub fn full(&self) -> FullHasher {
        if self.salt.is_empty() {
            FullHasher::Plain(Blake2b::<U64>::new())
        } else {
            FullHasher::Keyed(Blake2bMac::<U64>::new_from_slice(&self.salt).expect("salt <= 64 bytes"))
        }
    }
}

/// manifest.py `full_hash`: blake2b(key = salt, digest_size = 64) over the whole byte stream (hash_mode byte_stream)
/// or over the `pieces` blob (hash(hash)).
pub enum FullHasher {
    Plain(Blake2b<U64>),
    Keyed(Blake2bMac<U64>),
}

impl FullHasher {
    pub fn update(&mut self, d: &[u8]) {
        match self {
            FullHasher::Plain(h) => Digest::update(h, d),
            FullHasher::Keyed(h) => Mac::update(h, d),
        }
    }
    pub fn finish(self) -> Vec<u8> {
        match self {
            FullHasher::Plain(h) => h.finalize().to_vec(),
            FullHasher::Keyed(h) => h.finalize().into_bytes().to_vec(),
        }
    }
}

/// unkeyed blake2b-256 (manifest terminator hash)
pub fn blake2b_256(d: &[u8]) -> Hash {
    let mut h = Blake2b::<U32>::new();
    Digest::update(&mut h, d);
    let mut out = [0u8; 32];
    out.copy_from_slice(&h.finalize());
    out
}

// ── paths ──────────────────────────────────────────────────────────────

/// Manifest paths are attacker-controlled on the receiver (`_safe_rel`).
pub fn safe_rel(path: &str) -> Result<PathBuf, String> {
    let p = path.replace('\\', "/");
    let b = p.as_bytes();
    if p.contains('\0') || p.starts_with('/') || (b.len() > 1 && b[1] == b':') {
        return Err(format!("unsafe path in manifest: {path:?}"));
    }
    let parts: Vec<&str> = p.split('/').filter(|c| !c.is_empty() && *c != ".").collect();
    if parts.is_empty() || parts.contains(&"..") {
        return Err(format!("unsafe path in manifest: {path:?}"));
    }
    Ok(parts.iter().collect())
}

/// realpath that tolerates a path that does not exist yet: resolve the longest existing ancestor, append the rest.
pub fn realpath(p: &Path) -> PathBuf {
    let mut rest: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = p.to_path_buf();
    loop {
        if let Ok(c) = std::fs::canonicalize(&cur) {
            let mut out = c;
            for r in rest.iter().rev() {
                out.push(r);
            }
            return out;
        }
        match (cur.file_name().map(|s| s.to_os_string()), cur.parent().map(|x| x.to_path_buf())) {
            (Some(name), Some(parent)) if parent != cur => {
                rest.push(name);
                cur = parent;
            }
            _ => return p.to_path_buf(),
        }
    }
}

/// Spec 10 / `check_paths`: reject anything resolving outside `root`.
pub fn check_paths(root: &Path, files: &[FileEnt]) -> Result<Vec<PathBuf>, String> {
    let base = realpath(root);
    let mut out = Vec::new();
    for f in files {
        let p = root.join(safe_rel(&f.path)?);
        if !realpath(&p).starts_with(&base) {
            return Err(format!("manifest path escapes save path: {:?}", f.path));
        }
        out.push(p);
    }
    Ok(out)
}

fn normpath(p: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            x => out.push(x.as_os_str()),
        }
    }
    out
}

/// `_resolve_save_root`: manifest paths start with the source folder name; when the save root already ends in that name,
/// files go into the parent so the folder is not doubled.
pub fn resolve_save_root(root: &Path, files: &[FileEnt]) -> PathBuf {
    if let Some(f) = files.first() {
        let p = f.path.replace('\\', "/");
        let mut it = p.splitn(2, '/');
        let (first, second) = (it.next().unwrap_or(""), it.next());
        let n = normpath(root);
        if second.is_some() && n.file_name().map(|s| s == first).unwrap_or(false) {
            return n.parent().map(|x| x.to_path_buf()).unwrap_or(n);
        }
    }
    root.to_path_buf()
}

/// Sender: `root/path` for every file, else `root/path-without-its-first-component` (`_resolve_send_paths`).
pub fn resolve_send_paths(files: &[FileEnt], root: &Path) -> Result<Vec<PathBuf>, String> {
    let a1: Vec<PathBuf> = files.iter().map(|f| root.join(&f.path)).collect();
    let a2: Vec<PathBuf> = files
        .iter()
        .map(|f| {
            let p = f.path.replace('\\', "/");
            match p.split_once('/') {
                Some((_, rest)) => root.join(rest),
                None => root.join(&f.path),
            }
        })
        .collect();
    if a1.iter().all(|p| p.exists()) {
        return Ok(a1);
    }
    if a2.iter().all(|p| p.exists()) {
        return Ok(a2);
    }
    let first = files[0].path.split('/').next().unwrap_or("");
    Err(format!(
        "cannot locate manifest files under root {:?}\n  tried: {:?}\n  tried: {:?}\nhint: pass --root as the directory CONTAINING {:?}",
        root, a1[0], a2[0], first
    ))
}
