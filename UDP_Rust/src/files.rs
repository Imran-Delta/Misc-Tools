//! Bounded set of open output files (udp.py `FileCache`): files stay open between piece writes, at most `cap` at once
//! (least recently used closed first), positional writes (no shared cursor), a failed write drops the handle and retries
//! once on a fresh one, a source's files are closed when it completes and everything at exit.
//! Handles are `Arc<File>`: a handle evicted while a worker is still writing through it closes when that write ends.
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

pub struct FileCache {
    cap: usize,
    inner: Mutex<Inner>,
}

struct Inner {
    map: HashMap<PathBuf, (Arc<File>, u64)>,
    tick: u64,
}

#[cfg(unix)]
fn write_all_at(f: &File, mut data: &[u8], mut off: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !data.is_empty() {
        let n = f.write_at(data, off)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short write"));
        }
        data = &data[n..];
        off += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
fn write_all_at(f: &File, mut data: &[u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !data.is_empty() {
        let n = f.seek_write(data, off)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short write"));
        }
        data = &data[n..];
        off += n as u64;
    }
    Ok(())
}

impl FileCache {
    pub fn new(cap: usize) -> FileCache {
        FileCache { cap: cap.max(1), inner: Mutex::new(Inner { map: HashMap::new(), tick: 0 }) }
    }

    fn acquire(&self, p: &Path) -> io::Result<Arc<File>> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.tick += 1;
        let t = g.tick;
        if let Some(e) = g.map.get_mut(p) {
            e.1 = t;
            return Ok(e.0.clone());
        }
        let f = Arc::new(OpenOptions::new().write(true).open(p)?);
        g.map.insert(p.to_path_buf(), (f.clone(), t));
        while g.map.len() > self.cap {
            let victim = g.map.iter().filter(|(k, _)| k.as_path() != p).min_by_key(|(_, v)| v.1).map(|(k, _)| k.clone());
            match victim {
                Some(k) => {
                    g.map.remove(&k);
                }
                None => break,
            }
        }
        Ok(f)
    }

    fn drop_handle(&self, p: &Path, f: &Arc<File>) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.map.get(p).map(|e| Arc::ptr_eq(&e.0, f)).unwrap_or(false) {
            g.map.remove(p);
        }
    }

    pub fn write(&self, p: &Path, off: u64, data: &[u8]) -> io::Result<()> {
        for attempt in 0..2 {
            let f = self.acquire(p)?;
            match write_all_at(&f, data, off) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    self.drop_handle(p, &f);
                    if attempt == 1 {
                        return Err(e);
                    }
                }
            }
        }
        unreachable!()
    }

    pub fn close_paths(&self, paths: &[PathBuf]) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for p in paths {
            g.map.remove(p);
        }
    }

    pub fn close_all(&self) {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).map.clear();
    }

    #[cfg(test)]
    pub fn open_count(&self) -> usize {
        self.inner.lock().unwrap().map.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("udp-engine-{}-{}", name, std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn bounded_and_correct() {
        let d = tmpdir("fc");
        let paths: Vec<PathBuf> = (0..20).map(|i| d.join(format!("f{i}"))).collect();
        for p in &paths {
            File::create(p).unwrap().set_len(100).unwrap();
        }
        let fc = FileCache::new(4);
        for (i, p) in paths.iter().enumerate() {
            fc.write(p, 10, &[i as u8; 5]).unwrap();
            assert!(fc.open_count() <= 4);
        }
        for (i, p) in paths.iter().enumerate() {
            let b = std::fs::read(p).unwrap();
            assert_eq!(&b[10..15], &[i as u8; 5]);
            assert_eq!(b.len(), 100);
        }
        fc.close_all();
        assert_eq!(fc.open_count(), 0);
        // stale handle: file replaced under the cache -> retried on a fresh handle
        let p = &paths[0];
        fc.write(p, 0, b"a").unwrap();
        std::fs::remove_file(p).unwrap();
        File::create(p).unwrap().set_len(100).unwrap();
        fc.write(p, 1, b"b").unwrap();
        fc.close_all();
        // missing file: error propagates
        assert!(fc.write(&d.join("nope"), 0, b"x").is_err());
    }
}
