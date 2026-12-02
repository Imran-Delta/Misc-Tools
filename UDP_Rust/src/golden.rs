//! Golden-vector tests: tests/golden.json is written by tests/gen_golden.py from udp.py / manifest.py.
use crate::manifest::*;
use crate::util::*;
use crate::wire::*;
use serde_json::Value;
use std::path::Path;

fn load() -> Value {
    let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden.json");
    serde_json::from_slice(&std::fs::read(p).expect("run tests/gen_golden.py first")).unwrap()
}
fn unhex(s: &str) -> Vec<u8> {
    (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap()).collect()
}
fn h(v: &Value) -> Vec<u8> {
    unhex(v.as_str().unwrap())
}

#[test]
fn data_frames() {
    for f in load()["data_frames"].as_array().unwrap() {
        let (ph, data, want) = (h(&f["ph"]), h(&f["data"]), h(&f["slot_hex"]));
        let bid = f["block_id"].as_u64().unwrap() as u32;
        let mut buf = vec![0u8; 44 + 1200];
        pack_slot(&mut buf, &ph, bid, &data);
        assert_eq!(buf, want, "block {bid}");
        let p = parse_data(&want[..44 + data.len()], 1200).ok().expect("parse");
        assert_eq!((p.block_id, p.data_len, &p.hash[..]), (bid, data.len(), &ph[..]));
        // corrupt one payload bit -> CRC failure
        if !data.is_empty() {
            let mut bad = want[..44 + data.len()].to_vec();
            bad[44] ^= 1;
            assert!(matches!(parse_data(&bad, 1200), Err(DataErr::Crc)));
        }
    }
}

#[test]
fn ctrl_frames() {
    let g = load();
    for f in g["ctrl_frames"].as_array().unwrap() {
        let (payload, frame) = (h(&f["payload"]), h(&f["frame"]));
        let to = f["to"].as_str().map(unhex);
        let op = f["op"].as_u64().unwrap() as u8;
        assert_eq!(pack_ctrl(op, &payload, to.as_deref()), frame, "op {op}");
        let c = parse_ctrl(&frame).expect("parse");
        assert_eq!((c.op, c.payload, c.to), (op, &payload[..], to.as_deref()));
    }
    for b in g["ctrl_bad"].as_array().unwrap() {
        assert!(parse_ctrl(&h(b)).is_none());
    }
}

#[test]
fn addr_wire() {
    for a in load()["addr_wire"].as_array().unwrap() {
        let sa: std::net::SocketAddr = match a["ip"].as_str().unwrap().parse::<std::net::IpAddr>().unwrap() {
            ip => std::net::SocketAddr::new(ip, a["port"].as_u64().unwrap() as u16),
        };
        assert_eq!(addr_to_wire(&sa), h(&a["hex"]), "{}", a["ip"]);
    }
}

#[test]
fn manifest_and_hashes() {
    let g = load();
    let raw = h(&g["manifest_hex"]);
    let m = Manifest::parse(&raw).expect("manifest");
    assert_eq!((m.size, m.piece_size, m.piece_count), (g["size"].as_u64().unwrap(), g["piece_size"].as_u64().unwrap(), g["piece_count"].as_u64().unwrap()));
    assert_eq!(m.pieces, h(&g["pieces"]));
    assert_eq!(m.full_hash.as_deref(), Some(&h(&g["full_hash"])[..]));
    assert_eq!(m.files.len(), g["files"].as_array().unwrap().len());
    m.engine_supported().unwrap();
    assert_eq!(blake2b_256(&raw).to_vec(), h(&g["unkeyed256_of_manifest"]));
    // re-hash the tree: per piece + full
    let base = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden_tree");
    let mut stream = Vec::new();
    for f in &m.files {
        stream.extend(std::fs::read(base.join(&f.path)).unwrap());
    }
    let ph = m.hasher();
    for pid in 0..m.piece_count {
        let (o, l) = (pid * m.piece_size, m.piece_len(pid));
        assert_eq!(ph.piece(&stream[o as usize..(o + l) as usize]).to_vec(), m.ph(pid), "piece {pid}");
    }
    let mut fh = ph.full();
    fh.update(&stream);
    assert_eq!(fh.finish(), h(&g["full_hash"]));
}

#[test]
fn geometry() {
    let g = load();
    let m = Manifest::parse(&h(&g["manifest_hex"])).unwrap();
    let geo = Geo::new(&m, 1200).unwrap();
    assert_eq!(geo.cpp, 4); // 4096 / 1200 -> 4 chunks
    let total = geo.total_blocks(0);
    let mut sum = 0;
    for bid in 0..total {
        let (off, len) = geo.block_info(bid).unwrap();
        assert!(len > 0 && len <= 1200 && off + len <= m.size);
        sum += len;
    }
    assert_eq!(sum, m.size);
    assert!(geo.block_info(total).is_none());
}

#[test]
fn paths_and_units() {
    let g = load();
    for c in g["safe_rel"].as_array().unwrap() {
        let r = safe_rel(c["inp"].as_str().unwrap()).ok().map(|p| p.to_string_lossy().replace('\\', "/"));
        assert_eq!(r.as_deref(), c["out"].as_str(), "{}", c["inp"]);
    }
    for c in g["save_root"].as_array().unwrap() {
        let f = FileEnt { path: c["first"].as_str().unwrap().into(), size: 1, offset: 0 };
        let r = resolve_save_root(Path::new(c["root"].as_str().unwrap()), &[f]);
        // the reference output comes from os.path on the machine that generated the vectors: compare separator-neutral
        assert_eq!(r.to_string_lossy().replace('\\', "/"), c["out"].as_str().unwrap().replace('\\', "/"), "{}", c["root"]);
    }
    for c in g["sizes"].as_array().unwrap() {
        assert_eq!(parse_size(c["s"].as_str().unwrap()).unwrap(), c["v"].as_u64().unwrap(), "{}", c["s"]);
    }
    for c in g["times"].as_array().unwrap() {
        assert!((parse_time(c["s"].as_str().unwrap()).unwrap() - c["v"].as_f64().unwrap()).abs() < 1e-9, "{}", c["s"]);
    }
}

#[test]
fn msgpack_limits() {
    use crate::msgpack::decode;
    assert!(decode(&[0x91]).is_err()); // array of 1, no element
    assert!(decode(&[0xdd, 0xff, 0xff, 0xff, 0xff]).is_err()); // huge array vs short input
    assert!(decode(&[0xc4, 0x05, 1]).is_err()); // bin longer than input
    assert!(decode(&[0xd4, 0, 0]).is_err()); // ext
    assert!(decode(&[0x01, 0x02]).is_err()); // trailing bytes
    let mut deep = vec![0x91u8; 40];
    deep.push(0);
    assert!(decode(&deep).is_err()); // nesting
}
