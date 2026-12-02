#!/usr/bin/env python3
"""Writes tests/golden.json + tests/golden_tree/: vectors produced by the reference implementation (udp.py, manifest.py).
The Rust unit tests (src/golden.rs) must reproduce every one bit-exactly. Run from anywhere:  python3 tests/gen_golden.py"""
import hashlib, json, os, shutil, subprocess, sys, zlib
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
sys.path.insert(0, REPO)
import udp  # noqa: E402

tree = os.path.join(HERE, "golden_tree", "src")
shutil.rmtree(os.path.join(HERE, "golden_tree"), ignore_errors=True)
os.makedirs(os.path.join(tree, "sub"))
def w(rel, data):
    with open(os.path.join(tree, rel), "wb") as f: f.write(data)
w("a.bin", bytes((i * 7 + 3) & 255 for i in range(10000)))
w("sub/b.txt", b"hello golden\n" * 200)
w("sub/empty-tail.bin", bytes(range(256)) * 16)       # 4096 = exactly one piece
mpath = os.path.join(HERE, "golden_manifest.mpk")
subprocess.check_call([sys.executable, os.path.join(REPO, "manifest.py"), "--source", tree, "--dest", mpath,
                       "--piece-size", "4096", "--key", "00112233445566778899aabbccddeeff", "--quiet"])
raw = open(mpath, "rb").read()
m = udp.parse_manifest_bytes(raw)

H = lambda b: bytes(b).hex()
out = {"manifest_hex": raw.hex(), "tree": "golden_tree/src", "files": [dict(path=f["path"], size=f["size"], offset=f["offset"]) for f in m["files"]],
       "size": m["size"], "piece_size": m["piece_size"], "piece_count": m["piece_count"], "salt": H(m["salt"]),
       "pieces": H(m["pieces"]), "full_hash": H(m["full_hash"]), "hash_mode": m.get("hash_mode", "byte_stream")}

# piece / full hashes recomputed here from the files
stream = b"".join(open(os.path.join(os.path.dirname(tree), f["path"]), "rb").read() for f in m["files"])
salt = bytes(m["salt"])
ps = m["piece_size"]
out["piece_hash_check"] = [hashlib.blake2b(stream[i:i+ps], key=salt, digest_size=32).hexdigest() for i in range(0, len(stream), ps)]
assert "".join(out["piece_hash_check"]) == out["pieces"]
out["full_hash_check"] = hashlib.blake2b(stream, key=salt, digest_size=64).hexdigest()
assert out["full_hash_check"] == out["full_hash"], "full_hash is not blake2b(stream) in byte_stream mode?"
out["unkeyed256_of_manifest"] = hashlib.blake2b(raw, digest_size=32).hexdigest()

# data frames
ph = hashlib.blake2b(b"x", digest_size=32).digest()
frames = []
for bid, data in [(0, b""), (1, b"abc"), (7, bytes(range(200))), (4294967295, b"z" * 1200)]:
    buf = bytearray(44 + 1200); udp.pack_slot(buf, 0, 44 + 1200, ph, bid, data)
    frames.append(dict(ph=H(ph), block_id=bid, data=H(data), slot_hex=H(buf), crc=zlib.crc32(bytes(buf[:40]) + data) & 0xFFFFFFFF))
out["data_frames"] = frames

# control frames
ctl = []
to4 = udp.addr_to_wire(("192.0.2.7", 4242)) if hasattr(udp, "addr_to_wire") else None
to6 = udp.addr_to_wire(("2001:db8::1", 9)) if hasattr(udp, "addr_to_wire") else None
for op, payload, to in [(udp.OP_ACK, b"", None), (udp.OP_DONE, b"", None), (udp.OP_DEATH, b"", None), (udp.OP_FORBIDDEN, b"", None),
                        (udp.OP_PING, b"\x01\x02", None), (udp.OP_PONG, b"\x01\x02", None),
                        (udp.OP_NACK, ph + (5).to_bytes(4, "big"), None), (udp.OP_NACK, ph + (5).to_bytes(4, "big"), to4),
                        (udp.OP_MNCK, b"\x00\x02" + ph + (1).to_bytes(4, "big") + ph + (2).to_bytes(4, "big"), to6)]:
    f = udp.pack_ctrl(op, payload, to)
    ctl.append(dict(op=op, payload=H(payload), to=None if to is None else H(to), frame=H(f)))
out["ctrl_frames"] = ctl
# bad frames: must parse to None
bad = udp.pack_ctrl(udp.OP_ACK); out["ctrl_bad"] = [H(bad[:-1] + bytes([bad[-1] ^ 1])), H(bad[:-2]), H(b"CTRL" + b"\x01\x00\x05")]
out["addr_wire"] = [dict(ip=ip, port=p, hex=H(udp.addr_to_wire((ip, p)))) for ip, p in [("192.0.2.7", 4242), ("2001:db8::1", 9), ("::ffff:10.1.2.3", 80)]] if to4 else []

out["safe_rel"] = []
for p in ["a/b", "a\\b", "./a//b/", "/abs", "..", "a/../b", "C:x", "a\0b", ""]:
    try: out["safe_rel"].append(dict(inp=p, out=udp._safe_rel(p).replace(os.sep, "/")))
    except ValueError: out["safe_rel"].append(dict(inp=p, out=None))
out["save_root"] = [dict(root=r, first=fp, out=udp._resolve_save_root(r, [dict(path=fp)])) for r, fp in [("/x/src", "src/a"), ("/x/y", "src/a"), ("/x/src", "a"), ("/x/src/", "src/a/b")]]
out["sizes"] = [dict(s=s, v=udp.parse_size(s)) for s in ["1", "1k", "1K", "1KiB", "1KB", "2.5M", "3gb", "64MiB"]]
out["times"] = [dict(s=s, v=udp.parse_time(s)) for s in ["5", "5s", "1.5s", "200ms", "2m", "1h"]]
json.dump(out, open(os.path.join(HERE, "golden.json"), "w"), indent=1)
print("golden.json:", len(out["data_frames"]), "data,", len(ctl), "ctrl,", m["piece_count"], "pieces")
