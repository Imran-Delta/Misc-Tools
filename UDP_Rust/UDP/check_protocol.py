#!/usr/bin/env python3
"""Fails if udp.py and PROTOCOL.md disagree. Usage: check_protocol.py [path/to/udp.py] [path/to/PROTOCOL.md]"""
import importlib.util, os, re, struct, sys, zlib, hashlib

here = os.path.dirname(os.path.abspath(__file__))
udp_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(here, "udp.py")
doc_path = sys.argv[2] if len(sys.argv) > 2 else os.path.join(here, "PROTOCOL.md")
spec = importlib.util.spec_from_file_location("udp", udp_path)
udp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(udp)
doc = open(doc_path, encoding="utf-8").read()

fails = []
def check(name, cond, detail=""):
    print(("ok   " if cond else "FAIL ") + name + ("" if cond else f"  {detail}"))
    if not cond:
        fails.append(name)

def vec(label):
    m = re.search(r"\|\s*" + re.escape(label) + r"[^|]*\|\s*`([0-9a-f]+)`", doc)
    assert m, f"vector {label!r} not found in doc"
    return bytes.fromhex(m.group(1))

# -- constants
check("data header is 44 bytes", udp.HDR_SIZE == 44)
check("control overhead is 11 bytes", udp.CTRL_FIXED_SIZE == 11)
check("default segment 1200", udp.DEFAULT_SEGMENT == 1200)
check("MNCK max 32 entries / 1163 B", udp.MNCK_MAX_ENTRIES == 32 and 11 + 32 * 36 == 1163)
ops = {"ACK": 1, "NACK": 2, "DONE": 3, "DEATH": 4, "FORBIDDEN": 5, "PING": 6, "PONG": 7, "MNCK": 8}
for n, v in ops.items():
    check(f"opcode {n}=0x{v:02x}", getattr(udp, "OP_" + n) == v)
    check(f"opcode {n} documented", re.search(rf"\|\s*0x{v:02x}\s*\|\s*{n}\s*\|", doc) is not None)

# -- NACK strings: documented hex must equal the code's encoding
for name, const in (("manifest", udp.NACK_MANIFEST), ("need manifest", udp.NACK_NEED),
                    ("ufixable issue", udp.NACK_FATAL)):
    m = re.search(r"\|\s*`" + re.escape(name) + r"`\s*\|[^|]*\|\s*`([0-9a-f]{64})`", doc)
    check(f"NACK string {name!r}", m is not None and bytes.fromhex(m.group(1)) == const and len(const) == 32)
check("manifest magic == NACK manifest bytes", udp.MANIFEST_MAGIC == b"manifest01010101" * 2)
check("manifest magic alias", udp.MANIFEST_MAGIC_UP == b"MANIFEST01010101" * 2)

# -- frame vectors
H = bytes.fromhex(re.search(r"`piece_hash` = `([0-9a-f]{64})`", doc).group(1))
slot = udp.HDR_SIZE + 1200
buf = bytearray(slot)
udp.pack_slot(buf, 0, slot, H, 5, b"hello")
check("data frame header vector", bytes(buf[:44]) == vec("data frame header"))
check("data frame crc vector", struct.pack(">I", struct.unpack(">I", bytes(buf[40:44]))[0]) == vec("(its crc32)"))
check("data frame padding is zero", bytes(buf[49:]) == bytes(slot - 49))
check("ACK vector", udp.pack_ctrl(udp.OP_ACK, H) == vec("ACK"))
check("NACK manifest vector", udp.pack_ctrl(udp.OP_NACK, udp.NACK_MANIFEST) == vec("NACK `manifest`"))
check("MNCK vector", udp.pack_ctrl(udp.OP_MNCK, H + struct.pack(">I", 5)) == vec("MNCK"))
check("PING vector", udp.pack_ctrl(udp.OP_PING, struct.pack(">I", 7)) == vec("PING"))
check("DONE vector", udp.pack_ctrl(udp.OP_DONE) == vec("DONE"))
for lbl in ("ACK", "MNCK", "PING", "DONE"):
    op, payload = udp.parse_ctrl(vec(lbl))
    check(f"parse_ctrl accepts {lbl} vector", op == ops[lbl])
bad = bytearray(vec("ACK")); bad[-1] ^= 1
check("parse_ctrl rejects a bad CRC", udp.parse_ctrl(bytes(bad)) is None)
check("parse_ctrl rejects wrong length", udp.parse_ctrl(vec("ACK") + b"\0") is None)

# -- revision 2: addressed NACK / MNCK (`to` block)
check("addressed flag is 0x80", udp.OP_ADDRESSED == 0x80)
check("only NACK and MNCK are sent addressed", tuple(udp.ADDRESSED_OPS) == (udp.OP_NACK, udp.OP_MNCK))
check("doc says revision 2", "Revision 2" in doc)
to4 = udp.addr_to_wire(("192.168.1.5", 41234))
to6 = udp.addr_to_wire(("fe80::1%wlan0", 9))
check("`to` IPv4 vector", to4 == vec("`to` for 192.168.1.5"))
check("`to` IPv6 vector (zone dropped)", to6 == vec("`to` for [fe80::1%wlan0]"))
check("`to` IPv4-mapped IPv6 normalised", udp.addr_to_wire(("::ffff:10.0.0.7", 5)) == udp.addr_to_wire(("10.0.0.7", 5)))
a_nack = udp.pack_ctrl(udp.OP_NACK, udp.NACK_MANIFEST, to4)
a_mnck = udp.pack_ctrl(udp.OP_MNCK, H + struct.pack(">I", 5), to4)
a_nack6 = udp.pack_ctrl(udp.OP_NACK, H, to6)
check("addressed NACK vector (wire opcode 0x82)", a_nack == vec("addressed NACK `manifest`") and a_nack[4] == 0x82)
check("addressed MNCK vector (wire opcode 0x88)", a_mnck == vec("addressed MNCK") and a_mnck[4] == 0x88)
check("addressed NACK, IPv6 `to` vector", a_nack6 == vec("addressed NACK, piece_hash"))
for lbl, fr, op in (("NACK", a_nack, udp.OP_NACK), ("MNCK", a_mnck, udp.OP_MNCK), ("NACK6", a_nack6, udp.OP_NACK)):
    r = udp.parse_ctrl_ex(fr)
    check(f"parse_ctrl_ex reads addressed {lbl}", r is not None and r[0] == op and r[2] is not None)
    check(f"parse_ctrl (legacy API) strips the flag for {lbl}", udp.parse_ctrl(fr)[0] == op)
check("an unaddressed NACK still parses (flag absent)", udp.parse_ctrl_ex(vec("NACK `manifest`"))[2] is None)
bad = bytearray(a_mnck); bad[-3] ^= 1
check("addressed frame: bad CRC rejected", udp.parse_ctrl_ex(bytes(bad)) is None)
check("addressed frame: truncated rejected", udp.parse_ctrl_ex(a_mnck[:-1]) is None)
def _addressed(op, payload, to_len_byte, to):
    body = b"CTRL" + bytes([op | 0x80]) + struct.pack(">H", len(payload)) + payload + bytes([to_len_byte]) + to
    return body + struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF)       # valid CRC: only the length rule can reject
check("`to` block with the right to_len parses", udp.parse_ctrl_ex(_addressed(2, H, len(to4), to4)) is not None)
check("`to` block with a wrong to_len is rejected (CRC valid)",
      udp.parse_ctrl_ex(_addressed(2, H, len(to4) + 1, to4)) is None
      and udp.parse_ctrl_ex(_addressed(2, H, len(to4) - 1, to4)) is None)
check("`to` block too short to hold an address is rejected", udp.parse_ctrl_ex(_addressed(2, H, 2, to4[:2])) is None)

# -- terminator hash is unkeyed BLAKE2b-256
m = re.search(r"BLAKE2b-256 \(unkeyed\) of the 22 bytes `example-manifest-bytes`: `([0-9a-f]{64})`", doc)
check("terminator hash vector", m and hashlib.blake2b(b"example-manifest-bytes", digest_size=32).hexdigest() == m.group(1))

# -- parsers (spec K)
sizes = {"1": 1, "1b": 1, "1k": 1024, "1K": 1024, "1kib": 1024, "1m": 1 << 20, "1mib": 1 << 20, "1g": 1 << 30,
         "1gib": 1 << 30, "1t": 1 << 40, "1tib": 1 << 40, "1kb": 1000, "1mb": 10**6, "1gb": 10**9, "1tb": 10**12}
check("size parser matches the table", all(udp.parse_size(k) == v for k, v in sizes.items()))
times = {"100": 100.0, "100ms": 0.1, "30s": 30.0, "5m": 300.0, "1h": 3600.0, "0.5s": 0.5}
check("time parser matches the table", all(abs(udp.parse_time(k) - v) < 1e-9 for k, v in times.items()))

print()
print("PROTOCOL.md and udp.py agree" if not fails else f"{len(fails)} MISMATCH(ES): {', '.join(fails)}")
sys.exit(1 if fails else 0)
