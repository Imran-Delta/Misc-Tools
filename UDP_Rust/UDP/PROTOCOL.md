# rsys UDP transfer: wire protocol

**Status: frozen. Revision 2.** This document changes only when the wire changes.
Everything else (recovery, detection heuristics, liveness thresholds, exit policy,
buffer management, fan-out) is behaviour and lives in the code, `udp.py`.
`check_protocol.py` fails if the code and this document disagree.

All integers are big-endian. One frame = one UDP datagram. A receiver replies to the
source address of the datagram it received; there is no address negotiation.

## 1. Data frame

```
offset  size  field
0       32    piece_hash   BLAKE2b-256 of the piece (keyed with the manifest salt)
32      4     block_id     uint32
36      4     data_len     uint32, payload bytes actually used (<= segment_size)
40      4     crc32        uint32
44      <=S   data         payload, zero-padded to segment_size S
```

* Header = **44 bytes**. Slot size = `44 + S`. Default `S = 1200` (slot 1244).
* On the wire (IPv4/IPv6): `44 + S + 28` / `44 + S + 48` bytes.
* **CRC chain**, masked to 32 bits:
  `c = crc32(piece_hash); c = crc32(pack(">II", block_id, data_len), c); c = crc32(data[:data_len], c)`.
  Padding is not covered.
* `S` is **not carried on the wire**; both sides must be configured with the same value.
  A mismatch shows up as bad `data_len` / unknown hashes, never as silent corruption.
* A receiver accepts a datagram shorter than the slot as long as it holds `44 + data_len` bytes.

### Block numbering (per manifest, 0-based)

```
chunks_per_piece = ceil(piece_size / S)
block_id         = piece_id * chunks_per_piece + chunk_idx
piece_id         = block_id // chunks_per_piece
chunk_idx        = block_id %  chunks_per_piece
```

The last piece may have fewer chunks; the unused ids above it are never sent.
`block_id` is uint32, so `piece_count * chunks_per_piece` must stay below 2^32.

## 2. Control frame

```
offset  size     field
0       4        magic     b"CTRL"
4       1        opcode    bit 0x80 = "addressed": a `to` block follows the payload
5       2        datalen   uint16
7       N        payload   datalen bytes
7+N     1+to_len to block  only if opcode & 0x80:  to_len (uint8) + `to` (to_len bytes)
end-4   4        crc32     uint32 over every byte before it
```

* Without a `to` block: fixed overhead **11 bytes**, total length `11 + datalen`.
  With one: `11 + datalen + 1 + to_len`. Lengths must match exactly.
* A datagram is a control frame only if it starts with `CTRL` **and** its CRC is valid.
  Anything else is parsed as a data frame (a piece_hash that begins with `CTRL` is
  therefore harmless).

### The `to` block (revision 2)

`to` is the address the frame is **sent to**, i.e. the source address of the datagram
being answered as the answering side saw it:

```
to      = address bytes (4 for IPv4, 16 for IPv6) + port (uint16)      to_len = 6 or 18
```

* IPv4-mapped IPv6 (`::ffff:a.b.c.d`) is written as IPv4 and an IPv6 zone (`%eth0`) is
  dropped, so both ends compare identical bytes for the same host.
* **NACK and MNCK are always sent addressed** (wire opcodes `0x82` and `0x88`). No
  other opcode is sent addressed in revision 2, but a parser accepts the flag on any
  opcode and strips it (the opcode in section 3 is the value without the flag).
* Purpose: a sender that cannot trust the reply's *source* address (the peer has several
  addresses, e.g. LAN + VPN, and answers from another one) can still verify that the
  frame is meant for its own socket by comparing `to` with its own address.
* It is a sanity check, not authentication: UDP source addresses can be forged, and
  behind NAT the sender's local address differs from the one the peer saw.

## 3. Opcodes

| op | name | payload | meaning |
|---|---|---|---|
| 0x01 | ACK | piece_hash (32) | piece delivered and verified |
| 0x02 | NACK | piece_hash (32) **or** a NACK string (32) | resend the whole piece / control string |
| 0x03 | DONE | empty | receiver holds every piece of the source |
| 0x04 | DEATH | empty | sender gives up; terminal for that connection |
| 0x05 | FORBIDDEN | empty | receiver refuses further data from this peer |
| 0x06 | PING | seq (4) | liveness probe |
| 0x07 | PONG | seq (4), echoed | liveness reply |
| 0x08 | MNCK | N x (piece_hash 32 + block_id 4) | resend these specific blocks |

NACK and MNCK travel in the addressed form (section 2); the payloads below are unchanged.

MNCK carries at most **32 entries** per datagram (`11 + 32*36 = 1163` bytes); larger
requests are split. A PONG echoes the PING's 4-byte sequence number.

## 4. NACK strings

A NACK whose 32-byte payload exactly equals one of these is a control string, not a hash.

Encoding: lowercase ASCII, padded with the repeating pattern `01` to 16 bytes, then the
16 bytes repeated twice. Strings longer than 16 bytes are truncated to 16 (none currently are).

| string | payload (ASCII) | payload (hex) | meaning |
|---|---|---|---|
| `manifest` | `manifest01010101manifest01010101` | `6d616e696665737430313031303130316d616e69666573743031303130313031` | polite: send me the manifest; data still accepted |
| `need manifest` | `need manifest010need manifest010` | `6e656564206d616e69666573743031306e656564206d616e6966657374303130` | hard: send it or I stop accepting data |
| `ufixable issue` | `ufixable issue01ufixable issue01` | `7566697861626c6520697373756530317566697861626c652069737375653031` | fatal: both sides exit |

## 5. Manifest transfer (fake piece)

Sent by the sender after `NACK manifest` / `NACK need manifest`.

**Chunks**: normal data frames with

```
piece_hash = b"manifest01010101" * 2        (primary)
             b"MANIFEST01010101" * 2        (uppercase alias, also accepted)
block_id   = 1 .. N                         one chunk per datagram, S bytes each (last may be shorter)
data_len   = chunk bytes
data       = slice of the packed msgpack manifest
```

**Terminator**: a data frame with

```
piece_hash = BLAKE2b-256(assembled manifest), unkeyed
block_id   = 0
data_len   = 4, data = pack(">I", N)        preferred: enables requesting missing chunks
data_len   = 0, no payload                   accepted: a lost chunk then costs a full retry
```

Missing chunks are requested with `MNCK` entries whose piece_hash is the manifest magic
and whose block_id is the chunk number. A manifest is accepted only if the assembled
bytes hash to the terminator's piece_hash. This proves integrity, not authenticity.

## 6. Parsers (command-line values)

**Sizes**: `<number><unit>`, unit case-insensitive. A bare `K`/`M`/`G`/`T` is binary; adding `B` makes it SI.

| unit | factor | unit | factor |
|---|---|---|---|
| (none), `b` | 1 | `kb` | 1000 |
| `k`, `kib` | 1024 | `mb` | 1000^2 |
| `m`, `mib` | 1024^2 | `gb` | 1000^3 |
| `g`, `gib` | 1024^3 | `tb` | 1000^4 |
| `t`, `tib` | 1024^4 | | |

**Durations**: `<number><unit>`; units `ms`, `s`, `m`, `h` (case-insensitive); a bare number is seconds; fractions allowed.
`100` = 100 s, `100ms` = 0.1 s, `30s`, `5m` = 300 s, `1h` = 3600 s, `0.5s`.

## 7. Receiver tables

| table | key -> value | built | removed |
|---|---|---|---|
| **T1 piece inventory** | `piece_hash -> (source, piece_id)` or a list of them; each row owns block_ids `[pid*cpp, (pid+1)*cpp)` | at manifest registration | when that (source, piece) is written |
| **T2 source registry** | `source -> (save_path, ip)`; `ip` = first peer to deliver for the source, never reassigned | at declaration (`--sourceid`) | only by `--delete-completed-sources` |
| **T3 duplicate tracker** | `piece_hash -> {(source, piece_id): {ip, ...}}`; rows exist only for hashes present in more than one source, and only once received | on first write | never during a transfer |
| **T4 pieces written** | `source -> set of piece_id` (stored as one byte per piece) | empty at registration | never |

Lookup order for a data frame: T1 (hash, then block_id range) -> T3 -> T4 -> unknown.
An unknown hash from an unbound peer triggers a manifest request.

## 8. Roles of the frames

* **Load-bearing: NACK and MNCK.** Losing one stalls recovery until the receiver asks
  again; manifest fetch and all loss recovery ride on them.
* **Courtesy: ACK and DONE.** They drive progress display, the sender's silence timer
  and early exit. Losing them is recovered by timeouts (`--timer`, `--done-grace`); the
  data is already safe on the receiver.
* **Liveness: PING/PONG.** Either side answers PING with PONG; a PONG counts as activity.
* **Terminal: DEATH, FORBIDDEN, NACK `ufixable issue`.** No retry follows them.

## 9. Test vectors

`piece_hash` = `0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20`

| item | bytes (hex) |
|---|---|
| data frame header, `block_id=5`, data=`hello` | `0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f200000000500000005613580fd` |
| (its crc32) | `613580fd` |
| ACK | `4354524c0100200102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2061465e8b` |
| NACK `manifest` | `4354524c0200206d616e696665737430313031303130316d616e696665737430313031303130313ac51325` |
| MNCK, one entry, `block_id=5` | `4354524c0800240102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2000000005a8c3aac3` |
| PING, seq=7 | `4354524c06000400000007be70503b` |
| DONE | `4354524c030000eec73f0c` |
| `to` for 192.168.1.5:41234 | `c0a80105a112` |
| addressed NACK `manifest`, to 192.168.1.5:41234 (wire opcode 0x82) | `4354524c8200206d616e696665737430313031303130316d616e6966657374303130313031303106c0a80105a1126ac62bd9` |
| addressed MNCK, one entry `block_id=5`, to 192.168.1.5:41234 (wire opcode 0x88) | `4354524c8800240102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f200000000506c0a80105a11267027990` |
| `to` for [fe80::1%wlan0]:9 | `fe8000000000000000000000000000010009` |
| addressed NACK, piece_hash, to [fe80::1]:9 | `4354524c8200200102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2012fe800000000000000000000000000001000901c61f12` |

BLAKE2b-256 (unkeyed) of the 22 bytes `example-manifest-bytes`: `e3d029433a321597f19029412b784388bfc3e1df353f21082402060e52683804`

## 10. Revision history

* **Rev 2**: NACK and MNCK carry a `to` block (opcode flag 0x80). Frames without it still
  parse. A rev 1 sender ignores addressed frames (unknown opcode), so both ends must be
  rev 2.
* **Rev 1**: initial frozen contract.
