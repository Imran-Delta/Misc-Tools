# UDP engine (Rust) — spec extracted from `udp.py`

Status: **draft 1, 2026-11-22.** Source of truth = `udp.py` (3426 lines) + how `Daemon_Node.py` launches it.
Anything marked **[PROPOSAL]** is new (not in udp.py) and needs your decision. Anything marked **[FINDING]** is something I saw in the code.

Conventions
- **MUST** = observable behaviour. A Python node and a Rust node talk to each other, so wire bytes, timings that the other side reacts to, exit codes and events must match.
- **FREE** = internal. Rust may do it differently as long as the MUST items hold.
- All integers on the wire are big-endian.

---

## 0. Scope and architecture

```
Daemon_Node.py ──spawns──> udp.py ──spawns──> udp-engine (Rust)
   reads stdout/stderr        │  parses args, builds/loads manifest,
   of udp.py                  │  checks paths, picks Rust or Python,
                              │  relays engine events as --emit output,
                              │  final verification, fallback
                              └─ engine does: network send/receive, NACK/MNCK
                                 loss recovery, disk read (sender), disk write
                                 (receiver), per-piece verification, threading
```

The engine is a **re-implementation of the sender and receiver of udp.py**, not a wrapper. Same state machines, same constants. Input and output details (argument parsing, manifest building, output formatting) stay in udp.py.

Stays in Python (not ported): `--source` manifest building (manifest.py), custom hash algorithms, `--help`, `--color`, `--start-delay`, ticker formatting, the deferred flags (`--io-workers`, `--read-cpu-workers`, `--fec`).

---

## 1. Constants and defaults (all MUST)

| Name | Value | Meaning |
|---|---|---|
| PIECE_HASH_SIZE | 32 | bytes |
| HDR_SIZE | 44 | data frame header |
| CTRL_FIXED_SIZE | 11 | `CTRL`(4) op(1) len(2) crc(4) |
| DEFAULT_SEGMENT | 1200 | payload bytes per datagram (`--segment-size`, 1..65000, **not on the wire**) |
| slot | HDR_SIZE + segment | datagram size the sender uses |
| DEFAULT_BATCH | 64 | GSO segments per sendmsg |
| MAX_GSO_SEGS | 64 | kernel limit |
| MAX_UDP_PAYLOAD | 65507 (v4), 65527 (v6) | one GSO sendmsg is one datagram; batch*slot must fit |
| GSO_LIMIT | 32 MiB | memory budget for in-flight GSO buffers |
| RECV_LIMIT | 64 MiB | memory budget for partial piece buffers |
| MNCK_MAX_ENTRIES | 32 | entries per MNCK frame |
| MAX_MANIFEST_CHUNKS | 2^22 | |
| HOLE_LAG_BLOCKS | 16384 | `--reorder-window` default |
| DEFAULT_TIMER | 30 s | sender silence timer (`--timer`) |
| DEFAULT_START | 60 s | `--start-timeout` |
| DEFAULT_STALL | 2 s | `--stall` |
| DEFAULT_MNCK_Y | 1 s | `--mnck-interval` |
| `--max-retries` | 16 | |
| `--done-grace` | 5 s | |
| `--max-manifest` | 64 MiB | |
| `--max-inflight` | 0 (was 64) | partial pieces in RAM; 0 = bounded only by `--recv-limit` (changed 2026-11-22, see §8 item 0) |
| `--open-files` | 64 | output files kept open at once (new) |
| `--max-sources` | 0 | ceiling on sources; unset = 1, or none with `--expect-sources` alone |
| `--expect-sources` | 0 | `--auto-exit` waits for N sources; a shortfall at exit is a warning, not a failure |
| `--source-timeout` | 30 s | |
| `--ping-interval` | adaptive | |
| `--exit-after` | idle 5 s, nprogress 30 s, total off, speed off, speed-write off | |
| SO_SNDBUF / SO_RCVBUF requested | 8 MiB each | best effort |

---

## 2. Wire protocol (MUST)

### 2.1 Data frame (sender → receiver)

```
offset  size  field
0       32    piece_hash   (hash of the piece this block belongs to)
32      4     block_id     u32
36      4     data_len     u32   (<= segment)
40      4     crc32        u32   = crc32( bytes[0:40] ++ data[0:data_len] )   (zlib CRC-32, no padding bytes)
44      data_len  payload
```
- The Python sender always sends a full **slot** (44 + segment bytes): the rest after `data_len` is zero. The receiver accepts any datagram with `n >= 44 + data_len` and ignores trailing bytes. [FINDING] a Rust sender may send `44 + data_len` bytes only; with GSO every segment but the last must be equal size, so that is a later optimisation. First version: send full slots (parity).
- A datagram that starts with `CTRL` and parses as a valid control frame is control. If the CRC fails it falls through as data (a piece hash starting with `CTRL` has p = 2^-32).

### 2.2 Control frame

```
0   4  "CTRL"
4   1  op   (bit 0x80 = OP_ADDRESSED: a `to` block is present)
5   2  payload_len u16
7   n  payload
7+n 1+t  [only if 0x80]  to_len (1 byte, 3..255) + to bytes   (addr_to_wire form)
..  4  crc32 over everything before it
```
Parse rules (`parse_ctrl_ex`): length >= 11; magic; `end = 7 + payload_len`; `end <= n-4`. Without 0x80: `n == 11 + payload_len`. With 0x80: `to_len >= 3` and `end + 1 + to_len == n - 4`. CRC must match. The 0x80 flag is stripped from `op`.
Only NACK and MNCK carry `to` (protocol rev 2). The sender (Python) accepts a `to` on any frame but only checks it for NACK/MNCK.

### 2.3 Opcodes

| op | name | from | payload |
|---|---|---|---|
| 0x01 | ACK | receiver | 32 B piece hash (piece verified; sent on delivery, not on disk write) |
| 0x02 | NACK | receiver | 32 B: a piece hash (resend the whole piece) or one of the special strings (2.4) |
| 0x03 | DONE | receiver | empty (all pieces written; 3 sends 0.2 s apart; also re-sent) |
| 0x04 | DEATH | sender | empty (sender gives up; sent twice) |
| 0x05 | FORBIDDEN | receiver | empty (do not send me more / I reject your manifest) |
| 0x06 | PING | receiver | u32 seq |
| 0x07 | PONG | sender | the same 4 bytes |
| 0x08 | MNCK | receiver | N × 36 B: piece_hash(32) + block_id u32, N <= 32 per frame. Length must be a multiple of 36 (0 = valid, "alive" keepalive) |

### 2.4 Special 32-byte strings
`_nack_str(s)`: ASCII, truncated to 16 B, padded with `"01"` repeated to 16 B, then doubled to 32 B.

| name | 32 bytes |
|---|---|
| NACK_MANIFEST ("manifest") | `manifest01010101` ×2 |
| NACK_NEED ("need manifest") | `need manifest010` ×2 |
| NACK_FATAL ("ufixable issue") | `ufixable issue01` ×2 |
| MANIFEST_MAGIC (piece_hash of manifest chunks) | = NACK_MANIFEST |
| MANIFEST_MAGIC_UP (accepted alias) | `MANIFEST01010101` ×2 |

### 2.5 Address on the wire (`addr_to_wire`)
4 bytes (IPv4) or 16 bytes (IPv6) + u16 port. IPv4-mapped IPv6 is normalised to IPv4 and an IPv6 zone (`%eth0`) is dropped, so both ends compare the same bytes.

### 2.6 Geometry
```
cpp(chunks per piece) = ceil(piece_size / segment)
piece_len(pid)        = min(piece_size, size - pid*piece_size)
chunks_in_piece(pid)  = ceil(piece_len / segment)
block_id              = pid * cpp + chunk_index          (must stay < 2^32, else refuse)
chunk offset (stream) = pid*piece_size + ci*segment
chunk length          = min(segment, end_of_piece - offset)
```
The stream is the concatenation of the manifest's files in order (`offset` fields are contiguous).
Identical pieces have identical hashes: one hash can name several pids (sender: all pids are resent on NACK(hash); receiver: table T1 rows).

### 2.7 Piece hash
`blake2b(piece_bytes, key = manifest.salt, digest_size = 32)`. Manifest `salt` default `MANIFESTO`. Only `hash_alg == "blake2b"` is handled by the engine. `hash_mode` ("byte_stream" | "hash(hash)") only changes how `full_hash` is built, not the piece hashes. Anything else (`hash_alg`, embedded `hash_map`, `--support`) → udp.py uses the Python path.

### 2.8 Manifest as a fake piece (sender serves, receiver fetches)
- chunk `i` (1..N, N = ceil(len(raw)/segment)): data frame with `piece_hash = MANIFEST_MAGIC`, `block_id = i`, payload = `raw[(i-1)*seg : i*seg]`.
- terminator: `piece_hash = blake2b(raw, digest_size=32)` (**unkeyed**), `block_id = 0`, `data_len = 4`, payload = N as u32.
- `raw` = the manifest file bytes exactly as udp.py has them (msgpack). The engine must serve the same bytes, not re-encode.
- All sent with plain `send` (no GSO), sequentially.

---

## 3. Manifest (msgpack map)

Keys the engine needs: `files` (list of `{path, size, offset}`), `size`, `piece_size`, `piece_count`, `pieces` (bin, `piece_count*32` bytes), `salt` (bin), `hash_alg`. Others (`format_version`, `tool_version`, `sources`, `hash_mode`, `full_hash`, `hash_map`) are ignored by the engine.

Validation (`validate_manifest`) — MUST, because a received manifest is untrusted:
- `piece_size > 0`; `piece_count == ceil(size/piece_size)`; `len(pieces) == piece_count*32`.
- file offsets contiguous from 0; sizes sum to `size`; `size != 0`.
- decode bounds: bin/str/array lengths ≤ input length, map ≤ 4096 entries, no ext types.
Path safety (receiver; `_safe_rel`, `check_paths`): backslashes → `/`; reject NUL, leading `/`, a drive letter (`X:`), empty, any `..`; drop empty and `.` parts; the resolved path must stay inside the save root (symlinks resolved). Save root: if the first file path is `a/b` and the root's basename is `a`, the root becomes its parent (`_resolve_save_root`).
Sender locating files (`_resolve_send_paths`): try `root/path` for all files, else `root/path-without-first-component`; every file's size must equal the manifest size (else refuse: "source file changed").

---

## 4. Sender

### 4.1 Setup
- Resolve destination once. Family from `--dest` (`host:port`, `[v6]:port`).
- Socket bound to wildcard, OS-chosen port, SO_SNDBUF 8 MiB.
  - **connected** (default): `connect()`ed. Kernel filters replies by source; ICMP port-unreachable shows up as a send/recv error = "refused".
  - **reroute** (`--allow-reroute`): not connected; ICMP errors via IP_RECVERR error queue (Linux only). Frames are filtered by `to`/port (4.5). `local` = the address the OS would route from (probe socket `connect`, nothing sent).
- `batch = min(max(1, min(batch_size, 64)), MAX_UDP_PAYLOAD // slot)` (at the default segment, slot = 1244 and batch = 52, max_workers = 507). `max_workers = max(1, gso_limit // ((slot + 28 or 48) * batch))` (28 for v4, 48 for v6).
- GSO (Linux only): `sendmsg` with `UDP_SEGMENT = slot`. If it fails with EINVAL/ENOPROTOOPT/EOPNOTSUPP/EIO/EMSGSIZE: disable GSO permanently and send one datagram at a time. Other OSes: one datagram at a time. Retry send up to 500 × 1 ms on ENOBUFS/EAGAIN.
- Pacing (`--rate` bytes/s): per batch `next_t = max(next_t, now) + n*(slot+28)/rate`, sleep until `next_t`. [FINDING] it uses 28 also for IPv6.
- Total blocks = all blocks of pieces `< n_lim` (`--max-pieces`). `want` = number of **unique** piece hashes among them.

### 4.2 Threads
| thread | job |
|---|---|
| main | reads blocks in order, packs them into the GSO buffer, runs `service()` after each full batch, then the end-game loop |
| send workers | one per full batch (Python spawns a thread per batch, bounded by a semaphore of `max_workers`; the reader blocks when the cap is hit). FREE: a bounded worker pool with the same memory cap |
| listener | `select` 0.2 s, reads control frames, validates, handles, updates `last_rx` |
| timer | not a thread: checked in `service()` |

Shared state: resend min-heap + set (lock), `acked`, `given_up`, `retries`, `hi_block` (highest block *dispatched*), `hi_pending` (highest *packed*), `fatal`, `done_evt`, `wake` event.

### 4.3 Main pass
```
for each block (pid ascending, chunk ascending), up to max_pieces:
    stop if STOP or fatal
    read chunk (pread across file boundaries), pack into batch buffer
    hi_pending = block_id
    if the batch was flushed: service(final=False)
flush the last partial batch
if ack mode: loop { service(final=True); end-conditions; wake.wait(0.1) }
```
`flush` hands the buffer to a worker, then `hi_block = hi_pending`. When the batch containing the **last block of piece 0** is flushed, the silence timer starts (only in ack mode).

`service()` (in this order): (ack mode) serve manifest requests; drain up to 512 resend blocks into the packer; if final → flush; "no reply 5 s after first piece" warning (once); silence timer check; 1 s progress tick/event.

Resends: block ids come from a min-heap (lowest first), de-duplicated. `_enqueue(bid)` ignores ids `> hi_block` (the first pass will send them anyway).

### 4.4 Control handling (`_on_ctrl`)
Returns "counts as alive" (resets `last_rx`) unless stated.
- **ACK**(32 B): add hash to `acked`.
- **NACK**(32 B):
  - NACK_FATAL → fatal "receiver reported ufixable issue", exit 1.
  - NACK_MANIFEST / NACK_NEED → `mf_req = true`.
  - piece hash: if in `given_up` → **not alive**. Else `pids` = pids with that hash, `< max_pieces`, `pid*cpp <= hi_block`. If any: `retries[hash] += 1`, `nacks += 1`; if `retries > max_retries + 1` → give up the hash (warn, **not alive**); else enqueue every chunk of every such pid.
- **MNCK** (len % 36 == 0): per entry (hash, bid): hash is a manifest magic → if `1 <= bid <= N` add to `mf_chunks_req`, alive. Else if hash in `given_up` skip. Else alive; if `pid = bid // cpp < max_pieces` and `piece_hash(pid) == hash` → enqueue `bid`. Result alive = any entry counted, or the payload is empty.
- **DONE**: `done_evt`. **FORBIDDEN**: fatal, exit 1 (no DEATH sent). **PING**(4 B): send PONG with the same 4 bytes.

Manifest serving (`_serve_manifest`): on `mf_req` and ≥ 0.5 s since the last serving → all chunks 1..N then the terminator. Else if `mf_chunks_req` non-empty → only those chunks. Counted as `manifest_chunks`.

### 4.5 Frame acceptance
Connected mode: accept all (kernel already filtered). Reroute mode:
- NACK/MNCK with `to`: `to` must equal this socket's own `local` address (wire form). Without `to`: must come from `dest` IP and port.
- every other op: source **port** must equal the dest port, any IP.
- failures count as `foreign`. A new foreign-but-accepted source IP logs one note.

### 4.6 Ending
- Silence timer: if `timer_on` and no valid frame for `--timer` (30 s) → fatal "no ACK/NACK/DONE …", exit 1, send DEATH twice.
- ICMP refused (connected: `ConnectionRefused/Reset` on send/recv; reroute: error queue) → fatal "receiver refused", exit 1, DEATH twice.
- End loop breaks when: `done_evt`; or all hashes are ACKed or given up and the resend queue is empty with at least one given up; or `acked >= want` for longer than `--done-grace` (then `done_by_acks`).
- On exit: join in-flight workers (5 s each) first, so DEATH is the last frame; on STOP and not done → send DEATH once.
- `--no-ack`: no listener, no timer, no manifest serving, no recovery, exits 0 after sending.
- Exit code: fatal → its code (1); STOP → `128 + signum`; given-up pieces and not done → 1; no-ack / DONE / done_by_acks → 0; otherwise 1.

---

## 5. Receiver

### 5.1 Setup
- UDP socket (v4/v6 from `--listen`; a bare number = `0.0.0.0:PORT`; port 0 = OS picks), SO_REUSEADDR, SO_RCVBUF 8 MiB (note the real size; warn if < 4 MiB), receive timeout 0.2 s. Replies leave from this same socket.
- **Slots** (`--sourceid`, `--manisource MANIFEST ROOT`, `--save-path`): a slot is filled by a prebound manifest or by manifest fetch. No slot declared and no manifest → one slot `default`. With several deferred slots, each saves under `save-path/LABEL`.
- **Source** (one per registered manifest): pieces, files, `tab4` (written flags), `inflight` (partial piece buffers), `peers`, `last_peer`, retry state (`outstanding`, `parked`, `failed`), timestamps. Registration creates every output file at its final size (non-destructive: existing files are only truncated/extended to size) and refuses two sources claiming the same real path.
- Tables: **T1** hash → one `(source, pid)` or a list; **T2** slots; **T3** (shared hashes only) hash → `{(src, pid): {peer addrs}}`; **T4** = `tab4`, a byte per piece.
- `max_alive = max(1, min(max_inflight, recv_limit // (max_cpp * segment)))` = how many partial pieces may exist at once.

### 5.2 Threads
| thread | job |
|---|---|
| recv | `recvfrom` into one 64 KiB buffer; parse control (→ `_on_ctrl`) or data (→ `_on_data`); never dies |
| verify workers × `--verify-workers` (default: CPU count) | take a completed piece buffer: verify → write to disk → mark → queue an ACK/NACK result |
| supervisor (main) | drains results (sends ACK/NACK), runs the per-source tick, fetch tick, exit checks, 1 s progress |

Locks: `lock` (inflight/alive counters), `t1_lock` (register/prune), per-file locks on writes, stats lock. FREE: any equivalent scheme.

### 5.3 Data path, in this order (`_on_data`)
1. `datagrams++`.
2. Source address in `dead_addrs` (it sent DEATH): drop, `after_death++`, warn at most once per 5 s per address.
3. Address in `forbid_addrs`: drop silently.
4. `n < 44` → `bad_frame`.
5. `data_len > segment` or `44 + data_len > n` → `bad_len`, `note_bad(addr)`.
6. CRC mismatch → `crc_fail` (not counted as bad address).
7. `last_rx = now`; first datagram sets `got_first`.
8. T1 lookup by hash:
   - miss → 5.5.
   - one row: `block_id` must be in `[pid*cpp, (pid+1)*cpp)` else `bad_index` + `note_bad`.
   - several rows: filter by block range; none → `bad_index`; several → prefer the sources this peer is already bound to; accept for every remaining row.

`note_bad(addr)`: per-address counter (cleared when > 4096 entries and a new one arrives). At **256** and the address was never `good` and not yet forbidden → put into `forbid_addrs`; the supervisor sends FORBIDDEN ×3.

### 5.4 Accept (`_accept`)
1. `pid >= target` → `bad_index`. `ci >= nb` → `bad_index` + note. `data_len != min(seg, piece_len - ci*seg)` → `bad_len` + note.
2. `good_addrs.add(addr)`. `touch(source, addr)`: first contact binds the peer to the source (`peer_bound` event, `slot.ip` set once), sets `last_peer`, `last_act`; revives a dead source; clears `terminal`; marks `redone` if already all written.
3. Gap estimator: if the source had data before and `now - last_req_t > reply_window`, `gap = now - last_data_t; gap_peak = max(gap, gap_peak * 0.995)`. (`reply_window = max(0.05, min(0.5, 0.5 * max(stall, mnck_interval)))`.) Then `last_data_t = now`.
4. Piece already written → `dup_blocks++`, re-ACK at most once per second per piece (cleared at 50 000 entries). T3 says this peer already delivered this chunk → duplicate.
5. Under the lock: no buffer yet → if `alive >= max_alive` → `dropped++`, `last_drop_t = now`, drop; else allocate a buffer of `nb * segment` bytes, `alive++`. Chunk already in the buffer → duplicate. Else copy the payload at `ci*segment`, record the arrival.
6. New information: `last_progress = src.last_info_t = now`. If the piece has an outstanding request, its attempt count restarts at 1; if parked, it returns to active. `accepted++`, `max_seen = max(max_seen, block)`.
7. Buffer complete (`arrivals == nb`) → removed from `inflight`, queued to the verify workers.

### 5.5 Table-1 miss (`_miss`)
In order:
1. hash is a manifest magic → manifest chunk (5.6).
2. a fetch is in progress for this address with chunks, `block_id == 0` and `data_len` 0 or 4 → terminator candidate (`term_hash`, `total_n` from the payload) → try to assemble.
3. `_resolve_pruned`: the piece was already written and pruned from T1. Look in T3 then in each source's own piece table (`pid = block // cpp`, hash equal, `tab4` set). Found → `touch`, `dup_blocks++`, re-ACK. (Without this a sender reconnecting after pruning would trigger a manifest fetch.)
4. else `unknown_hash++`. If the peer is already bound, or no free slot exists → `note_bad`, drop.
5. unbound peer: rate-limited **manifest request** (fetch state machine, 5.6).

### 5.6 Manifest fetch (receiver side)
Per unbound peer a `Fetch` record (max 64). Phases: `polite → hard → forbidden`, or `rejected`.
- unknown hash from an unbound peer, no more than once per 1 s and 2 s after the last manifest chunk → NACK(NACK_MANIFEST). `first_req` recorded.
- `polite` for `--start-timeout` (60 s) after `first_req`, then → `hard`: NACK(NACK_NEED).
- in `hard`/`forbidden`: unknown-hash datagrams get FORBIDDEN at most once per second (after 1 s of grace if data was already in flight); a peer that ignores FORBIDDEN for > 2 s → `fatal_all`.
- chunks: `1 <= block_id <= 2^22`; need a free slot; the peer must not be bound already; total bytes capped by `--max-manifest` (over → `rejected`, FORBIDDEN). New chunk → `last_progress`.
- fetch tick (supervisor): while chunks arrive and some are missing, after ≥ 1 s of silence (and ≥ 1 s since the last request) send MNCK for the missing chunk ids with `piece_hash = MANIFEST_MAGIC` (≤ 32 per frame, ≤ 256 ids per tick). If all chunks are there but no terminator for ≥ 3 s → NACK again. Silent sender (nothing for ≥ 2 s) → NACK again (`NACK_NEED` if hard/forbidden).
- assemble when chunks `1..N` are all present (`N = total_n` or the highest id seen) and the terminator hash is known: `blake2b-256(raw) == term_hash` else drop everything, phase `hard`, NACK(NACK_NEED). Then parse + validate + register into a free slot (failure → `rejected`, FORBIDDEN). Success: bind the peer, `manifests_fetched++`, optionally save the raw manifest (`--save-manifest`, `.1`, `.2` …), `manifest_fetched` event.

### 5.7 Verify and deliver (`_deliver`)
One delivery = one buffer.
1. `verify`: `blake2b(piece_bytes, key=salt, 32) == pieces[pid*32 : pid*32+32]`.
2. Mismatch → `alive--`, `pieces_bad++`, result `bad`.
3. OK → for every target `(source, pid)`: with `--reuse-buffer` (default) all T1 rows with the same hash that still need it and have the same piece length; otherwise just the delivering one. For each: write the piece at `pid*piece_size` (split across files), `tab4.add` (atomic; if another worker won, skip), clear retry state, prune from T1, mark T3, set `done_at` when the source is complete, drop any stray buffer for that pid, `fanout_writes++` for the extra targets.
4. `alive--` once, update stats (`bytes_written`, `unique_bytes`, `pieces_ok`), `last_progress = now`.
5. result `ok` → the supervisor sends **ACK(hash)** to `source.last_peer` (ACK on delivery, not on write). Result `bad` → `bad_verify[pid]++`; above `max_retries` → piece `failed` ("source changed since the manifest?"); otherwise NACK(hash).
A verify/IO exception sets `fatal` (receiver ends, NACK_FATAL ×3 to every peer).

### 5.8 Supervisor tick order (`run`)
```
loop:
    drain results (send ACK/NACK)                      # waits up to 0.05 s
    STOP -> reason "signal"
    fatal / fatal_all -> NACK_FATAL x3 to all peers, end
    forbid_q -> FORBIDDEN x3 per address
    forbid_addrs and no source got data -> reason "data does not match any loaded manifest ..."
    fetch_tick
    per source: tick_source
    retire completed sources (--delete-completed-sources)
    sample speeds
    check_exit
    progress (1 s)
```

### 5.9 `tick_source`
1. **Complete** (every piece written or failed):
   - all written: first time → `source_done` event, burst of **DONE ×3** to every bound peer, 0.2 s apart. Afterwards, if a peer sends anything again (`redone`), DONE again, at most every 0.25 s.
   - some failed: `source_gave_up` event + error; **NACK_FATAL ×3**, 0.2 s apart.
2. **Terminal** (every bound peer sent DEATH): release buffers, `source_terminal` event.
3. **Liveness** (`--source-timeout` T): quiet > T/3 and > T/3 since the last PING → PING(seq); `--ping-interval continuous:DUR` pings every DUR instead. quiet > T → `dead`: buffers released, `source_dead` event; recovery runs 5× slower. Any data revives (`source_revived`); a PONG counts as activity.
4. **Recovery** (5.10).

### 5.10 Loss recovery (`_recovery`, `_request`, `_last_mile`) — the heart; MUST match in timing terms
Constants: `cooldown = max(stall, mnck_interval) × (5 if dead)`; `quiet_after = max(stall, 2.5 × gap_peak)`.
Per-piece state: `untouched → active (outstanding: [last_sent, attempts]) → parked → (last mile) → failed`; `written` is terminal and always wins.

Per tick, if the source has a `last_peer`:
1. `last_mile` returns true → flush pending MNCK (forced), done for this tick.
2. For every partial buffer idle ≥ `quiet_after` → `request`.
3. Flush pending MNCK if `len(pending) >= x` or `now - last_mnck >= mnck_interval × mult` (`x = min(512, max(32, cpp // 64))` for `auto`).
4. Zero-arrival pieces: `stalled = now - last_data_t > quiet_after`. The scan range ends at `target` if stalled, else at `max_seen_pid - max(2, reorder_window // cpp)`. `low` = first unwritten piece. Scan is bounded and rotating (≤ 4096 pieces per tick, stop after 256 requests or `pending > 8192`). Flow control: `room = max_alive - alive - (outstanding pieces without a buffer)`; first requests only while `room > 0`.
5. Stalled and `pending` non-empty → forced MNCK flush.

`request(pid)`:
- written/failed/parked → nothing.
- not yet outstanding: first request only if buffered or `room_ok`; becomes `[now, 1]`.
- outstanding: needs `now - last_sent >= cooldown`; a buffer-less piece is not re-requested while the source delivered within `quiet_after` or this receiver dropped within `quiet_after`; at `attempts >= max_retries` → **parked**; else `attempts++`.
- what is sent (`_send_request`): a partially received piece → append its missing block ids to `pending` (MNCK); a piece without arrivals → `NACK(hash)` if the hash has exactly one row (`hole_reqs++`), else all its block ids to `pending`.
MNCK frames carry ≤ 32 entries of `hash(pid of block) + block_id`; `last_req_t` updates on every flush.

`last_mile`: once nothing is untouched or active (`written + parked + failed >= target`) and some are parked → every parked piece becomes active with `attempts = max_retries` and gets one final request; `last_mile` event. While it runs, if `max(lastmile_t, last_info_t) + quiet_after` passes with nothing new → all remaining pieces are `failed`, `source_failed` event.

### 5.11 Exit (`_check_exit`) and result
Checked in this order:
1. all sources complete and every DONE/NACK_FATAL burst finished: if any piece failed → reason "pieces failed…"; elif `--auto-exit` → "done".
2. all sources are `complete` or `terminal` and not all complete → "sender gave up (DEATH)".
3. `--exit-after total:` elapsed.
4. nothing received yet: `--start-timeout` (60 s) → "nothing received …".
5. `idle:` no datagram of any kind for N s (only after the first datagram).
6. all complete → keep lingering (until idle fires) unless `--auto-exit`.
7. `nprogress:` nothing *new* learned (new piece, new block, manifest chunk; duplicates and control frames do not count).
8. `speed:` unique delivered bytes/s below RATE over WINDOW; `speed-write:` the same for bytes written (1 s samples; needs ≥ 90 % of the window).
End: halt recv; wait ≤ 3 s for the verify queue; stop workers; close.
**Exit code 0 only if** a source was registered, all pieces written, no fatal. Otherwise 1.

---

## 6. Process interface (udp.py as it is today, MUST stay compatible with the daemon)

The daemon starts:
- receiver: `udp.py --send=false --listen PORT --save-path DIR --emit=progress --start-timeout 60s --auto-exit --exit-after nprogress:30s --source-timeout 30s`, waits up to `SUBPROC_START_TIMEOUT` (15 s, so udp.py plus engine start-up must stay well below that) for a stdout line `listening <ip>:<port>` and uses the port.
- sender: `udp.py --send=true --source PATHS… --root DIR --dest IP:PORT --timer 30s --done-grace 5s`; exit 0 = the receiver acknowledged everything; otherwise the last stderr lines go into the daemon log.
Exit codes: 0 ok, 1 failure, 2 usage error, `128 + signal` when stopped.
`--emit`: `events` = JSON lines on stdout (`{"ev": name, "t": unix_seconds, …}`); `progress` = one-line ticker on stderr (every second; a plain line per tick if not a TTY) plus the `listening` line on stdout (not printed in `events` mode, where `start` carries it); `none` = errors only. Errors always go to stderr.
Event names: `start`, `progress`, `summary`, `error`, `peer_bound`, `manifest_fetched`, `source_done`, `source_gave_up`, `source_failed`, `last_mile`, `source_dead`, `source_revived`, `source_terminal`, `source_retired`.
Counters in `summary` (receiver): `datagrams, crc_fail, bad_frame, bad_len, bad_index, unknown_hash, dropped, dup_blocks, accepted, pieces_ok, pieces_bad, bytes_written, fanout_writes, acks, nacks, mncks, mnck_blocks, hole_reqs, manifests_fetched, pings, after_death, parked, unique_bytes, elapsed_s, MBps, sources, failed, piece_states, pieces_done, t1_rows, t3_hashes, exit_reason`. Sender: `blocks_sent, gso_batches, resent, nacks, mnck_blocks, send_err, foreign, peak_workers, wire_bytes, elapsed_s, wire_MBps, done, done_by_acks`.

---

## 7. Engine contract udp.py ↔ Rust  **[PROPOSAL — needs your decision]**

**Launch.** `udp.py` resolves everything, then runs `udp-engine-<target>` (next to udp.py) with flags named and behaving exactly like udp.py's, but only the resolved ones:
- sender: `--mode send --manifest FILE --root DIR --dest H:P --segment-size --rate --adapt --loss-tolerance --start-rate --batch-size --gso-limit --timer --done-grace --max-retries --max-pieces --allow-reroute --no-ack`
- receiver: `--mode recv --listen … --save-path … [--sourceid/--manisource …] --segment-size --max-retries --max-pieces --start-timeout --auto-exit --exit-after … --source-timeout --ping-interval --stall --mnck-blocks --mnck-interval --reorder-window --max-inflight --recv-limit --verify-workers --reuse-buffer --max-manifest --delete-completed-sources --save-manifest FILE`
- `--debug` / `-x` forwarded.
- The manifest is always a **file** (udp.py builds or loads it, or the engine writes the fetched one with `--save-manifest`), so udp.py can verify it afterwards.

**Output.** The engine always emits JSON events on stdout (same names as §6, plus a `listening` event with the bound address). udp.py turns them into whatever `--emit` asked for (`progress` ticker, the `listening` line, `events` passthrough). Engine stderr = errors and debug lines, relayed verbatim.

**Lifetime.** udp.py keeps the engine's stdin pipe open. The engine exits when stdin hits EOF (works the same on Windows and POSIX, so a killed udp.py never leaves an orphan). SIGTERM/Ctrl-Break also stop it like `STOP`.

**Exit codes.** Same as Python (§6).

**Selection** — Rust is used only if all hold, otherwise the Python path runs unchanged:
1. an engine binary exists for this OS/arch next to udp.py;
2. `engine --protocol` reports the same protocol number as udp.py (guards against a stale binary);
3. `hash_alg == "blake2b"`, no `hash_map`, no `--support`, no `--trust-embedded-map`;
4. no unsupported flag (the deferred ones);
5. (receiver) feature tier supported (see Q1).

**Optional abilities.** `--protocol` also reports `features`. `"discard"`: the receiver accepts `--save-path @discard` (pieces are hash-checked in RAM, nothing is created or written, no final re-read, summary `bytes_written` = 0 when every source discards). An engine without it is refused with an error, not replaced by Python.
If the engine fails **before** the transfer starts (cannot launch, bad protocol number, bad args) → fall back to Python. A crash mid-transfer is treated like a udp.py crash today (the daemon's next tick retries).

**Final verification (decided).** Both sides re-verify the same data in full against the manifest's `full_hash`: first the engine (`--verify-final`, after the last piece is written, reading the files from disk), then udp.py after the engine exits 0 (`manifest.py --manisource MANIFEST ROOT` already does exactly this: it re-hashes ROOT and compares pieces and `full_hash`). `full_hash` (manifest.py `hash_stream`): hash object = `hash_alg` keyed with `salt`, `digest_size = 64` (FULL_HASH_SIZE).
- `hash_mode == "byte_stream"`: the hash is fed the file bytes of all pieces in order (the whole stream).
- `hash_mode == "hash(hash)"`: the hash is fed the `pieces` blob (all piece hashes concatenated).
- `piece_count == 0`: hash of empty input.
The engine supports blake2b only (§2.7), so this is `blake2b(key=salt, digest_size=64)`. **[FINDING]** udp.py does **not** do a whole-file verification today; pieces are only verified in memory before writing. Both passes are new work. A mismatch must give a failing exit code and an `error` event (`full_hash MISMATCH`).

**Per-source completion signal [IMPLEMENTED in udp.py 2026-11-22].** As soon as a source has all pieces written (each piece already hash-verified) and its files are closed, the receiver prints one stdout line, tab separated: `done<TAB>LABEL<TAB>SAVE_ROOT`; a source that gave up prints `failed<TAB>LABEL<TAB>COUNT`. Both appear in `progress` and `none` mode (like `listening`); in `events` mode the `source_done` / `source_gave_up` events carry the same (now with `save_root`). The files are closed first (an open handle blocks rename/delete on Windows). With the Rust engine the line appears only after the final verification (`--verify-final`, section 13). The daemon reads these lines since 2026-11-24 (section 13); it still waits for the process to exit, which happens as soon as `--expect-sources` sources are done.

**Automatic slots [IMPLEMENTED].** `--max-sources N` makes up to N slots in total (explicit `--sourceid` slots count). An automatic slot is named by the sender's IP when its manifest arrives (characters a path cannot hold become `_`, duplicates get `-2`, `-3`), and saves under `SAVE_PATH/NAME` (directly under `SAVE_PATH` when there is only one slot). `--expect-sources N`: with `--auto-exit` the receiver ends only when N sources are done; with fewer it ends by the idle/nprogress rules with exit 1 and the message `K of N expected sources finished`. Default 0 keeps the old rule (exit when every source seen is done). The daemon now passes both flags, N = number of peers it just sent work orders to. Open: bind a slot to an expected sender (`--sourceid LABEL@IP`)? Slots are filled in arrival order, so an explicit label does not identify the peer; binding by IP breaks for multi-homed peers (LAN vs Tailscale address) unless the daemon passes the address it verified.

**Daemon note [FINDING, tested].** The daemon starts the receiver with no `--sourceid`, i.e. one slot (`default`), but sends work orders to several peers at once. I ran one such receiver against two senders with different files: the first sender's manifest took the only slot and finished; the second got FORBIDDEN and exited 1 ("receiver refused further data"). The receiver then ended with `exit_reason: done`, as if nothing was missing. The same test with `--sourceid pa --sourceid pb` delivered both files byte-identical. So the multi-source receiver works; the daemon just does not use it yet. Fix options (decide with the udp.py update): (a) the daemon passes one `--sourceid` per expected sender, or (b) udp.py gets automatic slots (e.g. `--max-sources N`, labels from the peer address). Either way `--auto-exit` must wait for the expected number of sources, otherwise it can exit after the first source completes.

---

## 8. Where Python is slow today **[FINDING]** (these are the FREE optimisations)

0. **Measured, then fixed in udp.py (2026-11-22, loopback, 100 MB, one file, same machine).** The default `--max-inflight 64` capped partial pieces in RAM. A sender faster than the receiver filled all 64 buffers, then 27,885 datagrams were dropped and recovery ran at about 64 pieces per request round. Result: **30.1 s** (about 3.3 MB/s). With `--max-inflight 1024`: **7.1 s**, 0 drops. The default is now 0 (only `--recv-limit` bounds it), 100 MB in **7.3–8.0 s**, 0 drops. Remaining NACKs (about 300) are kernel socket-buffer loss. The Rust engine must use the same rule (buffers bounded by memory, not by a count of 64). Item 1 below (file reopening) is fixed too, but was not the main cause on Linux; it is expected to matter more on Windows, **not yet measured there**.

1. `Source.write_at` did `open(path, "r+b")`, `seek`, `write`, `close` for **every piece**. **Fixed in udp.py** (`FileCache`): files stay open; `os.pwrite` where it exists, seek+write under a per-file lock elsewhere; at most `--open-files` (64) open, least recently used closed first, never one in use; a failed write drops the handle and retries once; a source's files are closed when it completes and everything at exit. Tested: 300-file tree with `--open-files 8`, 8 threads × 20 files with both write paths (no corrupt segment), a deliberately stale handle (recovered). The Rust engine copies this design (positional writes, bounded handle set).
2. One Python recv thread does a syscall + CRC + dict lookups + slicing per 1.2 KB datagram, fighting the GIL with the verify workers. → `recvmmsg` (Linux/Android), a dedicated drain thread, zero-copy parsing; Windows: `WSARecvMsg`, optionally URO.
3. A new `bytearray(nb*segment)` per piece and a copy of every payload into it. → pooled buffers, reading straight into place.
4. The sender spawns a thread per GSO batch; sends are single-threaded per batch. → a worker pool. Windows has no GSO: one syscall per datagram. USO (`UDP_SEND_MSG_SIZE`, Windows 10 2004+/11) is the Windows equivalent (the "Windows USO" item in your deferred list).
5. CRC32 and blake2b per piece in Python call into C, but per-datagram call overhead dominates for CRC.
6. No flow control: unpaced, a fast sender overruns a slow receiver; the drops become NACK/MNCK recovery traffic, which makes the receiver slower still. This is protocol behaviour (MUST stay compatible); `--rate` is the only brake.
7. Windows: a UDP socket gets `WSAECONNRESET` after an ICMP error. Python ignores `OSError` in the recv loop. The Rust receiver must disable it (`SIO_UDP_CONNRESET`) or ignore it the same way.

---

## 9. Test plan **[PROPOSAL]**

1. **Golden vectors**: a Python script writes data frames, every control frame (with and without `to`), manifest chunks and terminator, and the NACK strings to files; the Rust crate must decode and re-encode them bit-exactly.
2. **Interop matrix** in CI: Python↔Python, Rust↔Python, Python↔Rust, Rust↔Rust, each with a small and a multi-file tree, shared (identical) pieces, an empty tail piece, IPv4 and IPv6.
3. **Lossy relay** (portable, runs on Windows runners too): a small UDP proxy script that drops, duplicates and reorders datagrams at set rates. Exercises NACK, MNCK, parking, last mile, `reorder_window`.
4. **Behaviour cases**: no receiver (ICMP refused), sender killed mid-run (DEATH / silence timer), receiver killed, wrong `--segment-size` (FORBIDDEN path), bad manifest, source file changed after the manifest, `--allow-reroute` with a second address, files > 4 GiB, a 32-bit build.
5. **Timing parity**: record event timestamps from Python runs and compare to Rust runs for the same loss script (request spacing, last-mile timing).

---

## 10. Open questions for you

1. **Feature tiers.** The daemon only uses one slot and `--auto-exit`. The receiver also supports several sources, `--reuse-buffer` fan-out, `--delete-completed-sources`, T3, etc. Do you want all of it in the first Rust version, or start with the daemon's tier (single source, fetch or `--manisource`) and let anything else fall back to Python until it is ported? The spec above covers all of it either way.
2. **Datagram size.** Keep full-slot datagrams (parity) in version 1, optimise later?
3. **Thread model.** Plain OS threads (matches Python, simple, fine for 4–8 cores) rather than an async runtime. Agree?
4. ~~Verification~~ decided: full_hash, Rust then Python (§7).
5. **Targets.** aarch64 and x86_64 for Android/Linux/Windows, plus 32-bit x86 (Windows/Linux). 32-bit limits per-process RAM: `recv_limit` and `gso_limit` defaults are fine, but anything above ~2 GiB buffers must be refused there. Is 32-bit x86 really needed?
6. **Android.** GSO depends on the phone's kernel; the fallback path (one datagram per call) must be as good as it can be. Termux runs as a normal Linux process, so I assume `recvmmsg` is available.

---

## 11. Rust implementation notes **[PROPOSAL]**
- Crates: `blake2` (keyed, 32-byte output), `crc32fast`, `rmpv` or `rmp` (manifest decode with bounds), `socket2` (+ `libc` for GSO/`recvmmsg`, `windows-sys` for WSA calls), `serde_json` for events. No async runtime.
- Modules mirror this spec: `wire` (frames), `manifest`, `geometry`, `sender` (planner, reader, tx, listener, service), `receiver` (tables, recv, accept, deliver, recovery, fetch, exit), `events`, `main` (args, stdin watchdog).
- Build: one crate, a CI matrix per target; the release job uploads the binaries and a `SHA256SUMS` file. How the binary reaches a device is the later GitHub Actions discussion.

---

## 12. Status 2026-11-23 **[IMPLEMENTED, Linux x86_64 tested only]**

Layout: `UDP_Rust/` (crate `udp-engine`: `wire`, `msgpack`, `manifest`, `util`, `events`, `sender`, `receiver/{mod,state,worker,files}`), `tests/gen_golden.py` (vectors from udp.py/manifest.py, checked bit-exact by `cargo test`), `tests/smoke.py` (udp.py ↔ udp.py loopback), `.github/workflows/udp-engine.yml`.

udp.py side (section 7 contract): `--engine auto|rust|python`, `--engine-path` / env `UDP_MANIFEST_ENGINE` (old name `RSYS_UDP_ENGINE` still honoured), `--bin get|compile` + `--bin-from` (install and exit), selection rules, `--protocol` check, event relay (`listening` line, ticker, `done`/`failed` lines, `--emit=events`), pre-start fallback to Python, in-process full re-verification (`_tree_verify`: every piece hash + `full_hash`, read back from disk) **before** the `done` line. The engine runs with `--verify-final` first (its own full-hash pass before DONE), so both sides verify the same data.

Measured (loopback, 100 MB, same machine): Rust↔Rust paced `--rate 60M` 2.2 s, 0 NACKs; Python sender → Rust receiver 2.2 s; Python↔Python unpaced 6.0 s. Unpaced Rust sender on loopback ≈ 10 s: it outruns the receiver socket buffer (a real link caps it). 20 MB through a lossy relay (3 % loss, 2 % dup, 5 % reorder): Rust↔Rust 7.7 s, Rust→Python 8.4 s, Python→Rust 7.1 s, all byte-identical.
Failure modes checked with the engine: wrong `--segment-size` (FORBIDDEN, exit 1), no receiver (refused, exit 1), receiver killed (exit 1), sender killed (receiver: "sender gave up (DEATH)", exit 1), manifest path escape (rejected, nothing written), SIGTERM to udp.py (engine stops via stdin EOF, no orphan).

**Deviation from udp.py (needs your OK, already built):** the Rust **sender** waits after its first batch until the receiver ACKs a piece or asks about one (max 2.5 s), serves the manifest meanwhile and sends the first batch again. udp.py's sender does not wait (it only warns after 5 s). Without this a fast sender finishes its first pass before a receiver that fetches the manifest can accept a block, and recovery by per-piece NACK took 28–48 s. Wire unchanged. `--no-start-wait` turns it off.
**Not verified:** Windows, 32-bit and musl builds, Android (CI will show; I could not install other targets here). A fetched manifest with a custom hash cannot fall back after the engine started (selection happens before the manifest arrives); the engine rejects it with an error.
**[FINDING, corrected in section 13]** Empty files did not arrive. The receivers were not the cause: `manifest.py` dropped 0-byte files when it walked a directory.
**[FINDING]** `--bin get` uses `releases/latest`: any other release in the repo that is newer takes over "latest".

## 13. Status 2026-11-24 **[BUILT, CI green, tested on real hardware]**

**CI / release.** `udp-engine.yml` lives on `main` only (GitHub needs it there for the Run workflow button), trigger `workflow_dispatch`, always checks out and releases `Node_Net`. Build 4: all 7 targets (linux x86_64, x86, arm, aarch64 as static musl; windows x86_64, x86, aarch64) plus the release job passed. Fixes that got it there: `recvmmsg` flags typed `as _` (musl takes `c_uint`, glibc `c_int`), path comparison in `golden::paths_and_units` made separator-neutral, golden vectors committed so `cargo test` needs no Python. `UDP_Rust/README.md` says where the binary ends up.
**`--bin get` on a private repo.** Anonymous download first. On 401/403/404 it retries through the GitHub API with a token found on the machine, in this order: env `GH_TOKEN`/`GITHUB_TOKEN`, `gh auth token`, git's credential helper for https://github.com. An ssh remote has no token, so it needs one of the first two. The token goes only to `api.github.com` (the asset redirect to the storage host gets none). SHA-256 check unchanged. Tested against a mock only.
**Real-network test.** 2.5 GB (1500 pieces), Termux on Android aarch64 (static musl binary) to a Windows x86_64 receiver over Wi-Fi, other devices on the network:

| sender → receiver | sender time | wire MB/s | resent blocks |
|---|---|---|---|
| Python → Python | 184.8 s | 14.6 | 32,205 |
| Rust → Rust | 147.3 s | 18.0 | 6,173 (mostly 4 NACKs) |
| Python → Rust | 229.7 s | 11.5 | 926 |
| Rust → Python | 134.2 s | 19.8 | 9,988 |

Resends follow the **receiver** (Rust receiver about 1k, Python receiver 10k–32k, mostly real loss: 2.114M sent, 2.085M seen in the Python case). Speed follows the **sender** (Rust senders 18–20 MB/s). Why the Python receiver misses more datagrams is not found. One run per row, shared Wi-Fi.
**`--verify-final full|engine|off`** (receiver, engine path). `full` (default): the engine re-reads everything before it sends DONE, then udp.py re-reads again (measured about 20 s on 2.5 GB). `engine`: only the engine pass. `off`: per-piece hashes only, like the Python receiver.
**DONE.** The receiver sends OP_DONE three times, 0.2 s apart, to every peer once all pieces are written and verified. It is unacknowledged. The sender reports `done_by_acks: false` when DONE ended the run; if every piece is ACKed but DONE is lost it finishes after `--done-grace`.
**Empty files.** `manifest.py` now lists 0-byte files when it walks a directory (explicit file arguments always did). Both receivers already created them (`precreate`). Smoke test no longer skips them and passes for all four engine pairs. A manifest whose files are all empty is still refused (total size 0).
**Daemon reads the receiver's verdicts.** `Daemon_Node.py` collects udp.py's `done<TAB>label<TAB>save_root` and `failed<TAB>label<TAB>n` lines. After the receiver exits it absorbs only files under a `done` root; files of a failed or unfinished source (killed receiver, failed pieces) are logged and discarded. Before this it absorbed everything left in the folder.
**Open.** Python sender start-wait (declined, not needed). Cause of the Python receiver's loss. Fetched manifest with a custom hash cannot fall back after the engine started. `releases/latest` can be taken over by another release (only this workflow releases now). Android and Windows ran the engine; the x86 and arm builds compile in CI but were not run.
