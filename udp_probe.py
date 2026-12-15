#!/usr/bin/env python3
"""udp_probe.py - find WHERE datagrams die between a sender and a receiver. Standard library only.

No files, no hashing, no ACKs: numbered datagrams are sent in a chosen pattern, and each run reports, from both
hosts' kernel counters, which layer lost them. Use it to test one cause at a time (rate, burst size, GSO, send buffer).

  receiver (PC):     python3 udp_probe.py recv --port 9100
  sender (phone):    python3 udp_probe.py send 192.168.0.172:9100 --matrix
                     python3 udp_probe.py send 192.168.0.172:9100 --rate 8 --burst 52 --sndbuf 8

--rate is MiB/s of wire bytes (header included), --burst is datagrams written back to back (>1 uses one GSO sendmsg
when the kernel allows it), --sndbuf is the SO_SNDBUF request in MiB (0 = OS default; the Python engine asks 8).
--matrix runs rates x burst {1,52} x sndbuf {default, 8 MiB}, 8 s each, so one command answers "rate, burst or buffer?".
"""
import argparse
import json
import socket
import struct
import sys
import time

HDR = struct.Struct("!4sHHII")          # magic, run id, flag (0 data / 1 end), seq, pad
MAGIC = b"PRB1"
UDP_SEGMENT = 103                       # <linux/udp.h>
MAX_BURST = 52                          # 52 x 1244 B is the largest GSO batch that fits one 64 KiB datagram


def snap():
    """Kernel counters that can explain a loss: UDP socket errors and per-interface packet/drop totals."""
    out = {}
    try:
        rows = [l.split() for l in open("/proc/net/snmp") if l.startswith("Udp:")]
        out.update({"u_" + k: int(v) for k, v in zip(rows[0][1:], rows[1][1:])})
    except Exception:
        pass
    try:
        t = dict.fromkeys(("rx_pk", "rx_err", "rx_drop", "tx_pk", "tx_err", "tx_drop"), 0)
        for line in list(open("/proc/net/dev"))[2:]:
            name, v = line.split(":")
            if name.strip() == "lo":
                continue
            v = [int(x) for x in v.split()]
            for k, i in (("rx_pk", 1), ("rx_err", 2), ("rx_drop", 3), ("tx_pk", 9), ("tx_err", 10), ("tx_drop", 11)):
                t[k] += v[i]
        out.update(t)
    except Exception:
        pass
    return out


def delta(a, b):
    return {k: b[k] - a[k] for k in a if k in b}


def send_run(a, run, host, port, rate, burst, sndbuf):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if sndbuf:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, int(sndbuf * 1048576))
    got_buf = s.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF)
    s.connect((host, port))
    size, burst = a.size, max(1, min(burst, MAX_BURST))
    gso = burst > 1 and not a.no_gso
    buf = bytearray(size * burst)
    mv = memoryview(buf)
    per = burst * (size + 28) / (rate * 1048576)
    before, t0, seq, errs = snap(), time.perf_counter(), 0, 0
    nxt, end = t0, t0 + a.secs
    while True:
        now = time.perf_counter()
        if now >= end:
            break
        if nxt > now:
            if nxt - now > 0.002:
                time.sleep(nxt - now - 0.001)
            while time.perf_counter() < nxt:
                pass
        else:
            nxt = now                      # late (send blocked): no catch-up burst, as the engine's Pacer
        for i in range(burst):
            HDR.pack_into(buf, i * size, MAGIC, run, 0, seq + i, 0)
        try:
            if gso:
                s.sendmsg([buf], [(socket.SOL_UDP, UDP_SEGMENT, struct.pack("=H", size))])
            else:
                for i in range(burst):
                    s.send(mv[i * size:(i + 1) * size])
        except OSError as e:
            if gso and e.errno not in (105, 11):         # not a full queue: GSO itself is unsupported here
                gso = False
                print(f"gso unavailable ({e}); falling back to a send loop")
                continue
            errs += 1
        seq += burst
        nxt += per
    el = time.perf_counter() - t0
    tx = delta(before, snap())
    info = {"run": run, "sent": seq, "secs": round(el, 3), "rate": rate, "burst": burst, "sndbuf_mib": sndbuf,
            "sndbuf_got": got_buf, "gso": gso, "send_errs": errs, "tx": tx}
    for _ in range(5):
        s.send(HDR.pack(MAGIC, run, 1, 0, 0) + json.dumps(info).encode())
        time.sleep(0.1)
    s.close()
    print(f"run {run}: rate {rate:g} MiB/s burst {burst} sndbuf {'default' if not sndbuf else f'{sndbuf:g} MiB'} "
          f"(kernel gave {got_buf // 1024} KiB) gso {gso}: sent {seq:,} in {el:.2f}s = {seq * (size + 28) / el / 1048576:.2f} MiB/s, "
          f"send errors {errs}")


def gso_selftest():
    """None if UDP_SEGMENT really splits one sendmsg into several datagrams (Linux 4.18+), else why not. Older kernels
    accept the option and send one big IP-fragmented datagram: the receiver then sees 1 datagram per burst."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rx, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
            rx.bind(("127.0.0.1", 0))
            rx.settimeout(0.5)
            tx.connect(rx.getsockname())
            tx.sendmsg([bytes(32)], [(socket.SOL_UDP, UDP_SEGMENT, struct.pack("=H", 16))])
            n = len(rx.recv(64))
    except OSError as e:
        return f"self-test failed ({e})"
    return None if n == 16 else f"this kernel ignores UDP_SEGMENT (one {n} B datagram arrived instead of two 16 B)"


def cmd_send(a):
    why = gso_selftest()
    print("GSO self-test:", "ok, this kernel segments" if not why else f"FAILED: {why}. Burst runs below send ONE big "
          "fragmented datagram per burst; expect ~98% 'loss' there (the receiver counts one datagram per burst).")
    host, _, port = a.dest.rpartition(":")
    if a.matrix:
        rates = [float(x) for x in a.rates.split(",")]
        cfgs = [(r, b, sb) for r in rates for b in (1, MAX_BURST) for sb in (0, 8)]
    else:
        cfgs = [(a.rate, a.burst, a.sndbuf)]
    for n, (r, b, sb) in enumerate(cfgs, 1):
        send_run(a, n, host, int(port), r, b, sb)
        time.sleep(3)


def report(run, info, seen, rx0, rx1, size):
    total = info["sent"]
    miss = bytearray(total)
    for q in seen:
        if q < total:
            miss[q] = 1
    lost = total - sum(miss)
    runs, cur = [0, 0, 0, 0], 0                   # loss-run lengths: 1 / 2-9 / 10-99 / 100+
    per_sec = [0] * max(1, int(info["secs"] + 0.999))
    for q in range(total + 1):
        if q < total and not miss[q]:
            cur += 1
            per_sec[min(len(per_sec) - 1, int(q * info["secs"] / total))] += 1
        elif cur:
            runs[0 if cur == 1 else 1 if cur < 10 else 2 if cur < 100 else 3] += 1
            cur = 0
    tx, rx = info["tx"], delta(rx0, rx1)
    print(f"\n=== run {run}: rate {info['rate']:g} MiB/s burst {info['burst']} sndbuf "
          f"{'default' if not info['sndbuf_mib'] else str(info['sndbuf_mib']) + ' MiB'} gso {info['gso']}")
    print(f"sent {total:,}  got {total - lost:,}  lost {lost:,} ({100.0 * lost / max(1, total):.2f}%)")
    print(f"loss runs   : 1:{runs[0]}  2-9:{runs[1]}  10-99:{runs[2]}  100+:{runs[3]}   (lost per sender-second {per_sec})")
    print(f"sender host : udp OutDatagrams +{tx.get('u_OutDatagrams', 'n/a')}  SndbufErrors +{tx.get('u_SndbufErrors', 'n/a')}  "
          f"nic tx_packets +{tx.get('tx_pk', 'n/a')}  tx_drop +{tx.get('tx_drop', 'n/a')}  tx_err +{tx.get('tx_err', 'n/a')}  send errors {info['send_errs']}")
    print(f"receiver    : udp InDatagrams +{rx.get('u_InDatagrams', 'n/a')}  RcvbufErrors +{rx.get('u_RcvbufErrors', 'n/a')}  "
          f"nic rx_packets +{rx.get('rx_pk', 'n/a')}  rx_drop +{rx.get('rx_drop', 'n/a')}")
    if lost <= max(2, total // 1000):
        print("verdict     : clean (under 0.1% lost)")
        return
    why = []
    if tx.get("tx_drop", 0) or tx.get("tx_err", 0) or info["send_errs"] or tx.get("u_SndbufErrors", 0):
        why.append("the SENDER host dropped them (nic/driver queue or socket send buffer)")
    if rx.get("u_RcvbufErrors", 0):
        why.append(f"the RECEIVER socket buffer overflowed ({rx['u_RcvbufErrors']:,} datagrams)")
    if rx.get("rx_drop", 0):
        why.append("the RECEIVER nic dropped them")
    if not why:
        out_exp = total // info["burst"] if info["gso"] else total       # one UDP_SEGMENT sendmsg counts once
        if tx.get("u_OutDatagrams", out_exp) < out_exp - info["send_errs"]:
            why.append("the sender's own stack never emitted them (OutDatagrams < sent)")
        else:
            why.append("neither kernel counted a drop: lost in the air or the router, or in a queue that keeps no counter "
                       "(the Wi-Fi driver / an Android qdisc often does not)")
    print("verdict     : " + "; ".join(why))


def cmd_recv(a):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, int(a.rcvbuf * 1048576))
    s.bind(("0.0.0.0", a.port))
    s.settimeout(0.3)
    print(f"listening on :{a.port}, rcvbuf {s.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF) // 1024} KiB")
    runs = {}                                              # id -> [seen set, snap at first packet, end info, snap at end, last packet time]
    done = set()
    while True:
        try:
            d = s.recv(65535)
        except socket.timeout:
            d = None
        except KeyboardInterrupt:
            return
        t = time.monotonic()
        if d and len(d) >= HDR.size and d[:4] == MAGIC:
            _, run, flag, seq, _ = HDR.unpack_from(d)
            if run in done:
                continue
            r = runs.setdefault(run, [set(), snap(), None, None, t])
            r[4] = t
            if flag == 0:
                r[0].add(seq)
            elif r[2] is None:
                r[2], r[3] = json.loads(d[HDR.size:]), snap()
        for run, r in list(runs.items()):
            if r[2] and t - r[4] > 0.7:
                report(run, r[2], r[0], r[1], r[3], len(d) if d else 0)
                done.add(run)
                del runs[run]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("recv")
    r.add_argument("--port", type=int, default=9100)
    r.add_argument("--rcvbuf", type=float, default=8, help="SO_RCVBUF request in MiB (default 8, as the engine)")
    s = sub.add_parser("send")
    s.add_argument("dest", metavar="HOST:PORT")
    s.add_argument("--rate", type=float, default=6, help="MiB/s of wire bytes (default 6)")
    s.add_argument("--burst", type=int, default=1, help="datagrams per write (1..52)")
    s.add_argument("--sndbuf", type=float, default=0, help="SO_SNDBUF request in MiB, 0 = OS default")
    s.add_argument("--secs", type=float, default=8)
    s.add_argument("--size", type=int, default=1244, help="datagram payload bytes (default 1244, the engine's slot)")
    s.add_argument("--no-gso", action="store_true", help="burst with a send() loop instead of one GSO sendmsg")
    s.add_argument("--matrix", action="store_true", help="rates x burst x sndbuf, 8 s each")
    s.add_argument("--rates", default="6,12", help="MiB/s list for --matrix (default 6,12)")
    a = p.parse_args()
    if a.cmd == "send" and not 16 <= a.size <= 1472:
        sys.exit("--size: 16..1472")
    sys.stdout.reconfigure(line_buffering=True)          # visible live over ssh/tmux and when redirected
    (cmd_send if a.cmd == "send" else cmd_recv)(a)


if __name__ == "__main__":
    main()
