#!/usr/bin/env python3
"""Loopback smoke test for CI and local use: udp.py (receiver) <- udp.py (sender), both forced onto the engine.
   python3 tests/smoke.py ENGINE_BINARY [--engine-sender rust|python] [--engine-receiver rust|python]
Builds a small multi-file tree (shared pieces, an odd tail), transfers it and compares every byte."""
import argparse, filecmp, os, random, subprocess, sys, tempfile, time
REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".."))
UDP, MANIFEST = os.path.join(REPO, "udp.py"), os.path.join(REPO, "manifest.py")

ap = argparse.ArgumentParser()
ap.add_argument("engine")
ap.add_argument("--engine-sender", default="rust")
ap.add_argument("--engine-receiver", default="rust")
ap.add_argument("--port", type=int, default=0)
ap.add_argument("--verify-final", default="full")
a = ap.parse_args()
env = dict(os.environ, UDP_MANIFEST_ENGINE=os.path.abspath(a.engine), PYTHONUTF8="1")
rnd = random.Random(7)
work = tempfile.mkdtemp(prefix="rsys_smoke_")
src = os.path.join(work, "src")
os.makedirs(os.path.join(src, "sub", "deep"))
def w(rel, data):
    with open(os.path.join(src, rel), "wb") as f: f.write(data)
w("a.bin", bytes(rnd.getrandbits(8) for _ in range(300_001)))
w("same1.bin", b"X" * 40_000); w("same2.bin", b"X" * 40_000)
w(os.path.join("sub", "t.txt"), b"hello\n" * 3000)
w(os.path.join("sub", "deep", "z.bin"), bytes(range(256)) * 301)
w("empty.bin", b"")
mf = os.path.join(work, "m.mpk")
subprocess.check_call([sys.executable, MANIFEST, "--source", src, "--dest", mf, "--piece-size", "16384", "--quiet"])
out = os.path.join(work, "out"); os.makedirs(out)
port = a.port or random.randint(20000, 40000)
rcv = subprocess.Popen([sys.executable, UDP, "--send=false", "--listen", f"127.0.0.1:{port}", "--save-path", out, "--auto-exit",
                        "--exit-after", "nprogress:20s", "--engine", a.engine_receiver, "--verify-final", a.verify_final, "--emit=progress"],
                       env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
line = rcv.stdout.readline()
assert line.startswith("listening "), f"receiver did not report its port: {line!r} {rcv.stderr.read() if rcv.poll() is not None else ''}"
t0 = time.time()
snd = subprocess.run([sys.executable, UDP, "--send=true", "--manifest", mf, "--root", work, "--dest", f"127.0.0.1:{port}",
                      "--timer", "15s", "--engine", a.engine_sender, "--emit=none"], env=env, capture_output=True, text=True, timeout=120)
try:
    rcv.wait(timeout=60)
except subprocess.TimeoutExpired:
    rcv.kill()
rest = rcv.stdout.read()
print(f"sender rc={snd.returncode} receiver rc={rcv.returncode} {time.time() - t0:.1f}s; receiver stdout: {rest.split()[:3]}")
bad = []
for dp, _, fs in os.walk(src):
    for f in fs:
        p = os.path.join(dp, f); q = os.path.join(out, os.path.relpath(p, work))
        if not (os.path.exists(q) and filecmp.cmp(p, q, shallow=False)): bad.append(q)
if snd.returncode or rcv.returncode or bad or "done\tdefault" not in rest:
    print("FAIL", bad, snd.stderr[-600:], rcv.stderr.read()[-600:]); sys.exit(1)
print("OK")
