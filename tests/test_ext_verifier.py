#!/usr/bin/env python3
# test_ext_verifier.py — exhaustive harness for manifest.py

import hashlib
import io
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
import json

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))    # the tools repo root: manifest.py lives there

try:
    import msgpack
    from manifest import (
        BUILTIN_MAPPINGS,
        build_hasher,
        parse_hash_map,
        PIECE_HASH_SIZE,
        FORMAT_VERSION,
        Ext_Piece_Verifier,
        VerifyResult,
        DIAGNOSTIC_HINTS,
    )
except Exception as e:
        print(f"Error while importing: {e}")
        sys.exit(1)

# ── paths ──────────────────────────────────────────────────────────

HERE        = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))     # tools repo root
MANIFEST_PY = os.path.join(HERE, 'manifest.py')
PYTHON      = sys.executable


# ── colour constants ───────────────────────────────────────────────

_EMIT_PASS  = "\x1b[1;38;2;0;220;100m"
_EMIT_FAIL  = "\x1b[1;38;2;255;60;60m"
_EMIT_RESET = "\x1b[0m"


# ── workspace ──────────────────────────────────────────────────────

BASE = os.path.expanduser('~/tmp')
os.makedirs(BASE, exist_ok=True)
WORK = tempfile.mkdtemp(prefix='mfst_', dir=BASE)

SRC_DIR     = os.path.join(WORK, 'src')
MPK_PATH    = os.path.join(WORK, 'ref.mpk')
MPK2_PATH   = os.path.join(WORK, 'ref2.mpk')

os.makedirs(SRC_DIR)

FILE_CONTENTS = {
    'a.txt': b'Hello, world!\n',
    'b.txt': b'Bye.\n',
    'c.txt': b'Multi\nline\ntext\n',
}
for name, data in FILE_CONTENTS.items():
    with open(os.path.join(SRC_DIR, name), 'wb') as fh:
        fh.write(data)


# ── fixture: in-memory manifest ────────────────────────────────────

KEY      = b"TESTSALT"
CONTENTS = [b'AAAA', b'BBBB', b'CCCC']

def make_blob():
    pieces = b''.join(
        hashlib.blake2b(c, key=KEY, digest_size=32).digest()
        for c in CONTENTS)
    manifest = {
        'format_version': FORMAT_VERSION,
        'tool_version':   '1.0.6',
        'sources':        ['x'],
        'files':          [{'path': 'x', 'size': 12, 'offset': 0}],
        'size':           12,
        'hash_alg':       'blake2b',
        'hash_mode':      'hash(hash)',
        'salt':           KEY,
        'piece_size':     4,
        'piece_count':    3,
        'pieces':         pieces,
        'full_hash':      b'\x00' * 64,
    }
    return msgpack.packb(manifest, use_bin_type=True), pieces


BLOB, PIECES = make_blob()


# ── test runner ────────────────────────────────────────────────────

PASS = []
FAIL = []

def test(fn):
    name = fn.__name__
    try:
        fn()
        PASS.append(name)
        print(f"  ok  {name}")
    except AssertionError as e:
        FAIL.append((name, f"assert: {e}"))
        print(f"  FAIL {name}: {e}")
    except Exception as e:
        FAIL.append((name, repr(e)))
        print(f"  FAIL {name}: {type(e).__name__}: {e}")


class _Cap:
    def __enter__(self):
        self._out = sys.stdout
        self._err = sys.stderr
        self.out_buf = io.StringIO()
        self.err_buf = io.StringIO()
        sys.stdout = self.out_buf
        sys.stderr = self.err_buf
        return self
    def __exit__(self, *a):
        sys.stdout = self._out
        sys.stderr = self._err
    @property
    def out(self): return self.out_buf.getvalue()
    @property
    def err(self): return self.err_buf.getvalue()


# ═══════════════════════════════════════════════════════════════════
# CLASS TESTS
# ═══════════════════════════════════════════════════════════════════

def test_output_int():
    v = Ext_Piece_Verifier(BLOB)
    assert v.verify_at(0, b'AAAA') == 1
    assert v.verify_at(1, b'BBBB') == 1
    assert v.verify_at(2, b'CCCC') == 1
    assert v.verify_at(1, b'XXXX') == 0
    assert v.verify(PIECES[0:32], b'AAAA', 0) == 1
    assert v.verify(PIECES[0:32], b'AAAAA', 0) == 0

def test_output_bool():
    v = Ext_Piece_Verifier(BLOB, output='bool')
    assert v.verify_at(0, b'AAAA') is True
    assert v.verify_at(0, b'XXXX') is False

def test_output_detail():
    v = Ext_Piece_Verifier(BLOB, output='detail')
    r = v.verify_at(1, b'XXXX')
    assert r.ok is False
    assert r.piece_number == 1
    assert r.expected == PIECES[32:64]
    assert r.actual == hashlib.blake2b(b'XXXX', key=KEY, digest_size=32).digest()
    r = v.verify_at(2, b'CCCC')
    assert r.ok is True
    assert r.piece_number == 2

def test_source_bytes():
    v = Ext_Piece_Verifier(BLOB)
    assert v.verify_at(0, b'AAAA') == 1

def test_source_bytearray():
    v = Ext_Piece_Verifier(bytearray(BLOB))
    assert v.verify_at(0, b'AAAA') == 1

def test_source_memoryview():
    v = Ext_Piece_Verifier(memoryview(BLOB))
    assert v.verify_at(0, b'AAAA') == 1

def test_source_dict():
    m = msgpack.unpackb(BLOB, raw=False)
    v = Ext_Piece_Verifier(m)
    assert v.verify_at(0, b'AAAA') == 1

def test_source_path():
    p = os.path.join(WORK, '_path_test.mpk')
    with open(p, 'wb') as fh:
        fh.write(BLOB)
    v = Ext_Piece_Verifier(p)
    assert v.verify_at(0, b'AAAA') == 1
    os.unlink(p)

def test_emit_default_silent():
    v = Ext_Piece_Verifier(BLOB)
    with _Cap() as cap:
        v.verify_at(0, b'AAAA')
        v.verify_at(0, b'XXXX')
    assert cap.out == ''
    assert cap.err == ''

def test_emit_fail_only():
    v = Ext_Piece_Verifier(BLOB, emit='stdout')
    with _Cap() as cap:
        assert v.verify_at(0, b'AAAA') == 1
        assert v.verify_at(1, b'XXXX') == 0
    lines = cap.out.strip().split('\n')
    assert len(lines) == 1
    assert lines[0].startswith('piece=1 status=FAIL ')

def test_emit_all():
    v = Ext_Piece_Verifier(BLOB, emit='stdout', emit_on='all')
    with _Cap() as cap:
        v.verify_at(0, b'AAAA')
        v.verify_at(1, b'XXXX')
    lines = cap.out.strip().split('\n')
    assert len(lines) == 2
    assert lines[0].startswith('piece=0 status=PASS ')
    assert lines[1].startswith('piece=1 status=FAIL ')

def test_emit_stderr():
    v = Ext_Piece_Verifier(BLOB, emit='stderr')
    with _Cap() as cap:
        v.verify_at(0, b'XXXX')
    assert cap.out == ''
    assert cap.err.startswith('piece=0 status=FAIL ')

def test_emit_both():
    v = Ext_Piece_Verifier(BLOB, emit='both')
    with _Cap() as cap:
        v.verify_at(0, b'XXXX')
    assert cap.out.startswith('piece=0 status=FAIL ')
    assert cap.err.startswith('piece=0 status=FAIL ')

def test_emit_no_piece_index():
    v = Ext_Piece_Verifier(BLOB, emit='stdout')
    with _Cap() as cap:
        assert v.verify(PIECES[0:32], b'XXXX') == 0
    line = cap.out.strip()
    assert line.startswith('status=FAIL ')
    assert not line.startswith('piece=')

def test_emit_colours():
    v = Ext_Piece_Verifier(BLOB, emit='stdout', colours=True)
    with _Cap() as cap:
        v.verify_at(0, b'XXXX')
    s = cap.out
    assert s.startswith(_EMIT_FAIL)
    assert s.rstrip('\n').endswith(_EMIT_RESET)

def test_emit_line_format_deterministic():
    v = Ext_Piece_Verifier(BLOB, emit='stdout', emit_on='all')
    with _Cap() as cap:
        v.verify_at(0, b'AAAA')
    line = cap.out
    assert line.endswith('\n')
    assert line.count('\n') == 1
    parts = line.rstrip('\n').split(' ')
    assert len(parts) == 4
    assert parts[0] == 'piece=0'
    assert parts[1] == 'status=PASS'
    assert len(parts[2]) == len('expected=') + 64
    assert len(parts[3]) == len('actual=') + 64

def test_bad_output():
    for bad in ('wrong', '', 'int '):
        try:
            Ext_Piece_Verifier(BLOB, output=bad)
            assert False
        except ValueError:
            pass

def test_bad_emit():
    for bad in ('wrong', '', 'both '):
        try:
            Ext_Piece_Verifier(BLOB, emit=bad)
            assert False
        except ValueError:
            pass

def test_bad_emit_on():
    for bad in ('wrong', '', 'all '):
        try:
            Ext_Piece_Verifier(BLOB, emit_on=bad)
            assert False
        except ValueError:
            pass

def test_bad_source_type():
    for bad in (12345, None, [1, 2, 3]):
        try:
            Ext_Piece_Verifier(bad)
            assert False
        except TypeError:
            pass

def test_missing_hash_alg():
    m = msgpack.unpackb(BLOB, raw=False)
    del m['hash_alg']
    try:
        Ext_Piece_Verifier(m)
        assert False
    except ValueError:
        pass

def test_unresolvable_alg():
    m = msgpack.unpackb(BLOB, raw=False)
    m['hash_alg'] = 'sha512'
    try:
        Ext_Piece_Verifier(m)
        assert False
    except ValueError:
        pass

def test_out_of_range():
    v = Ext_Piece_Verifier(BLOB)
    for bad in (-1, 3, 100, 10**9):
        try:
            v.verify_at(bad, b'x')
            assert False
        except IndexError:
            pass

def test_piece_count_fallback():
    m = msgpack.unpackb(BLOB, raw=False)
    del m['piece_count']
    v = Ext_Piece_Verifier(m)
    assert v.verify_at(0, b'AAAA') == 1
    try:
        v.verify_at(3, b'x')
        assert False
    except IndexError:
        pass

def test_thread_one_instance():
    v = Ext_Piece_Verifier(BLOB)
    results = []
    lock = threading.Lock()

    def work():
        local = []
        for _ in range(300):
            local.append(v.verify_at(0, b'AAAA'))
            local.append(v.verify_at(1, b'XXXX'))
            local.append(v.verify_at(2, b'CCCC'))
        with lock:
            results.extend(local)

    ts = [threading.Thread(target=work) for _ in range(6)]
    for t in ts: t.start()
    for t in ts: t.join()

    assert len(results) == 6 * 300 * 3
    assert results[0::3] == [1] * (6 * 300)
    assert results[1::3] == [0] * (6 * 300)
    assert results[2::3] == [1] * (6 * 300)

def test_thread_many_instances():
    results = []
    lock = threading.Lock()

    def work():
        v = Ext_Piece_Verifier(BLOB)
        local = []
        for _ in range(200):
            local.append(v.verify_at(0, b'AAAA'))
            local.append(v.verify_at(1, b'XXXX'))
        with lock:
            results.extend(local)

    ts = [threading.Thread(target=work) for _ in range(4)]
    for t in ts: t.start()
    for t in ts: t.join()

    assert all(r == 1 for r in results[0::2])
    assert all(r == 0 for r in results[1::2])

def test_piece_count_exceeds_pieces():
    m = msgpack.unpackb(BLOB, raw=False)
    m['piece_count'] = 5
    try:
        Ext_Piece_Verifier(m)
        assert False
    except ValueError as e:
        assert 'piece_count' in str(e)

def test_piece_count_bad_type():
    for bad in ('3', -1, True, 2.0, None):
        m = msgpack.unpackb(BLOB, raw=False)
        m['piece_count'] = bad
        try:
            Ext_Piece_Verifier(m)
            assert False
        except ValueError:
            pass

def test_emit_failure_never_loses_verdict():
    for mode in ('stdout', 'stderr', 'both'):
        v = Ext_Piece_Verifier(BLOB, emit=mode, emit_on='all', output='bool')
        o, e = sys.stdout, sys.stderr
        sys.stdout = sys.stderr = _Broken()
        try:
            good = v.verify_at(0, b'AAAA')
            bad = v.verify_at(0, b'XXXX')
        finally:
            sys.stdout, sys.stderr = o, e
        assert good is True and bad is False

def test_trust_embedded_map():
    # Create a module with a side effect
    ev_dir = os.path.join(WORK, 'evil_mods')
    os.makedirs(ev_dir, exist_ok=True)
    side_effect = os.path.join(WORK, 'pwned.txt')
    with open(os.path.join(ev_dir, 'evil.py'), 'w') as f:
        f.write("import hashlib\n")
        f.write(f"with open('{side_effect}', 'w') as f: f.write('pwned')\n")
        f.write("def h(key, digest_size): return hashlib.blake2b(key=key, digest_size=digest_size)\n")

    sys.path.insert(0, ev_dir)
    try:
        m = msgpack.unpackb(BLOB, raw=False)
        m['hash_alg'] = 'evilhash'
        m['hash_map'] = 'evilhash = call: evil.h'

        # 1. Default refuses
        try:
            Ext_Piece_Verifier(m)
            assert False, "Accepted embedded map by default"
        except ValueError as e:
            assert 'manifest embeds a hash_map' in str(e)

        # 2. Trust allows it, but side effect should run (because importlib.import_module)
        # Actually, we load the map, but build_hasher imports the module.
        # We need to trigger build_hasher by calling verify.
        v = Ext_Piece_Verifier(m, trust_embedded_map=True)
        v.verify_at(0, b'AAAA')
        assert os.path.exists(side_effect), "Trust flag did not execute code"

        os.unlink(side_effect)
        sys.modules.pop('evil', None)   # allow re-import

        # 3. Support file allows it
        map_file = os.path.join(WORK, 'map.txt')
        with open(map_file, 'w') as f:
            f.write('evilhash = call: evil.h')

        v = Ext_Piece_Verifier(m, support=f'(lib.import[PATH:"{map_file}"])')
        v.verify_at(0, b'AAAA')
        assert os.path.exists(side_effect), "Support map did not execute code"

    finally:
        sys.path.remove(ev_dir)
        if os.path.exists(side_effect):
            os.unlink(side_effect)

class _Broken:
    def write(self, s): raise BrokenPipeError()
    def flush(self): raise BrokenPipeError()


# ═══════════════════════════════════════════════════════════════════
# CLI TESTS
# ═══════════════════════════════════════════════════════════════════

def _cli(*args, timeout=60, env=None):
    e = dict(os.environ)
    e.pop('FORCE_COLOR', None)
    e.pop('NO_COLOR', None)
    e.update(env or {})
    r = subprocess.run(
        [PYTHON, MANIFEST_PY, *args],
        capture_output=True, timeout=timeout, env=e)
    return r.returncode, r.stdout.decode('utf-8', 'replace'), r.stderr.decode('utf-8', 'replace')


def test_cli_build_and_verify():
    src = os.path.join(SRC_DIR, 'a.txt')
    rc, out, err = _cli('--source', src, '--dest', MPK_PATH)
    assert rc == 0
    assert os.path.exists(MPK_PATH)

    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, '--colours', 'off')
    assert rc == 0
    assert 'verify: PASS' in out

def test_cli_stdout_contract():
    src = os.path.join(SRC_DIR, 'a.txt')
    rc, out, err = _cli('--source', src, '--dest', MPK_PATH)
    assert rc == 0
    assert out == ''

    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, '--colours', 'off')
    assert rc == 0
    assert out == 'verify: PASS\n'
    assert 'verify' in err

def test_cli_determinism():
    src = os.path.join(SRC_DIR, 'a.txt')
    _cli('--source', src, '--dest', MPK_PATH)
    _cli('--source', src, '--dest', MPK2_PATH)
    with open(MPK_PATH, 'rb') as f1, open(MPK2_PATH, 'rb') as f2:
        assert f1.read() == f2.read()

def test_cli_tamper_detection():
    p = os.path.join(WORK, 'tamper.bin')
    with open(p, 'wb') as fh: fh.write(b'original')
    _cli('--source', p, '--dest', MPK_PATH)
    with open(p, 'ab') as fh: fh.write(b'more')

    rc, out, err = _cli('--manisource', MPK_PATH, WORK)
    assert rc == 1
    combined = (out + err).lower()
    assert 'mismatch' in combined

def test_cli_missing_root_hint():
    src = os.path.join(SRC_DIR, 'a.txt')
    _cli('--source', src, '--dest', MPK_PATH)

    # Valid manifest, but give it a wrong root. If we give it a root that makes
    # the prefix resolve to an absolute path (simulating symlink divergence),
    # it should suggest ROOT='/'
    m = msgpack.unpackb(open(MPK_PATH, 'rb').read(), raw=False)
    m['sources'] = ['usr']   # /usr exists, /tmp/usr doesn't
    with open(MPK_PATH, 'wb') as fh:
        fh.write(msgpack.packb(m, use_bin_type=True))

    rc, out, err = _cli('--manisource', MPK_PATH, '/tmp')
    assert rc == 1
    assert "(try ROOT='/')" in err

def test_cli_version_mismatch():
    src = os.path.join(SRC_DIR, 'a.txt')
    _cli('--source', src, '--dest', MPK_PATH)
    m = msgpack.unpackb(open(MPK_PATH, 'rb').read(), raw=False)
    m['format_version'] = '0.9'
    with open(MPK_PATH, 'wb') as fh: fh.write(msgpack.packb(m, use_bin_type=True))

    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR)
    assert rc == 1
    assert 'format_version' in err

    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, '--ignore-version', '--colours', 'off')
    assert rc == 0

def test_cli_missing_source():
    rc, out, err = _cli('--source', '/does/not/exist', '--dest', MPK_PATH)
    assert rc == 1
    assert 'source does not exist' in err

def test_cli_unsafe_prefix():
    # Craft a manifest with a path-traversal source
    m = msgpack.unpackb(BLOB, raw=False)
    m['sources'] = ['../../etc']
    bad = os.path.join(WORK, 'badpath.mpk')
    with open(bad, 'wb') as fh: fh.write(msgpack.packb(m, use_bin_type=True))

    rc, out, err = _cli('--manisource', bad, '/tmp')
    assert rc == 1
    assert 'unsafe source prefix' in err

def test_cli_help():
    rc, out, err = _cli('--help')
    assert rc == 0

    # Core epilog
    assert 'EXAMPLES' in out
    assert 'SIZES' in out

    # Argument groups
    assert 'build:' in out
    assert 'verify:' in out
    assert 'hashing / resources:' in out
    assert 'convert:' in out
    assert 'output / diagnostics:' in out

    # Important flags
    assert '--source' in out
    assert '--manisource' in out
    assert '--dump' in out
    assert '--pack' in out
    assert '--x' in out
    assert '--trust-embedded-map' in out
    assert '--hash-diskback' in out

def test_cli_colours_env():
    src = os.path.join(SRC_DIR, 'a.txt')
    _cli('--source', src, '--dest', MPK_PATH)

    # NO_COLOR
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, env={'NO_COLOR': '1'})
    assert '\x1b[' not in out
    assert '\x1b[' not in err

    # FORCE_COLOR
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, env={'FORCE_COLOR': '1'})
    assert '\x1b[' in out
    assert '\x1b[' in err

    # --colours off beats FORCE_COLOR
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, '--colours', 'off', env={'FORCE_COLOR': '1'})
    assert '\x1b[' not in out

def test_cli_colours_per_stream():
    src = os.path.join(SRC_DIR, 'a.txt')
    _cli('--source', src, '--dest', MPK_PATH)

    # stdout off, stderr on
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, '--colours-off', 'stdout')
    assert out == 'verify: PASS\n'
    assert '\x1b[' in err

    # stdout on, stderr off
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, '--colours-off', 'stderr')
    assert '\x1b[' in out
    assert '\x1b[' not in err

def test_cli_diskback():
    src = os.path.join(SRC_DIR, 'a.txt')
    _cli('--source', src, '--dest', MPK_PATH)

    rc, out, err = _cli('--source', src, '--dest', MPK2_PATH,
                        '--hash-diskback', '1', '__dest__')
    assert rc == 0, f"diskback build failed: {err}"
    with open(MPK_PATH, 'rb') as f1, open(MPK2_PATH, 'rb') as f2:
        assert f1.read() == f2.read()

    # Diskback with ram dest should fail
    rc, out, err = _cli('--source', src, '--dest', 'ram',
                        '--hash-diskback', '1', '__dest__')
    assert rc == 2
    assert 'needs a file --dest' in err

def test_cli_single_file_no_worker_warning():
    p = os.path.join(WORK, 'single.txt')
    with open(p, 'w') as f: f.write('test')
    rc, out, err = _cli('--source', p, '--dest', MPK_PATH)
    assert 'worker(s) will idle' not in err

def test_cli_trace_flag():
    src = os.path.join(SRC_DIR, 'a.txt')
    rc, out, err = _cli('--source', src, '--dest', MPK_PATH, '--x', '--quiet')
    assert rc == 0
    assert out == ''
    assert '[trace] worker finished piece 0' in err

def test_cli_dump_pack():
    src = os.path.join(SRC_DIR, 'a.txt')
    _cli('--source', src, '--dest', MPK_PATH)

    json_path = os.path.join(WORK, 'dump.json')
    mpk2_path = os.path.join(WORK, 'packed.mpk')

    # Dump
    rc, out, err = _cli('--dump', MPK_PATH, '--dest', json_path)
    assert rc == 0
    assert os.path.exists(json_path)

    with open(json_path, 'r') as f:
        data = json.load(f)
        assert 'format_version' in data
        assert isinstance(data['pieces'], str)  # Hex string
        assert isinstance(data['salt'], str)

    # Pack
    rc, out, err = _cli('--pack', json_path, '--dest', mpk2_path)
    assert rc == 0
    assert os.path.exists(mpk2_path)

    # Check byte-identical
    with open(MPK_PATH, 'rb') as f1, open(mpk2_path, 'rb') as f2:
        assert f1.read() == f2.read()

def test_cli_hints():
    # Trigger 'missing_dest'
    rc, out, err = _cli('--source', SRC_DIR)
    assert rc == 2
    assert '--dest is required' in err

    # Verify the hint is one of the registered ones
    hints = DIAGNOSTIC_HINTS.get('missing_dest', [])
    assert len(hints) > 0
    assert any(h in err for h in hints)

def test_cli_colours_stream_specific():
    src = os.path.join(SRC_DIR, 'a.txt')
    _cli('--source', src, '--dest', MPK_PATH)

    # 1. Both off via --colours off
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, '--colours', 'off')
    assert '\x1b[' not in out
    assert '\x1b[' not in err

    # 2. stdout off, stderr on
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, '--colours-off', 'stdout')
    assert '\x1b[' not in out
    assert '\x1b[' in err

    # 3. stdout on, stderr off
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, '--colours-off', 'stderr')
    assert '\x1b[' in out
    assert '\x1b[' not in err

    # 4. env var NO_COLOR beats default
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, env={'NO_COLOR': '1'})
    assert '\x1b[' not in out
    assert '\x1b[' not in err

    # 5. FORCE_COLOR beats NO_COLOR
    rc, out, err = _cli('--manisource', MPK_PATH, SRC_DIR, env={'NO_COLOR': '1', 'FORCE_COLOR': '1'})
    assert '\x1b[' in out
    assert '\x1b[' in err

# ═══════════════════════════════════════════════════════════════════
# run
# ═══════════════════════════════════════════════════════════════════

CLASS_TESTS = [
    test_output_int, test_output_bool, test_output_detail,
    test_source_bytes, test_source_bytearray, test_source_memoryview,
    test_source_dict, test_source_path,
    test_emit_default_silent, test_emit_fail_only, test_emit_all,
    test_emit_stderr, test_emit_both, test_emit_no_piece_index,
    test_emit_colours, test_emit_line_format_deterministic,
    test_bad_output, test_bad_emit, test_bad_emit_on,
    test_bad_source_type, test_missing_hash_alg, test_unresolvable_alg,
    test_out_of_range, test_piece_count_fallback,
    test_thread_one_instance, test_thread_many_instances,
    test_piece_count_exceeds_pieces, test_piece_count_bad_type,
    test_emit_failure_never_loses_verdict, test_trust_embedded_map,
]

CLI_TESTS = [
    test_cli_build_and_verify, test_cli_stdout_contract,
    test_cli_determinism, test_cli_tamper_detection,
    test_cli_missing_root_hint, test_cli_version_mismatch,
    test_cli_missing_source, test_cli_unsafe_prefix,
    test_cli_help, test_cli_colours_env, test_cli_colours_per_stream,
    test_cli_diskback, test_cli_single_file_no_worker_warning,
    test_cli_trace_flag,
    test_cli_dump_pack,
    test_cli_hints,
    test_cli_colours_stream_specific,
]

def main():
    print(f"workspace: {WORK}")
    print()

    print("── class tests ──")
    for t in CLASS_TESTS:
        test(t)

    print()
    print("── CLI tests ──")
    for t in CLI_TESTS:
        test(t)

    print()
    print(f"{len(PASS)} passed, {len(FAIL)} failed")
    for name, msg in FAIL:
        print(f"  FAILED: {name}  {msg}")

    if os.environ.get('KEEP_TEST_WORK'):
        print(f"kept: {WORK}")
    else:
        shutil.rmtree(WORK, ignore_errors=True)

    return 1 if FAIL else 0


if __name__ == '__main__':
    sys.exit(main())
