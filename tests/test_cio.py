#!/usr/bin/env python3
"""Tests for cio.py (engine + CLI) and cio.pyw (locked rows, check/plan/run). Run:  python tests/test_cio.py
The GUI part needs tkinter and a display (on Linux CI: xvfb-run -a python tests/test_cio.py); it is skipped otherwise.
Real files in a temp folder; elevation is simulated (a normal run may already be root/admin)."""
import importlib.machinery
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
import cio  # noqa: E402


class Base(unittest.TestCase):
    def setUp(self):
        self.T = tempfile.mkdtemp(prefix="ciotest_")
        self.addCleanup(shutil.rmtree, self.T, True)

    def mk(self, rel, text="x"):
        p = os.path.join(self.T, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w") as f:
            f.write(text)
        return p

    def rd(self, rel):
        with open(os.path.join(self.T, rel)) as f:
            return f.read()

    def ex(self, rel):
        return os.path.lexists(os.path.join(self.T, rel))

    def run_text(self, text, **kw):
        proj = cio.load(text.replace("T:", self.T))
        plan = cio.make_plan(proj)
        events = []
        res = cio.run(plan, cio.RunOptions(dry_run=kw.get("dry", False), resume=kw.get("resume", False)), events.append)
        return plan, res, events

    def bad(self, text, fragment=""):
        with self.assertRaises(cio.ProjectError) as c:
            cio.load(text)
        self.assertIn(fragment, str(c.exception))


class Parsing(Base):
    def test_errors_have_line_numbers(self):
        self.bad("# c\n\nfoo bar => x", "line 3: unknown word 'bar'")
        self.bad("a/* copy bogus=1 => x", "unknown option 'bogus='")
        self.bad("a/* delete => x", "take no destination")
        self.bad("$Nope/* => x", "undefined variable $Nope")
        self.bad("a/* copy 'open => x", "unterminated")
        self.bad("a/* => x", "no 'default do'")
        self.bad("a/* try => x", "'try' must be followed")
        self.bad("a/* rename => x", "pattern")
        self.bad("a/* rename pattern='(' => x", "regex")
        self.bad("default conflict = maybe", "conflict must be one of")
        self.bad("a/* copy conflict=nope => x", "conflict must be one of")
        self.bad("a/* copy depth=0 => x", "depth")
        self.bad("a/* copy => ", "no destination, and no row above")

    def test_all_errors_reported_at_once(self):
        try:
            cio.load("x bogus => y\nz alsobad => y")
        except cio.ProjectError as e:
            self.assertEqual(len(e.errors), 2)

    def test_quotes_and_variables(self):
        p = cio.parse("Win = 'C:\\Users\\me'\nOut = $Win\\out\n\"$Win\\*\" copy => '$Win\\x'\n'a=>b/*' copy => 'dest dir'  # c\n")
        self.assertEqual(p.errors, [])
        self.assertEqual(p.rows[0].source, "C:\\Users\\me\\*")
        self.assertEqual(p.rows[0].dest, "$Win\\x")                     # single quotes: literal
        self.assertEqual(p.rows[1].source, "a=>b/*")                    # arrow inside quotes is not an arrow
        self.assertEqual(p.rows[1].dest, "dest dir")

    def test_variable_defined_after_use_and_override(self):
        p = cio.parse("a/* copy => $D/x\nD = one\n", overrides={"D": "two"})
        self.assertEqual(p.rows[0].dest, "two/x")

    def test_ditto_and_empty_dest(self):
        p = cio.parse("default do = copy\na/* => out\nb/* =>\nc/* delete\nd/* =>\n")
        self.assertEqual([r.dest for r in p.rows[:2]], ["out", "out"])
        self.assertEqual(p.rows[2].dest_mode, "none")
        self.assertEqual(p.rows[3].dest, "out")

    def test_defaults_and_options_bind_to_actions(self):
        p = cio.parse("default do = copy preserve\na/* exclude=*.x depth=2 required serial hidden=no elevate=auto on-error=stop => o\n")
        r = p.rows[0]
        self.assertEqual((r.exclude, r.depth, r.required, r.serial, r.hidden, r.elevate, r.on_error),
                         (["*.x"], 2, True, True, False, "auto", "stop"))
        self.assertTrue(r.steps[0].opts["preserve"])

    def test_else_and_try_and_run(self):
        p = cio.parse("a/* try verify ; run shell 'echo hi' ; copy else run 'bad' => o\n")
        self.assertEqual([(s.kind, s.try_) for s in p.rows[0].steps], [("op", True), ("run", False), ("op", False)])
        self.assertTrue(p.rows[0].steps[1].shell)
        self.assertEqual(p.rows[0].else_cmd, "bad")

    def test_layout_roundtrip(self):
        src = "# head\nD = 'x y'\ndefault do = copy\n\n# first\na/* move => $D/a   # why\n'b b/*' exclude=*x =>\n# mid\n\nc/* delete\n"
        ctl, rows = cio.split_layout(src)
        text, where = cio.compose(ctl, rows)
        self.assertEqual(cio.parse(text).errors, [])
        a, b = cio.parse(src), cio.parse(text)
        self.assertEqual([(r.source, r.dest) for r in a.rows], [(r.source, r.dest) for r in b.rows])
        ctl2, rows2 = cio.split_layout(text)
        self.assertEqual(cio.compose(ctl2, rows2)[0], text)             # stable
        self.assertIn("# mid", text)

    def test_quote_path(self):
        self.assertEqual(cio.quote_path("C:\\x\\y"), "C:\\x\\y")
        for p in ("C:\\x y\\z", "50%", "$x", "a=b", "it's", "a;b"):
            q = cio.quote_path(p)
            row = cio.parse(f"{q} delete\n").rows[0]
            self.assertEqual(row.source, p, q)


class Operations(Base):
    def test_copy_structure_hidden_skip_exclude(self):
        self.mk("src/a.txt"); self.mk("src/sub/b.log"); self.mk("src/sub/c.tmp"); self.mk("src/.hid"); self.mk("src/d d/e.pdf")
        _, r, _ = self.run_text("skip *.tmp\nT:/src/* copy => T:/o\nT:/src/* copy hidden=no exclude=*.log => T:/o2")
        self.assertEqual(r.total("failed"), 0)
        for f in ("o/a.txt", "o/sub/b.log", "o/.hid", "o/d d/e.pdf", "o2/a.txt", "o2/d d/e.pdf"):
            self.assertTrue(self.ex(f), f)
        for f in ("o/sub/c.tmp", "o2/.hid", "o2/sub/b.log"):
            self.assertFalse(self.ex(f), f)

    def test_flat_depth_recursive_glob(self):
        self.mk("s/a/1.txt"); self.mk("s/a/b/2.txt"); self.mk("s/a/b/c/3.txt")
        self.run_text("T:/s/**/*.txt copy flat => T:/f")
        self.assertEqual(sorted(os.listdir(os.path.join(self.T, "f"))), ["1.txt", "2.txt", "3.txt"])
        self.run_text("T:/s/** depth=2 copy => T:/d")
        self.assertTrue(self.ex("d/a/1.txt")); self.assertFalse(self.ex("d/a/b/2.txt"))

    def test_conflict_modes(self):
        self.mk("s/a", "new"); self.mk("d/a", "old")
        self.run_text("T:/s/* copy => T:/d"); self.assertEqual(self.rd("d/a"), "old")
        self.run_text("T:/s/* copy conflict=rename => T:/d"); self.assertEqual(self.rd("d/a (1)"), "new")
        self.run_text("T:/s/* copy conflict=overwrite => T:/d"); self.assertEqual(self.rd("d/a"), "new")
        self.mk("d/a", "old"); os.utime(os.path.join(self.T, "d/a"), (1e9, 1e9))
        self.run_text("T:/s/* copy conflict=newer => T:/d"); self.assertEqual(self.rd("d/a"), "new")

    def test_ask_needs_an_answer(self):
        self.mk("s/a"); self.mk("d/a")
        plan = cio.make_plan(cio.load("T:/s/* copy conflict=ask => T:/d".replace("T:", self.T)))
        self.assertTrue(plan.errors)
        plan = cio.make_plan(cio.load("T:/s/* copy conflict=ask => T:/d".replace("T:", self.T)), interactive=True)
        seen = []
        res = cio.run(plan, cio.RunOptions(ask=lambda s, d: seen.append(d) or "rename"))
        self.assertEqual((len(seen), res.total("ok")), (1, 1)); self.assertTrue(self.ex("d/a (1)"))
        res = cio.run(plan, cio.RunOptions(ask=lambda s, d: "cancel"))
        self.assertTrue(res.cancelled or res.total("failed"))

    def test_move_verify_cleans_source(self):
        self.mk("m/x/1", "1"); self.mk("m/x/y/2", "2")
        _, r, _ = self.run_text("T:/m/* move verify => T:/md")
        self.assertEqual((self.rd("md/x/y/2"), self.ex("m/x/y"), self.ex("m/x")), ("2", False, False))

    def test_copy_failure_keeps_no_partial_file(self):
        self.mk("s/a")
        orig = cio.shutil.copyfile
        def boom(a, b, **k):
            with open(b, "w") as f:
                f.write("part")
            raise OSError("disk full")
        cio.shutil.copyfile = boom
        try:
            _, r, _ = self.run_text("T:/s/* copy => T:/d")
        finally:
            cio.shutil.copyfile = orig
        self.assertEqual(r.total("failed"), 1); self.assertEqual(os.listdir(os.path.join(self.T, "d")), [])

    def test_delete_rename_links(self):
        self.mk("r/foo.log"); self.mk("r/keep.txt")
        self.run_text("T:/r/*.log rename pattern='\\.log$' replacement='.txt' conflict=rename")
        self.assertTrue(self.ex("r/foo.txt")); self.assertFalse(self.ex("r/foo.log"))
        self.run_text("T:/r/*.txt delete"); self.assertFalse(self.ex("r/keep.txt"))
        self.mk("l/a", "data")
        self.run_text("T:/l/* hardlink => T:/h"); self.assertEqual(os.stat(os.path.join(self.T, "l/a")).st_nlink, 2)
        self.run_text("T:/l/* symlink => T:/s"); self.assertTrue(os.path.islink(os.path.join(self.T, "s/a")))

    def test_verify_levels(self):
        self.mk("v/a", "1"); self.mk("v/b", "22"); self.mk("vd/a", "1"); self.mk("vd/b", "33")
        _, r, ev = self.run_text("T:/v/* verify => T:/vd")
        self.assertEqual((r.total("ok"), r.total("failed")), (2, 0))
        _, r, _ = self.run_text("T:/v/* verify sha256 => T:/vd")
        self.assertEqual(r.total("failed"), 1)
        os.remove(os.path.join(self.T, "vd/a"))
        _, r, _ = self.run_text("T:/v/* verify => T:/vd")
        self.assertEqual(r.total("failed"), 1)

    def test_hash_output_is_sha256sum_compatible(self):
        self.mk("h/a.txt", "abc"); self.mk("h/s/b.txt", "def")
        self.run_text("T:/h/* hash output=T:/h.sums")
        self.assertEqual(self.rd("h.sums").splitlines()[0],
                         "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad  a.txt")
        import shutil as sh
        if sh.which("sha256sum"):
            r = subprocess.run(["sha256sum", "-c", "../h.sums"], cwd=os.path.join(self.T, "h"), capture_output=True)
            self.assertEqual(r.returncode, 0, r.stdout)

    def test_sync_and_mirror(self):
        self.mk("sy/a", "1"); self.mk("sy/b", "2"); self.mk("sd/a", "00"); self.mk("sd/extra", "e")
        plan = cio.make_plan(cio.load("T:/sy/* sync mirror => T:/sd".replace("T:", self.T)))
        self.assertEqual(plan.rows[0].destructive.get("mirror delete"), 1)
        self.assertTrue(self.ex("sd/extra"))                           # planning changed nothing
        cio.run(plan)
        self.assertEqual((self.rd("sd/a"), self.ex("sd/b"), self.ex("sd/extra")), ("1", True, False))

    def test_mirror_is_skipped_after_failures(self):
        self.mk("sy/a", "1"); self.mk("sd/extra", "e")
        orig = cio.shutil.copyfile
        cio.shutil.copyfile = lambda *a, **k: (_ for _ in ()).throw(OSError("nope"))
        try:
            _, r, _ = self.run_text("T:/sy/* sync mirror => T:/sd")
        finally:
            cio.shutil.copyfile = orig
        self.assertTrue(self.ex("sd/extra")); self.assertEqual(r.total("failed"), 1)

    def test_dry_run_changes_nothing(self):
        self.mk("dr/a")
        self.run_text("T:/dr/* move => T:/o\nT:/dr/* delete", dry=True)
        self.assertTrue(self.ex("dr/a")); self.assertFalse(self.ex("o"))

    def test_zero_matches_warn_or_error(self):
        plan = cio.make_plan(cio.load("T:/none/* delete".replace("T:", self.T)))
        self.assertTrue(plan.warnings and not plan.errors)
        plan = cio.make_plan(cio.load("T:/none/* required delete".replace("T:", self.T)))
        self.assertTrue(plan.errors)

    def test_dest_is_a_file(self):
        self.mk("s/a"); self.mk("blocker")
        plan = cio.make_plan(cio.load("T:/s/* copy => T:/blocker".replace("T:", self.T)))
        self.assertTrue(plan.errors)
        plan = cio.make_plan(cio.load("T:/s/* copy => T:/nope exists".replace("T:", self.T)))
        self.assertTrue(plan.errors)


class Chains(Base):
    def test_first_failure_stops_try_continues(self):
        self.mk("c/a", "1")
        _, r, _ = self.run_text("T:/c/* verify ; copy => T:/cd")
        self.assertEqual((r.total("failed"), self.ex("cd/a")), (1, False))
        _, r, _ = self.run_text("T:/c/* try verify ; copy => T:/cd")
        self.assertEqual((r.total("warn"), r.total("failed"), self.ex("cd/a")), (1, 0, True))

    @unittest.skipIf(os.name == "nt", "uses touch/true")
    def test_run_and_else(self):
        self.mk("c/a", "1")
        _, r, _ = self.run_text("T:/c/* copy ; run 'touch T:/ran.flag' => T:/cd")
        self.assertTrue(self.ex("ran.flag"))
        _, r, _ = self.run_text("T:/c/* verify else run 'touch T:/else.flag' => T:/missing")
        self.assertEqual(r.total("failed"), 1); self.assertTrue(self.ex("else.flag"))
        _, r, _ = self.run_text("T:/c/* copy ; run 'false' => T:/cd2")
        self.assertEqual(r.total("failed"), 1)

    @unittest.skipIf(os.name == "nt", "uses printenv")
    def test_names_reach_commands_through_the_environment(self):
        self.mk("e/a b;c.txt", "1")
        proj = cio.load(f"{self.T}/e/* copy ; run shell 'printf %s \"$CIO_RELATIVE\" > {self.T}/rel.txt' => {self.T}/ed")
        cio.run(cio.make_plan(proj))
        self.assertEqual(self.rd("rel.txt"), "a b;c.txt")

    def test_on_error_stop_and_cancel(self):
        self.mk("oe/a"); self.mk("oe/b")
        _, r, _ = self.run_text("T:/oe/* verify on-error=stop => T:/none")
        self.assertTrue(r.stopped); self.assertEqual((r.exit_code(), r.total("failed")), (3, 1))
        for i in range(50):
            self.mk(f"cn/f{i}", "z" * 1000)
        plan = cio.make_plan(cio.load("T:/cn/* copy => T:/cnd".replace("T:", self.T)))
        c, n = threading.Event(), [0]
        def on(e):
            if e["type"] == "file":
                n[0] += 1
                if n[0] == 5: c.set()
        res = cio.run(plan, cio.RunOptions(), on, c)
        self.assertTrue(res.cancelled); self.assertLess(res.total("ok"), 50); self.assertEqual(res.exit_code(), 3)

    def test_resume(self):
        self.mk("rs/a", "1"); self.mk("rs/b", "2")
        proj = cio.load("T:/rs/* copy => T:/rsd".replace("T:", self.T)); proj.path = os.path.join(self.T, "rs.cio")
        cio.run(cio.make_plan(proj))
        os.remove(os.path.join(self.T, "rsd/a"))
        res = cio.run(cio.make_plan(proj), cio.RunOptions(resume=True))
        self.assertEqual((res.total("skipped"), res.total("ok")), (2, 0)); self.assertFalse(self.ex("rsd/a"))
        self.mk("rs/a", "changed!")                                     # changed source: runs again
        res = cio.run(cio.make_plan(proj), cio.RunOptions(resume=True))
        self.assertEqual(res.total("ok"), 1); self.assertEqual(self.rd("rsd/a"), "changed!")


class Ordering(Base):
    def test_dependencies_follow_read_write_overlap(self):
        self.mk("s/a")
        plan = cio.make_plan(cio.load("""T:/s/* copy => T:/d
T:/d/* move => T:/e
T:/other/* copy => T:/z
T:/s/* copy => T:/y""".replace("T:", self.T)))
        d = [(r.row.index, r.deps, r.batch) for r in plan.rows]
        self.assertEqual(d[1][1], [1]); self.assertEqual(d[2][1], []); self.assertEqual(d[3][1], [])
        self.assertEqual(d[1][2], 2)                                    # read/read (rows 1 and 4) never wait

    def test_prefix_is_not_overlap(self):
        self.assertFalse(cio._overlap("/b/Back", "/b/Backup2"))
        self.assertTrue(cio._overlap("/b/Back", "/b/Back/x"))

    def test_serial_barrier_and_workers(self):
        self.mk("s/a")
        plan = cio.make_plan(cio.load("T:/s/* copy => T:/d1\nT:/q/* serial copy => T:/d2\nT:/s/* copy => T:/d3".replace("T:", self.T)))
        self.assertEqual(plan.rows[1].deps, [1]); self.assertEqual(plan.rows[2].deps, [2])   # row 3 follows row 2, which follows row 1
        self.assertEqual(plan.rows[2].batch, 3)

    def test_copy_then_delete_waits(self):
        self.mk("s/a", "1")
        _, r, _ = self.run_text("T:/s/* copy => T:/d\nT:/s/* delete")
        self.assertEqual((self.rd("d/a"), self.ex("s/a")), ("1", False))


class Elevation(Base):
    """We may already be root, so a permission failure is simulated and the helper is called directly."""

    def setUp(self):
        super().setUp()
        self.orig = (cio.Engine.do_op, cio._launch_elevated, cio._is_admin)
        helper = {"on": False}
        orig = cio.Engine.do_op
        def fake(s, st, rc, src, rel, is_dir):
            if not helper["on"] and st.name == "copy" and rel == "a":
                raise PermissionError(13, "Permission denied")
            return orig(s, st, rc, src, rel, is_dir)
        def launch(i, o):
            helper["on"] = True
            try: cio.elevated_apply(i, o)
            finally: helper["on"] = False
        cio.Engine.do_op, cio._launch_elevated, cio._is_admin = fake, launch, (lambda: False)
        self.addCleanup(lambda: setattr(cio.Engine, "do_op", self.orig[0]))
        self.addCleanup(lambda: (setattr(cio, "_launch_elevated", self.orig[1]), setattr(cio, "_is_admin", self.orig[2])))
        self.mk("e/a", "1"); self.mk("e/b", "2")

    def test_fail_by_default(self):
        _, r, _ = self.run_text("T:/e/* copy => T:/o")
        self.assertEqual((r.total("failed"), r.total("ok"), self.ex("o/a")), (1, 1, False))

    def test_auto_default_and_row_option_retry_elevated(self):
        _, r, _ = self.run_text("default elevate = auto\nT:/e/* copy => T:/o1")
        self.assertEqual((r.total("failed"), r.total("ok"), self.ex("o1/a")), (0, 2, True))
        _, r, _ = self.run_text("T:/e/* copy elevate=auto => T:/o2")
        self.assertEqual((r.total("ok"), self.ex("o2/a")), (2, True))

    @unittest.skipIf(os.name == "nt", "uses true")
    def test_later_steps_run_after_elevated_part(self):
        _, r, _ = self.run_text("default elevate = auto\nT:/e/* copy ; run 'touch T:/after.flag' => T:/o3")
        self.assertEqual((r.total("ok"), self.ex("o3/a"), self.ex("after.flag")), (2, True, True))

    def test_declined_elevation_fails_the_files(self):
        def decline(i, o): raise cio.CioError("declined")
        cio._launch_elevated = decline
        _, r, _ = self.run_text("default elevate = auto\nT:/e/* copy => T:/o4")
        self.assertEqual((r.total("failed"), r.total("ok")), (1, 1))


class Cli(Base):
    def cli(self, *a):
        r = subprocess.run([sys.executable, os.path.join(ROOT, "cio.py"), *a], capture_output=True, text=True, stdin=subprocess.DEVNULL)
        return r.returncode, r.stdout + r.stderr

    def test_commands_and_exit_codes(self):
        self.mk("cli/a.txt", "1")
        P = os.path.join(self.T, "p.cio")
        with open(P, "w") as f:
            f.write(f"{self.T}/cli/* copy => {self.T}/clid\n{self.T}/cli/* delete\n")
        self.assertEqual(self.cli("check", P)[0], 0)
        rc, out = self.cli("plan", P); self.assertEqual(rc, 0); self.assertIn("destructive actions: 1", out)
        rc, out = self.cli("run", P); self.assertEqual(rc, 2); self.assertIn("--yes", out)       # no terminal: needs --yes
        self.assertTrue(self.ex("cli/a.txt"))
        rc, out = self.cli("run", P, "--yes", "-q"); self.assertEqual(rc, 0)
        self.assertEqual((self.ex("clid/a.txt"), self.ex("cli/a.txt")), (True, False))
        with open(P, "w") as f: f.write("x bogus => y\n")
        rc, out = self.cli("check", P); self.assertEqual(rc, 2); self.assertIn("line 1", out)

    def test_failed_files_exit_1_and_json(self):
        self.mk("s/a")
        P = os.path.join(self.T, "p.cio")
        with open(P, "w") as f: f.write(f"{self.T}/s/* verify => {self.T}/none\n")
        rc, out = self.cli("run", P, "--json")
        self.assertEqual(rc, 1)
        evs = [json.loads(l) for l in out.splitlines() if l.startswith("{")]
        self.assertTrue(any(e["type"] == "file" and e["status"] == "failed" for e in evs))

    def test_init_set_row_dry_run(self):
        P = os.path.join(self.T, "n.cio")
        self.assertEqual(self.cli("init", P)[0], 0); self.assertEqual(self.cli("check", P)[0], 0)
        self.assertEqual(self.cli("init", P)[0], 2)                      # never overwrites
        self.mk("s/a")
        Q = os.path.join(self.T, "q.cio")
        with open(Q, "w") as f: f.write(f"{self.T}/s/* copy => $O/one\n{self.T}/s/* copy => $O/two\n")
        rc, out = self.cli("run", Q, "--set", f"O={self.T}/out", "--row", "2", "-q")
        self.assertEqual((rc, self.ex("out/two/a"), self.ex("out/one/a")), (0, True, False))
        self.cli("run", Q, "--set", f"O={self.T}/out2", "--dry-run", "-q"); self.assertFalse(self.ex("out2"))
        self.assertEqual(self.cli("ops")[0], 0)


# ------------------------------------------------------------------------------------------------ GUI
def _gui_module():
    try:
        import tkinter as tk
        r = tk.Tk(); r.destroy()
    except Exception:
        return None
    ld = importlib.machinery.SourceFileLoader("cio_gui", os.path.join(ROOT, "cio.pyw"))
    spec = importlib.util.spec_from_loader("cio_gui", ld)
    mod = importlib.util.module_from_spec(spec)
    ld.exec_module(mod)
    return mod


G = _gui_module()


@unittest.skipIf(G is None, "no tkinter / display")
class Gui(Base):
    def setUp(self):
        super().setUp()
        self.app = G.CioApp()
        self.addCleanup(self.app.withdraw)         # destroy() leaves pending timers that print Tcl errors in a test run
        self.app.update()
        G.messagebox.askyesno = lambda *a, **k: True
        G.messagebox.showerror = lambda *a, **k: None

    def pump(self, n=20):
        for _ in range(n):
            self.app.update(); time.sleep(0.02)

    def lines(self, w):
        return w.get("1.0", "end-1c").split("\n")

    def aligned(self):
        a = self.app
        return len(self.lines(a.src)) == len(self.lines(a.dst)) == len(self.lines(a.gut))

    def wait_idle(self, n=200):
        for _ in range(n):
            self.pump(1)
            if not self.app._running:
                self.pump(8)                                   # the console and gutter refresh on timers
                return
        self.fail("still running")

    def test_rows_stay_locked(self):
        a = self.app
        a._set_content([], [("", "")])
        a.src.focus_force(); a.update()
        a.src.insert("1.0", "one"); a.dst.insert("1.0", "d1")
        a.src.mark_set("insert", "end-1c"); a.src.event_generate("<Return>"); a.src.insert("insert", "two"); self.pump(3)
        self.assertEqual((self.lines(a.src), self.lines(a.dst)), (["one", "two"], ["d1", ""]))
        a.src.mark_set("insert", "2.0"); a.src.event_generate("<Return>"); self.pump(3)        # at column 0: the pair moves down
        self.assertEqual((self.lines(a.src), self.lines(a.dst)), (["one", "", "two"], ["d1", "", ""]))
        a.dst.insert("3.0", "x"); a.src.mark_set("insert", "3.0")
        a.src.event_generate("<BackSpace>"); self.pump(3)                                       # would merge rows: vetoed
        self.assertEqual(len(self.lines(a.src)), 3)
        a.dst.delete("3.0", "3.end"); a.src.mark_set("insert", "2.0")
        a.src.event_generate("<BackSpace>"); self.pump(3)                                       # empty row: removed from both
        self.assertEqual((self.lines(a.src), self.lines(a.dst)), (["one", "two"], ["d1", ""]))
        self.assertTrue(self.aligned())

    def test_multiline_paste_makes_rows(self):
        a = self.app
        a._set_content([], [("", "keep")])
        a.src.insert("1.0", "p1\np2\np3"); self.pump(3)
        self.assertEqual((self.lines(a.src), self.lines(a.dst)), (["p1", "p2", "p3"], ["keep", "", ""]))
        a.dst.insert("3.0", "z")
        a.src.tag_add("sel", "1.0", "3.end"); a.src.delete("sel.first", "sel.last")           # spans rows, dst has text: refused
        self.assertEqual(len(self.lines(a.src)), 3)
        a.dst.delete("3.0", "3.end")
        a.src.delete("sel.first", "sel.last")                                                  # nothing to lose: allowed
        self.assertEqual((self.lines(a.src), self.lines(a.dst)), ([""], ["keep"]))

    def test_undo_redo_and_delete_rows(self):
        a = self.app
        a._set_content([], [("a", "x"), ("b", "y"), ("c", "z")])
        a.src.mark_set("insert", "2.0"); a.src.focus_force(); a.update()
        a.delete_rows(); self.pump(3)
        self.assertEqual((self.lines(a.src), self.lines(a.dst)), (["a", "c"], ["x", "z"]))
        a._do_undo(False); self.pump(3)
        self.assertEqual(self.lines(a.src), ["a", "b", "c"])
        a._do_undo(True); self.pump(3)
        self.assertEqual(self.lines(a.src), ["a", "c"])

    def test_helpers(self):
        a = self.app
        a._set_content([], [("", "")])
        a._append_rows(["'C:\\x y\\z'", "D:\\q"]); self.pump(3)
        self.assertEqual(self.lines(a.src), ["'C:\\x y\\z'", "D:\\q"]); self.assertTrue(self.aligned())
        a.src.mark_set("insert", "2.0"); a.src.focus_force(); a.update()
        a.insert_op("move preserve verify")
        self.assertEqual(self.lines(a.src)[1], "D:\\q move preserve verify")
        a._set_content(["V = 1", "W = $V/x"], [("", "")]); self.pump(3)
        self.assertEqual(a._varnames, ["V", "W"])

    def test_check_plan_run_and_marks(self):
        a = self.app
        self.mk("s/a.txt", "aa"); self.mk("s/b.log", "bb")
        a._set_content([f"D = {self.T}", "default do = copy preserve"], [("$D/s/*.txt", "$D/out"), ("$D/s/*.log delete", ""), ("", "")])
        a.check(); self.pump(3)
        self.assertIn("no problems", a.console.get())
        a.plan_only(); self.wait_idle()
        self.assertIn("destructive actions: 1", a.console.get()); self.assertFalse(self.ex("out"))
        a.run_clicked(); self.wait_idle()
        self.assertEqual((self.ex("out/a.txt"), self.ex("s/b.log")), (True, False))
        self.pump(10)
        self.assertEqual(self.lines(a.gut)[0].split()[-1], "✓")
        a.src.insert("1.0", "bogus "); a.check(); self.pump(3)
        self.assertTrue(a.src.tag_ranges("bad")); self.assertIn("unknown word", a.console.get())

    def test_dry_run_and_stop(self):
        a = self.app
        for i in range(40):
            self.mk(f"s/f{i}", "x" * 100)
        a._set_content([f"D = {self.T}"], [("$D/s/*", "$D/o")])
        a.dry.set(True); a.run_clicked(); self.wait_idle()
        self.assertFalse(self.ex("o"))
        a.dry.set(False)
        a.run_clicked()
        for _ in range(100):
            self.pump(1)
            if a._cancel is not None and a._running:
                a.stop(); break
        self.wait_idle()

    def test_ask_dialog_answers_worker(self):
        a = self.app
        self.mk("s/a", "new"); self.mk("d/a", "old")
        a._set_content([f"D = {self.T}"], [("$D/s/* copy conflict=ask", "$D/d")])
        def fake(src, dest, box, done):
            box["ans"] = "rename"; done.set()
        a._ask_dialog = fake
        a.run_clicked(); self.wait_idle()
        self.assertEqual(self.rd("d/a (1)"), "new")

    def test_save_open_roundtrip_and_title(self):
        a = self.app
        a._set_content(["V = 1"], [("x/* copy", "$V/o"), ("# note", ""), ("y/* delete", "")])
        a.path = os.path.join(self.T, "p.cio")
        self.assertTrue(a.save()); self.assertFalse(a._dirty())
        b = G.CioApp(a.path); self.addCleanup(b.withdraw); b.update()
        self.assertEqual(b.compose()[0], a.compose()[0])
        a.src.insert("1.0", "z"); self.assertTrue(a._dirty())

    def test_fallback_theme_builds(self):
        saved = G.gui_theme
        G.gui_theme = None
        try:
            app = G.CioApp(); app.update(); app.withdraw()
        finally:
            G.gui_theme = saved


if __name__ == "__main__":
    unittest.main(verbosity=1)
