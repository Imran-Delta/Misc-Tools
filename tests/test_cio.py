"""
Test suite for cio.py.

Organised to match the corrections listed in cio.py's own module docstring
- each SPEC FIX has at least one test that would fail if the fix were
reverted to the spec's literal wording, not just a test that happens to
pass either way. File-mutating tests use tempfile.TemporaryDirectory and
real (small) files - no mocked filesystem - since these are exactly the
"mission-critical" paths (does a failed move actually keep your source
file?) where a mock could hide a real bug.

Run with:  python3 -m pytest test_cio.py -v
"""
import os
import json
import hashlib
import argparse
import threading
from pathlib import Path

import pytest

import cio


# =============================================================================
# helpers
# =============================================================================

def mk(root: str, rel: str, content: str = "x") -> str:
    p = os.path.join(root, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w") as f:
        f.write(content)
    return p


@pytest.fixture
def tmp(tmp_path: Path) -> str:
    return str(tmp_path)


def run_pairs(pairs, control, **engine_kwargs) -> "cio.RunResult":
    cio.resolve_pairs(pairs, control)
    engine = cio.CioEngine(cio.Project(control, pairs), on_log=lambda m: None, **engine_kwargs)
    return engine.run()


# =============================================================================
# Lexer
# =============================================================================

class TestLexer:
    def test_comment_stripped_outside_quotes(self):
        assert cio.strip_comment("copy # trailing") == "copy "

    def test_comment_not_stripped_inside_quotes(self):
        assert cio.strip_comment('"a # b" copy') == '"a # b" copy'

    def test_semicolon_glued_to_word_is_own_token(self):
        toks = [t.text for t in cio.tokenize("fail=true; skip")]
        assert toks == ["fail=true", ";", "skip"]

    def test_quoted_windows_path_backslash_preserved(self):
        toks = cio.tokenize(r'"C:\Projects\*.log" copy')
        assert toks[0].text == r"C:\Projects\*.log"

    def test_quoted_value_glued_to_prefix_keeps_spaces(self):
        toks = cio.tokenize('VAR="Vacation Pics"')
        assert toks[0].text == "VAR=Vacation Pics"

    def test_unrecognised_escape_passes_through_literally(self):
        # \P is not \" or \\, so both chars must survive unchanged - a
        # strict "bad escape" error here would break every Windows path
        # example in the spec.
        toks = cio.tokenize(r'"C:\Projects"')
        assert toks[0].text == r"C:\Projects"

    def test_continuation_strips_leading_ws_of_next_line_only(self):
        out = cio.join_continuations("move preserve \\\n  fail=true\nsecond")
        assert out == ["move preserve fail=true", "second"]

    def test_var_equals_fully_quoted_is_not_the_marker(self):
        # "VAR=foo" (whole token quoted) must NOT be treated as the VAR=
        # marker - unquoted_at() must distinguish this from an unquoted
        # VAR=foo token.
        line = '"src" copy "VAR=foo"'
        toks = cio.tokenize(line)
        var_tok = toks[2]
        assert var_tok.text == "VAR=foo"
        assert not cio.unquoted_at(line, var_tok.start, "VAR=")


# =============================================================================
# Control Group parser + SPEC FIX #4 (create-options), #5 (glob), #6 (GLOBAL)
# =============================================================================

class TestControlGroup:
    def test_var_def_and_create_no_semicolon_required(self, tmp):
        # SPEC FIX #4: spec's own example omits the ';' the formal grammar
        # would require before the first create-option.
        cg = cio.parse_control_lines([
            f"@{tmp}/Backups VAR=Bkp",
            "@$Bkp create create_skip",
        ])
        assert cg.aliases["Bkp"] == os.path.join(tmp, "Backups")
        assert cg.creates[0].options.mode == "skip"

    def test_str_var_skips_expansion(self, tmp):
        os.environ["CIO_TEST_XYZ"] = "should-not-appear"
        cg = cio.parse_control_lines(["@%CIO_TEST_XYZ% STR=Literal"])
        assert cg.aliases["Literal"] == "%CIO_TEST_XYZ%"

    def test_default_conflict(self):
        cg = cio.parse_control_lines(["DEFAULT conflict=rename"])
        assert cg.default_conflict == "rename"

    def test_default_conflict_builtin_default_is_skip(self):
        cg = cio.parse_control_lines([])
        assert cg.default_conflict == "skip"

    def test_noparallel_source_and_dest(self):
        cg = cio.parse_control_lines([
            "NOPARALLEL source=C:\\Projects",
            "NOPARALLEL dest=D:\\Out",
        ])
        assert cg.noparallel_source == ["C:\\Projects"]
        assert cg.noparallel_dest == ["D:\\Out"]

    def test_global_fail_stop(self):
        # SPEC FIX #6: spelled fail_stop=, not fail=, to avoid colliding
        # with the operation-scope fail=true (opposite meaning).
        cg = cio.parse_control_lines(["GLOBAL fail_stop=true"])
        assert cg.fail_stop is True

    def test_unrecognised_line_raises(self):
        with pytest.raises(cio.ParseError):
            cio.parse_control_lines(["this is not valid"])

    def test_glob_zero_matches_is_hard_error_for_var_def(self, tmp):
        # SPEC FIX #5: no silent fallback to the raw (asterisk-containing)
        # string. Resolution is eager (@ expressions "are resolved
        # immediately" per spec), so this fires during parsing itself.
        with pytest.raises(cio.ResolutionError):
            cio.parse_control_lines([f"@{tmp}/nothing_here_* VAR=X"])

    def test_glob_ambiguous_match_is_hard_error(self, tmp):
        os.makedirs(f"{tmp}/driveA")
        os.makedirs(f"{tmp}/driveB")
        with pytest.raises(cio.ResolutionError):
            cio.parse_control_lines([f"@{tmp}/drive* VAR=X"])

    def test_create_target_is_never_globbed(self, tmp):
        # SPEC FIX #5: a 'create' path-expr must be usable even though it
        # doesn't exist yet and may contain characters that would look like
        # glob metacharacters (here '[1]') if evaluated - it's always
        # literal. Uses create-dir's own path-expr directly (no VAR= step)
        # so the VAR= assignment's own glob-check (appropriate there,
        # since VAR= means "locate something existing") doesn't confound
        # what's being tested here.
        cg = cio.parse_control_lines([f"@{tmp}/Backups[1] create"])
        cio.resolve_control(cg)
        assert os.path.isdir(f"{tmp}/Backups[1]")

    def test_create_file_in_the_way_default_raises(self, tmp):
        open(f"{tmp}/blocked", "w").write("x")
        cg = cio.parse_control_lines([f"@{tmp}/blocked VAR=X", "@$X create"])
        with pytest.raises(cio.CioError):
            cio.resolve_control(cg)

    def test_create_rename_moves_blocking_file_aside(self, tmp):
        open(f"{tmp}/blocked", "w").write("original")
        cg = cio.parse_control_lines([f"@{tmp}/blocked VAR=X", "@$X create create_rename"])
        cio.resolve_control(cg)
        assert os.path.isdir(f"{tmp}/blocked")
        assert open(f"{tmp}/blocked (1)").read() == "original"

    def test_trailing_tokens_after_var_def_rejected(self, tmp):
        # The exact typo the tests above originally made: VAR= and create
        # combined on one line used to silently drop the 'create' half.
        with pytest.raises(cio.ParseError):
            cio.parse_control_lines([f"@{tmp}/x VAR=Bkp create"])


# =============================================================================
# Source / Dest line parser
# =============================================================================

class TestSourceDest:
    def test_var_extracted_from_end_of_line(self):
        src, actions, var = cio.parse_source_line(
            'src sudo move preserve fail=true; skip VAR=logs', 1)
        assert var == "logs"
        assert [a.name for a in actions] == ["move", "skip"]
        assert actions[0].elevate == "sudo"
        assert actions[0].fail_ok is True
        assert actions[0].options == {"preserve": True}

    def test_dest_subpath_mismatch_raises(self):
        with pytest.raises(cio.ResolutionError):
            cio.build_pair('src copy VAR=logs', '$Bkp other', 1)

    def test_dest_subpath_match_with_quotes_and_spaces_ok(self):
        pair = cio.build_pair('src copy VAR="Vacation Pics"', '$Media "Vacation Pics"', 1)
        assert pair.dest_subpath == "Vacation Pics"

    def test_needs_dest_but_dest_is_dash_raises(self):
        with pytest.raises(cio.ParseError):
            cio.build_pair('src copy', '-', 1)

    def test_no_dest_needed_dest_dash_ok(self):
        pair = cio.build_pair('src delete', '-', 1)
        assert pair.dest_is_none is True

    def test_external_command_arg_parsing(self):
        _src, actions, _var = cio.parse_source_line(
            'src copy; || arg:"echo hi"', 1)
        assert actions[1].trigger == "||"
        assert actions[1].cmd == "echo hi"

    def test_and_or_without_arg_is_error(self):
        with pytest.raises(cio.ParseError):
            cio.parse_source_line('src copy; || copy', 1)


# =============================================================================
# Dependency graph - SPEC FIX #1 (no symmetric cycle) and #2 (NOPARALLEL barrier)
# =============================================================================

class TestDependencyGraph:
    def test_siblings_sharing_exact_dest_dir_do_not_cycle(self, tmp):
        os.makedirs(f"{tmp}/A"); os.makedirs(f"{tmp}/B")
        mk(tmp, "A/f1.txt"); mk(tmp, "B/f2.txt")
        cg = cio.parse_control_lines([f"@{tmp}/Bkp VAR=Bkp"])
        cio.resolve_control(cg)
        pairs = [
            cio.build_pair(f'"{tmp}/A/*" copy VAR=shared', '$Bkp shared', 1),
            cio.build_pair(f'"{tmp}/B/*" copy VAR=shared', '$Bkp shared', 2),
        ]
        cio.resolve_pairs(pairs, cg)
        deps = cio.build_dependency_graph(pairs, cg)
        # must be resolvable (no cycle) - this raises if it isn't
        batches = cio.topological_batches(deps, len(pairs))
        assert batches == [[0], [1]]

    def test_nested_dest_depends_on_earlier_only(self, tmp):
        os.makedirs(f"{tmp}/A"); os.makedirs(f"{tmp}/B")
        mk(tmp, "A/f1.txt"); mk(tmp, "B/f2.txt")
        cg = cio.parse_control_lines([f"@{tmp}/Bkp VAR=Bkp"])
        cio.resolve_control(cg)
        pairs = [
            cio.build_pair(f'"{tmp}/A/*" copy VAR=shared', '$Bkp shared', 1),
            cio.build_pair(f'"{tmp}/B/*" copy VAR="shared/nested"', '$Bkp "shared/nested"', 2),
        ]
        cio.resolve_pairs(pairs, cg)
        deps = cio.build_dependency_graph(pairs, cg)
        assert deps[1] == {0}
        assert deps[0] == set()

    def test_noparallel_is_a_full_barrier(self, tmp):
        # A pair AFTER a NOPARALLEL-tagged pair, with NO directory overlap,
        # must still be forced to wait - "depends on all previous nodes"
        # alone (the literal spec wording) would not achieve this.
        for d in ("A", "B"):
            os.makedirs(f"{tmp}/{d}")
            mk(tmp, f"{d}/f.txt")
        cg = cio.parse_control_lines([
            f"@{tmp}/Bkp VAR=Bkp",
            f"NOPARALLEL dest={tmp}/Bkp/np",
        ])
        cio.resolve_control(cg)
        pairs = [
            cio.build_pair(f'"{tmp}/A/*" copy VAR=np', '$Bkp np', 1),
            cio.build_pair(f'"{tmp}/B/*" copy VAR=unrelated', '$Bkp unrelated', 2),
        ]
        cio.resolve_pairs(pairs, cg)
        deps = cio.build_dependency_graph(pairs, cg)
        batches = cio.topological_batches(deps, len(pairs))
        assert batches == [[0], [1]]

    def test_unrelated_dirs_run_in_same_batch(self, tmp):
        for d in ("A", "B"):
            os.makedirs(f"{tmp}/{d}")
            mk(tmp, f"{d}/f.txt")
        cg = cio.parse_control_lines([f"@{tmp}/Bkp VAR=Bkp"])
        cio.resolve_control(cg)
        pairs = [
            cio.build_pair(f'"{tmp}/A/*" copy VAR=x', '$Bkp x', 1),
            cio.build_pair(f'"{tmp}/B/*" copy VAR=y', '$Bkp y', 2),
        ]
        cio.resolve_pairs(pairs, cg)
        deps = cio.build_dependency_graph(pairs, cg)
        assert cio.topological_batches(deps, len(pairs)) == [[0, 1]]


# =============================================================================
# Engine: operations
# =============================================================================

class TestOperations:
    def test_copy_preserves_directory_structure(self, tmp):
        mk(tmp, "src/a/1.txt", "one")
        mk(tmp, "src/b/2.txt", "two")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" copy', '$Dst out', 1)]
        res = run_pairs(pairs, cg)
        assert res.succeeded == 2 and res.failed == 0
        assert open(f"{tmp}/dst/out/a/1.txt").read() == "one"

    def test_copy_flat_ignores_structure(self, tmp):
        mk(tmp, "src/a/1.txt", "one")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" copy flat', '$Dst out', 1)]
        run_pairs(pairs, cg)
        assert os.path.exists(f"{tmp}/dst/out/1.txt")

    def test_move_never_deletes_source_on_failed_verify(self, tmp, monkeypatch):
        srcfile = mk(tmp, "src/f.txt", "important")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" move checksum', '$Dst out', 1)]
        cio.resolve_pairs(pairs, cg)
        engine = cio.CioEngine(cio.Project(cg, pairs), on_log=lambda m: None)
        engine._compare = lambda src, dest, checksum: (False, "simulated corruption")
        res = engine.run()
        assert res.failed == 1
        assert os.path.exists(srcfile), "source must survive a failed verification"

    def test_move_deletes_source_on_success(self, tmp):
        srcfile = mk(tmp, "src/f.txt", "data")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" move checksum', '$Dst out', 1)]
        res = run_pairs(pairs, cg)
        assert res.succeeded == 1
        assert not os.path.exists(srcfile)
        assert open(f"{tmp}/dst/out/f.txt").read() == "data"

    def test_conflict_rename_keeps_both_files(self, tmp):
        mk(tmp, "src/f.txt", "NEW")
        mk(tmp, "dst/f.txt", "OLD")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" copy conflict=rename', '$Dst', 1)]
        run_pairs(pairs, cg)
        assert open(f"{tmp}/dst/f.txt").read() == "OLD"
        assert open(f"{tmp}/dst/f (1).txt").read() == "NEW"

    def test_conflict_skip_leaves_existing_untouched(self, tmp):
        mk(tmp, "src/f.txt", "NEW")
        mk(tmp, "dst/f.txt", "OLD")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" copy conflict=skip', '$Dst', 1)]
        run_pairs(pairs, cg)
        assert open(f"{tmp}/dst/f.txt").read() == "OLD"

    def test_conflict_overwrite(self, tmp):
        mk(tmp, "src/f.txt", "NEW")
        mk(tmp, "dst/f.txt", "OLD")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" copy conflict=overwrite', '$Dst', 1)]
        run_pairs(pairs, cg)
        assert open(f"{tmp}/dst/f.txt").read() == "NEW"

    def test_hardlink(self, tmp):
        srcfile = mk(tmp, "src/f.txt", "data")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" hardlink', '$Dst', 1)]
        run_pairs(pairs, cg)
        assert os.path.samefile(srcfile, f"{tmp}/dst/f.txt")

    def test_symlink(self, tmp):
        srcfile = mk(tmp, "src/f.txt", "data")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" symlink', '$Dst', 1)]
        run_pairs(pairs, cg)
        assert os.path.islink(f"{tmp}/dst/f.txt")
        assert os.readlink(f"{tmp}/dst/f.txt") == srcfile

    def test_delete(self, tmp):
        f = mk(tmp, "src/f.txt", "gone-soon")
        cg = cio.parse_control_lines([])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src/f.txt" delete', '-', 1)]
        run_pairs(pairs, cg)
        assert not os.path.exists(f)

    def test_verify_size_mismatch_fails(self, tmp):
        mk(tmp, "src/f.txt", "aaaaa")
        mk(tmp, "dst/f.txt", "bb")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" verify', '$Dst', 1)]
        res = run_pairs(pairs, cg)
        assert res.failed == 1

    def test_rename_regex(self, tmp):
        mk(tmp, "src/report.tmp", "data")
        cg = cio.parse_control_lines([])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(
            f'"{tmp}/src/report.tmp" rename pattern="^(.*)\\.tmp$" replacement="\\1.bak"', '-', 1)]
        run_pairs(pairs, cg)
        assert os.path.exists(f"{tmp}/src/report.bak")
        assert not os.path.exists(f"{tmp}/src/report.tmp")

    def test_sync_copies_missing_and_changed(self, tmp):
        mk(tmp, "src/new.txt", "new")
        mk(tmp, "src/changed.txt", "changed-content")
        mk(tmp, "dst/changed.txt", "old")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" sync', '$Dst', 1)]
        run_pairs(pairs, cg)
        assert open(f"{tmp}/dst/new.txt").read() == "new"
        assert open(f"{tmp}/dst/changed.txt").read() == "changed-content"

    def test_sync_mirror_deletes_extras(self, tmp):
        mk(tmp, "src/keep.txt", "k")
        mk(tmp, "dst/keep.txt", "old")
        mk(tmp, "dst/stale.txt", "stale")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" sync mirror', '$Dst', 1)]
        run_pairs(pairs, cg)
        assert not os.path.exists(f"{tmp}/dst/stale.txt")

    def test_hash_output_file(self, tmp):
        mk(tmp, "src/a.txt", "hello")
        cg = cio.parse_control_lines([])
        cio.resolve_control(cg)
        outp = f"{tmp}/hashes.txt"
        pairs = [cio.build_pair(f'"{tmp}/src/a.txt" hash output="{outp}"', '-', 1)]
        run_pairs(pairs, cg)
        assert hashlib.sha256(b"hello").hexdigest() in open(outp).read()

    def test_skip_operation_always_succeeds(self, tmp):
        mk(tmp, "src/f.txt", "x")
        cg = cio.parse_control_lines([])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src/f.txt" skip', '-', 1)]
        res = run_pairs(pairs, cg)
        assert res.succeeded == 1


# =============================================================================
# SPEC FIX #3: $e cleared on any success, not just via a || handler
# =============================================================================

class TestErrorStateModel:
    def test_success_after_fail_true_clears_e_before_handler(self, tmp):
        mk(tmp, "src/f.txt", "data")
        marker = f"{tmp}/marker.txt"
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        line = f'"{tmp}/src/f.txt" verify fail=true; copy; || arg:"echo x > \\"{marker}\\""'
        pairs = [cio.build_pair(line, '$Dst', 1)]
        res = run_pairs(pairs, cg)
        assert res.succeeded == 1
        assert not os.path.exists(marker), \
            "|| handler fired despite an intervening successful copy (\\$e leaked)"

    def test_handler_fires_when_e_genuinely_still_set(self, tmp):
        # sanity check the other direction: if the LAST attempted operation
        # actually failed (no intervening success), the handler must fire.
        cg = cio.parse_control_lines([])
        cio.resolve_control(cg)
        marker = f"{tmp}/marker.txt"
        pair = cio.Pair(
            line_no=1, source_raw="x", dest_raw="-", source_pattern="x",
            actions=[
                cio.OperationAction(elevate=None, name="verify", options={}, fail_ok=True),
                cio.ExternalCommand(trigger="||", cmd=f'echo x > "{marker}"'),
            ],
            var_literal=None, dest_base_var=None, dest_subpath=None,
            dest_create=None, dest_is_none=True, needs_dest=False,
            matched_files=[], base_dir=tmp,
        )
        engine = cio.CioEngine(cio.Project(cg, [pair]), on_log=lambda m: None)
        status = engine._run_file_chain(pair, f"{tmp}/nonexistent_for_verify.txt", 1)
        assert status == "failed"
        assert os.path.exists(marker), "|| handler should fire when the chain truly ended in failure"


# =============================================================================
# Resume log
# =============================================================================

class TestResume:
    def test_resume_skips_previously_completed_files(self, tmp):
        mk(tmp, "src/a.txt", "a")
        mk(tmp, "src/b.txt", "b")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        logpath = f"{tmp}/resume.jsonl"

        pairs1 = [cio.build_pair(f'"{tmp}/src" copy', '$Dst', 1)]
        cio.resolve_pairs(pairs1, cg)
        cio.CioEngine(cio.Project(cg, pairs1), on_log=lambda m: None,
                      resume=True, log_path=logpath).run()
        os.remove(f"{tmp}/dst/a.txt")  # tamper, to prove resume trusts the log

        pairs2 = [cio.build_pair(f'"{tmp}/src" copy', '$Dst', 1)]
        cio.resolve_pairs(pairs2, cg)
        res2 = cio.CioEngine(cio.Project(cg, pairs2), on_log=lambda m: None,
                              resume=True, log_path=logpath).run()
        assert res2.skipped == 2
        assert not os.path.exists(f"{tmp}/dst/a.txt")

    def test_resume_log_is_valid_jsonl(self, tmp):
        mk(tmp, "src/a.txt", "a")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        logpath = f"{tmp}/resume.jsonl"
        pairs = [cio.build_pair(f'"{tmp}/src" copy', '$Dst', 1)]
        cio.resolve_pairs(pairs, cg)
        cio.CioEngine(cio.Project(cg, pairs), on_log=lambda m: None,
                      resume=True, log_path=logpath).run()
        lines = open(logpath).read().splitlines()
        assert len(lines) == 1
        entry = json.loads(lines[0])
        assert entry["status"] == "success" and entry["pair"] == 1


# =============================================================================
# Concurrency / thread safety
# =============================================================================

class TestConcurrency:
    def test_file_level_parallelism_within_a_single_pair(self, tmp):
        for i in range(20):
            mk(tmp, f"src/f{i}.txt", str(i))
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" copy', '$Dst', 1)]
        res = run_pairs(pairs, cg, threads=8)
        assert res.succeeded == 20
        assert len(os.listdir(f"{tmp}/dst")) == 20

    def test_nested_dependency_order_holds_under_threads(self, tmp):
        for i in range(10):
            mk(tmp, f"A/f{i}.txt", "a")
        for i in range(10):
            mk(tmp, f"B/f{i}.txt", "b")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [
            cio.build_pair(f'"{tmp}/A" copy VAR=shared', '$Dst shared', 1),
            cio.build_pair(f'"{tmp}/B" copy VAR="shared/nested"', '$Dst "shared/nested"', 2),
        ]
        res = run_pairs(pairs, cg, threads=8)
        assert res.succeeded == 20
        assert len(os.listdir(f"{tmp}/dst/shared/nested")) == 10

    def test_log_output_not_interleaved_under_threads(self, tmp):
        for i in range(30):
            mk(tmp, f"src/f{i}.txt", "x")
        cg = cio.parse_control_lines([f"@{tmp}/dst VAR=Dst"])
        cio.resolve_control(cg)
        pairs = [cio.build_pair(f'"{tmp}/src" copy', '$Dst', 1)]
        cio.resolve_pairs(pairs, cg)
        lines = []
        lock = threading.Lock()
        def on_log(m):
            with lock:
                lines.append(m)
        engine = cio.CioEngine(cio.Project(cg, pairs), on_log=on_log, threads=8)
        engine.run()
        copy_lines = [l for l in lines if l.strip().startswith("copy:")]
        assert len(copy_lines) == 30
        for l in copy_lines:
            assert l.count("copy:") == 1  # never two log calls glued together


# =============================================================================
# TOML round-trip / GUI pane parsing
# =============================================================================

class TestProjectFormats:
    def test_toml_round_trip(self, tmp):
        control_lines = [f"@{tmp}/dst VAR=Dst", "DEFAULT conflict=skip"]
        pair_lines = [(f'"{tmp}/src/*.txt" copy VAR=out', '$Dst out')]
        path = f"{tmp}/p.toml"
        cio.write_project_toml(control_lines, pair_lines, path)
        project = cio.parse_project_toml(path)
        assert project.control.default_conflict == "skip"
        assert project.pairs[0].dest_subpath == "out"

    def test_panes_pair_by_position_ignoring_comments(self, tmp):
        mk(tmp, "A/f.txt"); mk(tmp, "B/f.txt")
        control_text = f"@{tmp}/dst VAR=Dst"
        source_text = f"# group 1\n\"{tmp}/A/*\" copy VAR=a\n\"{tmp}/B/*\" copy VAR=b"
        dest_text = "$Dst a\n$Dst b"
        project = cio.parse_project_panes(control_text, source_text, dest_text)
        assert len(project.pairs) == 2
        assert project.pairs[0].dest_subpath == "a"
        assert project.pairs[1].dest_subpath == "b"

    def test_panes_mismatched_counts_raise(self):
        with pytest.raises(cio.ParseError):
            cio.parse_project_panes("", "a copy\nb copy", "$X y")


# =============================================================================
# CLI (callback-driven, as cio_gui uses it)
# =============================================================================

class TestCli:
    def test_cmd_run_via_callbacks(self, tmp):
        mk(tmp, "src/a.log", "x")
        cg_path = f"{tmp}/p.toml"
        cio.write_project_toml(
            [f"@{tmp}/dst VAR=Bkp"],
            [(f'"{tmp}/src/*.log" copy', '$Bkp logs')],
            cg_path)
        ns = argparse.Namespace(project=cg_path, var=None, dry_run=False,
                                 resume=False, threads=2, log=None, yes=True)
        logs = []
        code, result = cio.cmd_run(ns, on_log=logs.append)
        assert code == 0
        assert result.succeeded == 1
        assert any("copy:" in l for l in logs)

    def test_cmd_validate_invalid_project(self, tmp):
        bad_path = f"{tmp}/bad.toml"
        with open(bad_path, "w") as f:
            f.write("[control]\nlines = ['not a valid line']\n")
        ns = argparse.Namespace(project=bad_path, var=None)
        code, project = cio.cmd_validate(ns)
        assert code == 1 and project is None

    def test_cmd_ops_lists_all_operations(self):
        logs = []
        cio.cmd_ops(on_log=logs.append)
        text = "\n".join(logs)
        for op in cio.VALID_OPERATIONS:
            assert op in text
