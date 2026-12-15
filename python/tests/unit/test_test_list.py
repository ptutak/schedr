"""The refactors' safety net: the tests before a step are the tests after it (plan/1.5.2.toml)."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from functools import lru_cache
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "scripts" / "test_list.py"


@lru_cache(maxsize=1)
def safety() -> ModuleType:
    """Load scripts/test_list.py."""
    spec = importlib.util.spec_from_file_location("test_list", SCRIPT)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {SCRIPT}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def suite(
    cases: dict[str, bool], status: str = "listed", package: str = "schedr-fd"
) -> dict[str, object]:
    """A nextest suite listing `cases` (name: ignored), as `--run-ignored all` lists them."""
    return {
        "package-name": package,
        "status": status,
        "testcases": {
            name: {"kind": "test", "ignored": ignored, "filter-match": {"status": "matches"}}
            for name, ignored in cases.items()
        },
    }


LISTING = {
    "rust-build-meta": {},
    "test-count": 3,
    "rust-suites": {
        "schedr-fd": suite({"tests::copies": False, "tests::slow": True}),
        "schedr::stress": suite({"scenario_1": False}, package="schedr"),
    },
}


# --- Rust's list -------------------------------------------------------------------------------


def test_rust_tests_are_named_by_binary_and_test_with_whether_ignored() -> None:
    assert safety().rust_tests(LISTING) == {
        "rust schedr-fd tests::copies": [],
        "rust schedr-fd tests::slow": ["ignored"],
        "rust schedr::stress scenario_1": [],
    }


def test_a_listing_of_another_format_or_none_is_refused_by_name() -> None:
    module = safety()
    with pytest.raises(module.SafetyError, match="rust-suites"):
        module.rust_tests({"suites": {}})
    with pytest.raises(module.SafetyError, match="rust-suites"):
        module.rust_tests({"rust-suites": {}})
    with pytest.raises(module.SafetyError, match="`schedr-fd` has no `testcases`"):
        module.rust_tests({"rust-suites": {"schedr-fd": {"status": "listed"}}})


def test_a_suite_nextest_skipped_fails_rather_than_dropping_its_tests() -> None:
    module = safety()
    listing = {"rust-suites": {"schedr-fd": suite({"tests::a": False}, status="skipped")}}
    with pytest.raises(module.SafetyError, match="didn't list the suite `schedr-fd`"):
        module.rust_tests(listing)


def test_a_test_without_its_ignored_field_or_filtered_out_fails() -> None:
    module = safety()
    missing = {"rust-suites": {"a": {"status": "listed", "testcases": {"t": {"kind": "test"}}}}}
    with pytest.raises(module.SafetyError, match="`a t` has no `ignored` field"):
        module.rust_tests(missing)
    case = {"ignored": False, "filter-match": {"status": "mismatch", "reason": "expression"}}
    filtered = {"rust-suites": {"a": {"status": "listed", "testcases": {"t": case}}}}
    with pytest.raises(module.SafetyError, match="filtered out `a t`"):
        module.rust_tests(filtered)
    unmarked = {"rust-suites": {"a": {"status": "listed", "testcases": {"t": {"ignored": False}}}}}
    with pytest.raises(module.SafetyError, match="filtered out `a t`: None"):
        module.rust_tests(unmarked)


# --- Python's collection, as plain data and for real --------------------------------------------


def test_python_tests_keep_what_holds_each_back() -> None:
    collected = [
        ("python/tests/unit/test_a.py::test_x", ["skip"]),
        ("python/tests/unit/test_a.py::test_y", []),
    ]
    assert safety().python_tests(collected) == {
        "python python/tests/unit/test_a.py::test_x": ["skip"],
        "python python/tests/unit/test_a.py::test_y": [],
    }


def test_python_tests_refuse_a_mark_they_dont_know_and_a_test_seen_twice() -> None:
    module = safety()
    with pytest.raises(module.SafetyError, match="unknown here"):
        module.python_tests([("t.py::x", ["parametrize"])])
    with pytest.raises(module.SafetyError, match=r"`t\.py::x` twice"):
        module.python_tests([("t.py::x", ["skip"]), ("t.py::x", [])])


def test_collected_items_refuse_malformed_entries() -> None:
    module = safety()
    assert module.collected_items({"items": [["t.py::x", ["skip"]]]}) == [("t.py::x", ["skip"])]
    with pytest.raises(module.SafetyError, match="malformed item"):
        module.collected_items({"items": [["t.py::x"]]})
    with pytest.raises(module.SafetyError, match="malformed marks"):
        module.collected_items({"items": [["t.py::x", "skip"]]})
    with pytest.raises(module.SafetyError, match="no `items`"):
        module.collected_items({})


def project(tmp_path: Path, files: dict[str, str]) -> Path:
    """A tree with `python/tests` and `examples`, as the collection reads it."""
    for name, text in files.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return tmp_path


def collect(where: Path) -> tuple[int, list[list[object]], str]:
    """The script's collection run in `where`: exit code, items, stderr."""
    out = where / "out.json"
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "_collect-python", str(out)],
        cwd=where,
        capture_output=True,
        text=True,
        check=False,
    )
    items = json.loads(out.read_text())["items"] if out.exists() else []
    return done.returncode, items, done.stderr


def test_the_collection_reads_examples_and_evaluates_skips_as_pytest_does(tmp_path: Path) -> None:
    code, items, err = collect(
        project(
            tmp_path,
            {
                "python/tests/test_a.py": (
                    "import unittest\n"
                    "import pytest\n"
                    "def test_plain(): pass\n"
                    "@pytest.mark.skipif(False, reason='never')\n"
                    "def test_guard_off(): pass\n"
                    "@pytest.mark.skipif(True, reason='always')\n"
                    "def test_guard_on(): pass\n"
                    "@pytest.mark.xfail(reason='known')\n"
                    "def test_known(): pass\n"
                    "@pytest.mark.xfail(False, reason='not here')\n"
                    "def test_known_elsewhere(): pass\n"
                    "class TestOld(unittest.TestCase):\n"
                    "    @unittest.skip('old')\n"
                    "    def test_skipped(self): pass\n"
                    "    @unittest.expectedFailure\n"
                    "    def test_failing(self): pass\n"
                    "@unittest.skip('all of it')\n"
                    "class TestGone(unittest.TestCase):\n"
                    "    def test_any(self): pass\n"
                    "@unittest.expectedFailure\n"
                    "class TestBroken(unittest.TestCase):\n"
                    "    def test_any(self): pass\n"
                ),
                "examples/test_example.py": "def test_example(): pass\n",
            },
        )
    )
    assert code == 0, err
    assert {str(n): m for n, m in items} == {
        "python/tests/test_a.py::test_plain": [],
        "python/tests/test_a.py::test_guard_off": [],
        "python/tests/test_a.py::test_guard_on": ["skip"],
        "python/tests/test_a.py::test_known": ["xfail"],
        "python/tests/test_a.py::test_known_elsewhere": [],
        "python/tests/test_a.py::TestOld::test_skipped": ["skip"],
        "python/tests/test_a.py::TestOld::test_failing": ["xfail"],
        "python/tests/test_a.py::TestGone::test_any": ["skip"],
        "python/tests/test_a.py::TestBroken::test_any": ["xfail"],
        "examples/test_example.py::test_example": [],
    }


def test_a_module_skipped_whole_fails_the_collection(tmp_path: Path) -> None:
    code, _, err = collect(
        project(
            tmp_path,
            {
                "python/tests/test_a.py": "def test_a(): pass\n",
                "examples/test_b.py": (
                    "import pytest\npytest.skip('gone', allow_module_level=True)\n"
                    "def test_b(): pass\n"
                ),
            },
        )
    )
    assert code == 1
    assert "skipped whole: examples/test_b.py" in err


def test_a_deselected_test_fails_the_collection(tmp_path: Path) -> None:
    code, _, err = collect(
        project(
            tmp_path,
            {
                "python/tests/test_a.py": "def test_a(): pass\ndef test_b(): pass\n",
                "examples/test_c.py": "def test_c(): pass\n",
                "conftest.py": (
                    "def pytest_collection_modifyitems(config, items):\n"
                    "    gone = [i for i in items if i.name == 'test_b']\n"
                    "    items[:] = [i for i in items if i.name != 'test_b']\n"
                    "    config.hook.pytest_deselected(items=gone)\n"
                ),
            },
        )
    )
    assert code == 1
    assert "deselected: python/tests/test_a.py::test_b" in err


def test_a_test_dropped_without_a_word_fails_the_collection(tmp_path: Path) -> None:
    code, _, err = collect(
        project(
            tmp_path,
            {
                "python/tests/test_a.py": "def test_a(): pass\ndef test_b(): pass\n",
                "examples/test_c.py": "def test_c(): pass\n",
                "conftest.py": (
                    "def pytest_collection_modifyitems(config, items):\n"
                    "    items[:] = [i for i in items if i.name != 'test_b']\n"
                ),
            },
        )
    )
    assert code == 1
    assert "dropped from the collection: python/tests/test_a.py::test_b" in err


def test_a_collection_error_fails_and_says_what_ui_tests_need(tmp_path: Path) -> None:
    code, _, err = collect(
        project(
            tmp_path,
            {"python/tests/test_a.py": "import no_such_module\n", "examples/test_b.py": ""},
        )
    )
    assert code == 1
    assert "ui-test" in err


def test_the_tools_run_without_what_would_narrow_their_lists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PYTEST_ADDOPTS", "-k nothing")
    monkeypatch.setenv("NEXTEST_PROFILE", "quick")
    monkeypatch.setenv("SCHEDR_KEPT", "1")
    env = safety().clean_env()
    assert "PYTEST_ADDOPTS" not in env
    assert "NEXTEST_PROFILE" not in env
    assert env["SCHEDR_KEPT"] == "1"


def test_a_failed_command_shows_its_output_and_a_missing_one_is_named() -> None:
    module = safety()
    script = "import sys; print('on stdout'); print('on stderr', file=sys.stderr); sys.exit(3)"
    with pytest.raises(module.SafetyError, match=r"failed \(3\):\non stdout\n+on stderr"):
        module.run([sys.executable, "-c", script])
    with pytest.raises(module.SafetyError, match="couldn't run"):
        module.run(["no-such-command-anywhere"])


# --- Comparing tests ---------------------------------------------------------------------------


def test_the_same_tests_pass_and_added_ones_are_listed() -> None:
    module = safety()
    before: dict[str, list[str]] = {"rust a t1": [], "rust a t2": []}
    after: dict[str, list[str]] = {"rust a t1": [], "rust a t2": [], "rust a t3": []}
    assert module.compare_tests(before, after) == ([], ["rust a t3"])


def test_a_lost_test_fails() -> None:
    problems, added = safety().compare_tests({"rust a t1": [], "rust a t2": []}, {"rust a t1": []})
    assert problems == ["lost: rust a t2"]
    assert added == []


def test_a_test_newly_ignored_or_skipped_fails_but_one_held_back_before_stays() -> None:
    before = {"rust a t1": [], "python p::t": [], "rust a old": ["ignored"]}
    after = {"rust a t1": ["ignored"], "python p::t": ["skip"], "rust a old": ["ignored"]}
    problems, _ = safety().compare_tests(before, after)
    assert problems == ["now skip: python p::t", "now ignored: rust a t1"]


def test_a_test_added_already_held_back_fails_too() -> None:
    before: dict[str, list[str]] = {"rust a t1": []}
    after = {"rust a t1": [], "rust a new": ["ignored"], "python p::new": ["xfail"]}
    problems, added = safety().compare_tests(before, after)
    assert problems == ["added xfail: python p::new", "added ignored: rust a new"]
    assert added == ["python p::new", "rust a new"]


def test_a_rename_maps_a_moved_module_and_the_first_match_wins() -> None:
    tests = {
        "rust m core::tests::a": [],
        "rust m core::tests::b": ["ignored"],
        "rust m core::c": [],
    }
    renames = [("rust m core::tests::", "rust m core::arrivals::tests::"), ("rust m core::", "x ")]
    assert safety().renamed(tests, renames) == {
        "rust m core::arrivals::tests::a": [],
        "rust m core::arrivals::tests::b": ["ignored"],
        "x c": [],
    }


def test_a_rename_matching_no_test_is_a_mistake() -> None:
    module = safety()
    with pytest.raises(module.SafetyError, match="'rust m gone::'"):
        module.renamed({"rust m core::a": []}, [("rust m gone::", "rust m new::")])


def test_a_rename_every_match_of_which_an_earlier_one_took_is_a_mistake() -> None:
    module = safety()
    renames = [("rust m core::", "rust m a::"), ("rust m core::tests::", "rust m b::")]
    with pytest.raises(module.SafetyError, match="'rust m core::tests::'"):
        module.renamed({"rust m core::tests::x": []}, renames)


def test_an_empty_or_unchanged_rename_is_a_mistake() -> None:
    module = safety()
    for old, new in (("", "rust m a::"), ("rust m a::", "rust m a::")):
        with pytest.raises(module.SafetyError, match="must change a prefix"):
            module.renamed({"rust m a::x": []}, [(old, new)])


def test_two_tests_renamed_onto_one_name_fail_rather_than_hide_a_loss() -> None:
    module = safety()
    tests = {"rust m core::a": ["ignored"], "rust m arrivals::a": []}
    with pytest.raises(module.SafetyError, match="both become `rust m arrivals::a`"):
        module.renamed(tests, [("rust m core::", "rust m arrivals::")])
    other_order = {"rust m arrivals::a": [], "rust m core::a": ["ignored"]}
    with pytest.raises(module.SafetyError, match="both become"):
        module.renamed(other_order, [("rust m core::", "rust m arrivals::")])


# --- Coverage ----------------------------------------------------------------------------------


def test_coverage_may_rise_but_not_fall_by_a_single_line() -> None:
    module = safety()
    before = {"rust a": (900, 1000), "rust b": (500, 1000), "python schedr": (80, 100)}
    after = {"rust a": (899, 1000), "rust b": (600, 1000), "python schedr": (80, 100)}
    assert module.compare_coverage(before, after) == [
        "coverage fell: rust a 90.00% (900 of 1000 lines) -> 89.90% (899 of 1000)"
    ]


def test_coverage_is_compared_as_a_share_in_whole_numbers() -> None:
    module = safety()
    # Lines added or removed: the share decides, exactly, whatever floats would round to.
    assert module.compare_coverage({"rust a": (802, 1000)}, {"rust a": (1604, 2000)}) == []
    assert module.compare_coverage({"rust a": (802, 1000)}, {"rust a": (902, 1100)}) == []
    assert module.compare_coverage({"rust a": (2, 3)}, {"rust a": (666_666, 1_000_000)}) == [
        "coverage fell: rust a 66.67% (2 of 3 lines) -> 66.67% (666666 of 1000000)"
    ]


def test_a_part_gone_or_emptied_fails_and_one_empty_before_counts_as_covered() -> None:
    module = safety()
    assert module.compare_coverage({"rust a": (1, 2)}, {}) == ["coverage gone: rust a"]
    assert module.compare_coverage({"rust a": (1, 2)}, {"rust a": (0, 0)}) == [
        "no lines measured any more: rust a"
    ]
    assert module.compare_coverage({"rust a": (0, 0)}, {"rust a": (0, 0)}) == []
    assert module.compare_coverage({"rust a": (0, 0)}, {"rust a": (3, 3)}) == []
    assert module.compare_coverage({"rust a": (0, 0)}, {"rust a": (1, 2)}) == [
        "coverage fell: rust a 100.00% (0 of 0 lines) -> 50.00% (1 of 2)"
    ]
    assert module.percent((0, 0)) == 100.0


def test_files_belong_to_their_crate_or_python_package_inside_the_repository() -> None:
    module = safety()
    root = Path("/repo")
    assert module.part_of("/repo/crates/schedr-master/src/core.rs", root) == "rust schedr-master"
    assert module.part_of("python/schedr/runner/task.py", root) == "python schedr"
    assert module.part_of("/usr/lib/rust/src/lib.rs", root) is None
    assert module.part_of("/repo/crates/top.rs", root) is None
    assert module.part_of("/repo/docs/crates/x/y.rs", root) is None


def test_a_folder_named_crates_above_the_repository_is_not_a_crate() -> None:
    module = safety()
    root = Path("/home/crates/schedr")
    assert module.part_of("/home/crates/schedr/crates/a/src/x.rs", root) == "rust a"
    assert module.part_of("/home/crates/other/src/x.rs", root) is None
    assert module.part_of("/home/.cargo/registry/src/index/crates/b/src/x.rs", root) is None


def lcov(files: dict[str, list[int]]) -> str:
    """llvm-cov's lcov export: each file with its lines' counts, numbered from 1."""
    records = []
    for name, counts in files.items():
        lines = [f"DA:{n},{c}" for n, c in enumerate(counts, 1)]
        records.append("\n".join([f"SF:{name}", *lines, f"LF:{len(counts)}", "end_of_record"]))
    return "\n".join(records) + "\n"


def test_rust_coverage_counts_each_crates_lines_that_ran_at_all() -> None:
    report = lcov(
        {
            "/r/crates/a/src/x.rs": [3, 0, 1, 7],
            "/r/crates/a/src/y.rs": [0, 0, 12, 0],
            "/r/crates/b/src/z.rs": [0, 0],
            "/elsewhere/q.rs": [9, 9],
        }
    )
    assert safety().rust_coverage(report, Path("/r")) == {"rust a": (4, 8), "rust b": (0, 2)}


def test_rust_coverage_refuses_lines_that_arent_counts() -> None:
    module = safety()
    root = Path("/r")
    for bad in ("DA:1,-1", "DA:1", "DA:1,x"):
        with pytest.raises(module.SafetyError, match="isn't a line's count"):
            module.rust_coverage(f"SF:/r/crates/a/x.rs\n{bad}\nend_of_record\n", root)
    with pytest.raises(module.SafetyError, match="isn't a line's count"):
        module.rust_coverage("DA:1,1\n", root)
    with pytest.raises(module.SafetyError, match="isn't a line's count"):
        module.rust_coverage("SF:/r/crates/a/x.rs\nend_of_record\nDA:1,1\n", root)


def test_counts_must_be_whole_not_negative_and_covered_within_all(tmp_path: Path) -> None:
    module = safety()
    for covered, total in ((-1, 4), (5, 4), (1.0, 4), (None, 4), (True, 4)):
        lines = {"covered_lines": covered, "num_statements": total}
        with pytest.raises(module.SafetyError, match="isn't two counts"):
            module.python_coverage(
                {"files": {"python/schedr/a.py": {"summary": lines}}}, Path("/r")
            )
        with pytest.raises(module.SafetyError, match="isn't two counts"):
            module.as_coverage({"rust a": [covered, total]}, tmp_path / "s.json")


def test_python_coverage_sums_each_packages_files() -> None:
    report = {
        "files": {
            "python/schedr/a.py": {"summary": {"covered_lines": 5, "num_statements": 10}},
            "python/schedr/runner/b.py": {"summary": {"covered_lines": 5, "num_statements": 10}},
            "python/schedr_codec/c.py": {"summary": {"covered_lines": 1, "num_statements": 1}},
        }
    }
    assert safety().python_coverage(report, Path("/r")) == {
        "python schedr": (10, 20),
        "python schedr_codec": (1, 1),
    }


def test_python_coverage_refuses_malformed_files() -> None:
    module = safety()
    root = Path("/r")
    with pytest.raises(module.SafetyError, match="no summary for"):
        module.python_coverage({"files": {"python/schedr/a.py": {}}}, root)
    fraction = {"summary": {"covered_lines": 1.5, "num_statements": 2}}
    with pytest.raises(module.SafetyError, match="isn't two counts"):
        module.python_coverage({"files": {"python/schedr/a.py": fraction}}, root)


def test_reports_without_their_data_say_what_to_run() -> None:
    module = safety()
    with pytest.raises(module.SafetyError, match="make test-rust"):
        module.rust_coverage("")
    with pytest.raises(module.SafetyError, match="make test-python"):
        module.python_coverage({})


def test_a_test_snapshot_needs_a_test_in_every_suite() -> None:
    module = safety()
    tests = full_tests()
    assert module.complete_tests(tests, suites()) == tests
    for gone in ("rust schedr::stress", "rust schedr-master", "python python/tests/ui/"):
        without = {k: v for k, v in tests.items() if not k.startswith(f"{gone} ")}
        without = {k: v for k, v in without.items() if not k.startswith(gone + "t.py")}
        with pytest.raises(module.SafetyError, match=f"no tests in .*{gone}"):
            module.complete_tests(without, suites())


def test_a_suite_is_matched_whole_not_by_a_longer_name() -> None:
    module = safety()
    with pytest.raises(module.SafetyError, match="rust schedr"):
        module.complete_tests({"rust schedr-fd t": []}, {"rust schedr "})


def test_rust_suites_are_each_library_and_test_target() -> None:
    metadata = {
        "packages": [
            {
                "name": "schedr",
                "targets": [
                    {"name": "schedr_bin", "kind": ["lib"]},
                    {"name": "schedr", "kind": ["bin"]},
                    {"name": "stress", "kind": ["test"]},
                    {"name": "build-script-build", "kind": ["custom-build"]},
                ],
            },
            {"name": "schedr-fd", "targets": [{"name": "schedr_fd", "kind": ["lib"]}]},
        ]
    }
    assert safety().rust_suites(metadata) == {
        "rust schedr ",
        "rust schedr::stress ",
        "rust schedr-fd ",
    }


def test_rust_suites_refuse_metadata_of_another_shape() -> None:
    module = safety()
    with pytest.raises(module.SafetyError, match="no `packages`"):
        module.rust_suites({})
    with pytest.raises(module.SafetyError, match="malformed package"):
        module.rust_suites({"packages": [{"name": "a"}]})
    with pytest.raises(module.SafetyError, match="malformed target in `a`"):
        module.rust_suites({"packages": [{"name": "a", "targets": [{"name": "x"}]}]})


def test_python_suites_are_the_test_folders_holding_tests(tmp_path: Path) -> None:
    for name in ("unit/test_a.py", "ui/deep/test_b.py", "typing/dag_types.py"):
        path = tmp_path / "python" / "tests" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("")
    assert safety().python_suites(tmp_path) == {
        "python python/tests/unit/",
        "python python/tests/ui/",
        "python examples/",
    }


def test_this_repositorys_suites_hold_the_stress_suite_and_every_python_folder() -> None:
    found = suites()
    assert {"rust schedr::stress ", "rust schedr-master ", "python python/tests/ui/"} <= found
    assert {"python python/tests/unit/", "python python/tests/integration/"} <= found
    assert "python python/tests/typing/" not in found


def test_every_crate_and_package_is_expected_and_a_partial_run_fails() -> None:
    module = safety()
    expected = module.expected_parts()
    assert {"rust schedr-master", "rust xtask", "python schedr", "python schedr_codec"} <= expected
    crates = [d for d in (ROOT / "crates").iterdir() if (d / "Cargo.toml").is_file()]
    assert len([p for p in expected if p.startswith("rust ")]) == len(crates)
    full = dict.fromkeys(expected, (1, 1))
    assert module.complete(full, expected) == full
    with pytest.raises(module.SafetyError, match=r"no coverage for .*rust xtask"):
        module.complete({"rust schedr-master": (1, 1)}, expected)
    with pytest.raises(module.SafetyError, match=r"no coverage for rust xtask"):
        module.complete(full | {"rust xtask": (0, 0)}, expected)


# --- The command line --------------------------------------------------------------------------


CRATES = {d.name for d in (ROOT / "crates").iterdir() if (d / "Cargo.toml").is_file()}


@lru_cache(maxsize=1)
def suites() -> frozenset[str]:
    """This repository's test suites (`cargo metadata` and the test folders)."""
    return frozenset(safety().expected_suites())


def full_tests(**extra: list[str]) -> dict[str, list[str]]:
    """A complete tests snapshot: one test per suite, then `extra`."""
    tests: dict[str, list[str]] = {
        (f"{s}t" if s.endswith(" ") else f"{s}t.py::t"): [] for s in suites()
    }
    return tests | {name.replace("__", " "): held for name, held in extra.items()}


def full_coverage(**parts: list[int]) -> dict[str, list[int]]:
    """A complete coverage snapshot, every part at 1 of 1 but `parts`."""
    every = {p: [1, 1] for p in safety().expected_parts()}
    return every | {name.replace("__", " "): lines for name, lines in parts.items()}


def write(path: Path, kind: str, data: object) -> Path:
    """A snapshot file."""
    path.write_text(json.dumps({"kind": kind, "data": data}))
    return path


def test_compare_passes_on_a_rename_and_fails_on_a_loss(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    module = safety()
    old: dict[str, list[str]] = {"rust schedr-master core::a": [], "rust schedr-master core::b": []}
    new: dict[str, list[str]] = {
        "rust schedr-master arrivals::a": [],
        "rust schedr-master core::b": [],
    }
    before = write(tmp_path / "b.json", "tests", full_tests() | old)
    after = write(tmp_path / "a.json", "tests", full_tests() | new)
    assert module.main(["compare", str(before), str(after)]) == 1
    assert "lost: rust schedr-master core::a" in capsys.readouterr().err
    rename = ["--rename", "rust schedr-master core::a", "rust schedr-master arrivals::a"]
    assert module.main(["compare", str(before), str(after), *rename]) == 0
    size = len(full_tests()) + 2
    assert f"{size} tests before, {size} after, 0 added" in capsys.readouterr().out


def test_compare_reads_coverage_snapshots(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    module = safety()
    before = write(tmp_path / "b.json", "coverage", full_coverage(rust__xtask=[9, 10]))
    same = write(tmp_path / "s.json", "coverage", full_coverage(rust__xtask=[9, 10]))
    fell = write(tmp_path / "f.json", "coverage", full_coverage(rust__xtask=[5, 10]))
    assert module.main(["compare", str(before), str(same)]) == 0
    assert "the safety net holds" in capsys.readouterr().out
    assert module.main(["compare", str(before), str(fell)]) == 1
    assert (
        "coverage fell: rust xtask 90.00% (9 of 10 lines) -> 50.00% (5 of 10)"
        in capsys.readouterr().err
    )


def test_compare_refuses_partial_snapshots_even_two_alike(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    module = safety()
    partial_tests = write(tmp_path / "t.json", "tests", {"rust schedr-fd t": []})
    assert module.main(["compare", str(partial_tests), str(partial_tests)]) == 2
    assert "a partial snapshot?" in capsys.readouterr().err
    partial_cover = write(tmp_path / "c.json", "coverage", {"rust schedr-fd": [0, 0]})
    assert module.main(["compare", str(partial_cover), str(partial_cover)]) == 2
    assert "no coverage for" in capsys.readouterr().err


def test_compare_refuses_two_kinds_foreign_empty_and_missing_files(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    module = safety()
    tests = write(tmp_path / "t.json", "tests", full_tests())
    cover = write(tmp_path / "c.json", "coverage", full_coverage())
    other = write(tmp_path / "o.json", "other", {"x": 1})
    empty = write(tmp_path / "e.json", "tests", {})
    garbled = tmp_path / "g.json"
    garbled.write_text("{not json")
    binary = tmp_path / "x.json"
    binary.write_bytes(b"\xff\xfe")
    cases = [
        (tests, cover, "holds tests"),
        (tests, other, "isn't a snapshot"),
        (empty, tests, "empty snapshot"),
        (tests, tmp_path / "missing.json", "can't be read"),
        (tests, garbled, "isn't JSON"),
        (tests, binary, "can't be read"),
    ]
    for before, after, said in cases:
        assert module.main(["compare", str(before), str(after)]) == 2
        assert said in capsys.readouterr().err


def test_compare_refuses_malformed_snapshot_entries(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    module = safety()
    good = write(tmp_path / "g.json", "tests", full_tests())
    marks = write(tmp_path / "m.json", "tests", full_tests() | {"rust xtask t": "ignored"})
    assert module.main(["compare", str(good), str(marks)]) == 2
    assert "malformed marks" in capsys.readouterr().err
    cover = write(tmp_path / "c.json", "coverage", full_coverage())
    flags = write(tmp_path / "f.json", "coverage", full_coverage(rust__xtask=[True, 1]))
    assert module.main(["compare", str(cover), str(flags)]) == 2
    assert "isn't two counts" in capsys.readouterr().err


def test_compare_refuses_a_rename_on_coverage_and_has_no_tolerance(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    module = safety()
    cover = write(tmp_path / "c.json", "coverage", full_coverage(rust__xtask=[9, 10]))
    with pytest.raises(SystemExit):
        module.main(["compare", str(cover), str(cover), "--tolerance", "0.1"])
    assert "--tolerance" in capsys.readouterr().err
    rename = ["--rename", "rust xtask", "rust b"]
    assert module.main(["compare", str(cover), str(cover), *rename]) == 2
    assert "--rename is for tests" in capsys.readouterr().err


def test_a_snapshot_written_reads_back(tmp_path: Path) -> None:
    module = safety()
    path = tmp_path / "deep" / "s.json"
    module.write(path, "tests", {"rust a t": ["ignored"]})
    kind, data = module.read(path)
    assert (kind, module.as_tests(data, path)) == ("tests", {"rust a t": ["ignored"]})


def test_a_snapshot_that_cant_be_written_says_so(tmp_path: Path) -> None:
    module = safety()
    with pytest.raises(module.SafetyError, match="can't be written"):
        module.write(tmp_path, "tests", {"rust a t": []})


def test_snapshot_lists_ignored_tests_too_and_needs_every_crate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = safety()
    commands: list[list[str]] = []
    listed = {c: suite({"t": c == "xtask"}, package=c) for c in sorted(CRATES)}

    def run(command: list[str]) -> str:
        commands.append(command)
        return json.dumps({"rust-suites": listed})

    monkeypatch.setattr(module, "run", run)
    python = [("python/tests/t.py::t", []), ("examples/t.py::t", ["skip"])]
    monkeypatch.setattr(module, "collect_python", lambda: python)
    expected = {f"rust {c} " for c in CRATES} | {"python python/tests/", "python examples/"}
    monkeypatch.setattr(module, "expected_suites", lambda: expected)
    tests = module.snapshot()
    assert tests["rust xtask t"] == ["ignored"]
    assert tests["python examples/t.py::t"] == ["skip"]
    listing = commands[0]
    for flag in ("--ignore-default-filter", "--run-ignored", "all", "--user-config-file", "none"):
        assert flag in listing
    del listed["xtask"]
    with pytest.raises(module.SafetyError, match="no tests in rust xtask"):
        module.snapshot()


def test_coverage_reads_both_reports_without_the_floor_and_needs_every_part(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = safety()
    crates = sorted(CRATES)
    rust = {f"{ROOT}/crates/{c}/src/lib.rs": [1, 0] for c in crates}
    python = {
        "files": {
            f"python/{p}/m.py": {"summary": {"covered_lines": 1, "num_statements": 1}}
            for p in module.PYTHON_PACKAGES
        }
    }
    commands: list[list[str]] = []

    def run(command: list[str]) -> str:
        commands.append(command)
        return lcov(rust) if command[0] == "cargo" else json.dumps(python)

    monkeypatch.setattr(module, "run", run)
    measured = module.coverage()
    assert measured["rust xtask"] == (1, 2)
    assert measured["python schedr"] == (1, 1)
    assert "--lcov" in commands[0]
    assert "--fail-under=0" in commands[1]
    assert "--no-sync" in commands[1]
    del rust[f"{ROOT}/crates/{crates[0]}/src/lib.rs"]
    with pytest.raises(module.SafetyError, match="no coverage for"):
        module.coverage()


def test_the_collection_says_where_it_couldnt_write(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = safety()
    (tmp_path / "target").write_text("a file where a folder should be")
    monkeypatch.setattr(module, "ROOT", tmp_path)
    with pytest.raises(module.SafetyError, match="no file for the Python collection"):
        module.collect_python()


def test_the_command_line_writes_what_it_took(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    module = safety()
    monkeypatch.setattr(module, "snapshot", lambda: {"rust a t": []})
    monkeypatch.setattr(module, "coverage", lambda: {"rust a": (1, 2)})
    assert module.main(["snapshot", str(tmp_path / "t.json")]) == 0
    assert "1 tests written" in capsys.readouterr().out
    assert module.read(tmp_path / "t.json") == ("tests", {"rust a t": []})
    assert module.main(["coverage", str(tmp_path / "c.json")]) == 0
    assert "1 parts written" in capsys.readouterr().out
    assert module.read(tmp_path / "c.json") == ("coverage", {"rust a": [1, 2]})

    def failing() -> dict[str, list[str]]:
        raise module.SafetyError("nothing listed")

    monkeypatch.setattr(module, "snapshot", failing)
    assert module.main(["snapshot", str(tmp_path / "x.json")]) == 2
    assert "test_list: nothing listed" in capsys.readouterr().err
