"""The parser names failures the way the Test Failure Detector does.

Fixtures are short excerpts of real valkey-io/valkey Daily logs, with the
GitHub timestamp prefix kept on some lines.
"""

from __future__ import annotations

from valkey_oncall.log_parser import parse_job_log, sanitize_cached_failure

TS = "2026-12-16T01:43:00.1992378Z "


def names(log: str, **kwargs) -> list:
    return [f.test_name for f in parse_job_log(log, **kwargs)]


def kinds(log: str, **kwargs) -> dict:
    return {f.test_name: f.kind for f in parse_job_log(log, **kwargs)}


def test_summary_line_names_test_and_file() -> None:
    log = (
        f"{TS}[ok]: fine (3 ms)\n"
        f"{TS}[err]: ignored inline line in tests/unit/a.tcl\n"
        f"{TS}*** [err]: Slot export fails in tests/unit/cluster/x.tcl\n"
    )
    assert names(log) == ["Slot export fails in tests/unit/cluster/x.tcl"]


def test_inline_err_without_summary_is_not_read() -> None:
    # runtest prints the summary last; the detector reads only that.
    assert names("[err]: A in tests/unit/a.tcl\n") == []


def test_client_timeout_state_is_one_name_per_file() -> None:
    log = "*** [TIMEOUT]: pid:74389 in tests/unit/foo.tcl\n"
    assert names(log) == ["test client timed out in tests/unit/foo.tcl"]


def test_tags_wrapper_is_not_taken_as_the_test_name() -> None:
    log = (
        "[exception]: Executing test client: ERR boom.\n"
        'ERR boom\n    while executing\n"r debug stuff"\n'
        '    ("uplevel" body line 2)\n'
        '"test {Multi Part AOF fails closed} {\n'
        '    ("uplevel" body line 1)\n'
        "    invoked from within\n"
        '"tags {"external:skip"} {\n'
        "    in test at tests/integration/aof-multi-part.tcl:12\n"
        "\n"
    )
    assert names(log) == [
        "Multi Part AOF fails closed in tests/integration/aof-multi-part.tcl"
    ]


def test_exception_without_a_test_is_a_cause_keyed_by_file() -> None:
    log = (
        "[exception]: Executing test client: I/O error reading reply.\n"
        "    in foo at tests/unit/cluster/cluster-migrateslots.tcl:44\n"
    )
    assert names(log) == [
        "[exception]: Executing test client: I/O error reading reply."
        " at tests/unit/cluster/cluster-migrateslots.tcl"
    ]


def test_gtest_failure_names_test_and_assertion_file() -> None:
    log = (
        "[ RUN      ] Suite.Case\n"
        "src/unit/test_foo.cpp:41: Failure\n"
        "[  FAILED  ] Suite.Case (12 ms)\n"
    )
    assert names(log) == ["[err]: Unit test Suite.Case failed in test_foo.cpp"]


def test_passing_crash_report_tests_do_not_make_a_crash_row() -> None:
    log = (
        "[ok]: Crash report generated on SIGABRT (301 ms)\n"
        "# valkey 255.255.255 crashed by signal: 6, si_code: -6\n"
        "##[error]Process completed with exit code 1.\n"
    )
    result = parse_job_log(log, job_name="test-ubuntu")
    assert [(f.test_name, f.kind) for f in result] == [
        ("test-ubuntu: unattributed failure", "unattributed")
    ]


def test_setup_step_failure_gets_no_row() -> None:
    log = "##[error]Unable to download the package\n"
    assert parse_job_log(log, job_name="j", failed_step="Install packages") == []
    assert names(log, job_name="j", failed_step="Run tests") == [
        "j: unattributed failure"
    ]


def test_sentinel_failure_is_named() -> None:
    log = "03:49:26> Sentinel ignores hello messages: FAILED: nope\n"
    assert kinds(log) == {"Sentinel ignores hello messages": "sentinel"}


def test_valgrind_key_is_first_error_and_frames() -> None:
    log = (
        "*** [err]: Valgrind error: ==77== Memcheck, a memory error detector\n"
        "==77== Invalid read of size 8\n"
        "==77==    at 0x4A1: memcpy (x.c:1)\n"
        "==77==    by 0x4A2: sdscat (sds.c:9)\n"
        "==77==    by 0x4A3: main (server.c:7)\n"
    )
    assert names(log) == [
        "[err]: Valgrind error: Invalid read of size 8 at memcpy < sdscat < main"
    ]


def _banner_only(pid: int, tags: str, last_ok: str) -> str:
    return (
        f"=== ({tags}) Starting server on 127.0.0.1:21276 ok\n"
        f"[ok]: {last_ok} (12 ms)\n"
        "\n"
        f"===== Start of server log (pid {pid}) =====\n"
        "\n"
        f"[err]: Valgrind error: =={pid}== Memcheck, a memory error detector\n"
        f"*** [err]: Valgrind error: =={pid}== Memcheck, a memory error detector\n"
        f"=={pid}== Command: valkey-server\n"
    )


def test_banner_only_valgrind_report_is_keyed_by_where_it_happened() -> None:
    a1 = names(_banner_only(10502, "scripting external:skip", "Debug works"))
    a2 = names(_banner_only(99001, "scripting external:skip", "Debug works"))
    b = names(_banner_only(10502, "repl durability external:skip", "Kill works"))
    assert a1 == a2  # a new pid is the same cause
    assert a1 != b  # a different test is another cause
    assert a1 == [
        "[err]: Valgrind error: report has no error line, "
        "server (scripting external:skip), after 'Debug works'"
    ]
    assert kinds(_banner_only(1, "t", "x")) == {
        "[err]: Valgrind error: report has no error line, server (t), after 'x'": (
            "valgrind"
        )
    }


def test_leak_check_name_loses_its_pid_for_the_scorecard() -> None:
    log = "*** [err]: Check for memory leaks (pid 4321) in tests/unit/x.tcl\n"
    (name,) = names(log)
    assert sanitize_cached_failure(name) == (
        "[err]: Check for memory leaks (pid <pid>) in tests/unit/x.tcl"
    )
