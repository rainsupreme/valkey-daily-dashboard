"""Log parser for Valkey CI job logs.

Names a failed job's failures the way the Test Failure Detector in
valkey-io/valkey-ci-agent does, so a row here and an issue there share an id.
The reading is a port of ``scripts/test_failure_detector/job_failures.py`` and
``scripts/common/valkey_ci.py`` (valkey-ci-agent at 89e3c71): the closing
``*** [status]: ...`` summary of ``runtest``, ``[exception]:`` lines, failed
Google Test cases, reply-schema validator errors, and valgrind or sanitizer
reports. ``tools/parity_harness.py`` runs both readers over real logs and
lists any job where the names differ.

Where this parser goes beyond the detector, ``TestFailure.kind`` says so:

* ``valgrind``: a valgrind report that holds only its banner (the server was
  killed, so valgrind wrote no error) is keyed by the server's test tags and
  the last test that passed before it, not by the banner. The detector keys
  it by the banner, which is the same text for every such report.
* ``sentinel``: a failed sentinel or legacy-cluster test, which the detector
  reports as unexplained.
* ``unattributed``: a failed job that printed no cause, kept as one row per
  job so it stays visible. The detector lists these as unexplained.

A job that failed in a setup step (installing packages, checking out,
uploading results) gets no row.
"""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass
from typing import List, Optional, Tuple

from valkey_oncall.weekly import parse_branch_job


@dataclass
class TestFailure:
    """A single failure extracted from a CI job log."""

    test_name: str
    error_summary: str
    log_lines: str
    kind: str = "test"


# ---------------------------------------------------------------------------
# Noise filtering / normalization
# ---------------------------------------------------------------------------

# Generic CI-runner banners that are never a test identity. Matched
# case-insensitively as substrings.
_GENERIC_NOISE = (
    "clients state report follows",
    "process completed with exit code",
    "the runner has received a shutdown signal",
    "the operation was canceled",
)


def _scrub_volatile(text: str) -> str:
    """Replace run-specific volatile tokens with stable placeholders.

    Two otherwise-identical failures reported on different days must not
    split into separate rows just because a pid/port/address differs.  This
    is applied when building a *name* from free-form error text so repeated
    incidents aggregate.
    """
    s = text
    s = re.sub(r"\d{1,3}(?:\.\d{1,3}){3}:\d+", "<host:port>", s)  # ip:port
    s = re.sub(r"\bpid[:=]\s*\d+", "pid:<pid>", s)  # pid:12345 / pid=12345
    s = re.sub(r"\bpid \d+", "pid <pid>", s)  # pid 12345
    s = re.sub(r"\bProcess \d+", "Process <pid>", s)  # "Process 12345" (crash)
    s = re.sub(r"\bsock[0-9a-f]{6,}", "sock<id>", s)  # sock55f0a1b2c3d0
    s = re.sub(r"server\.\d+\.\d+", "server.<pid>.<n>", s)  # tmp dir server.10822.103
    s = re.sub(r"0x[0-9a-fA-F]{4,}", "0x<addr>", s)  # memory addresses
    return s


def _is_valid_test_name(name: str) -> bool:
    """Return False for strings that are not real test identities.

    Filters generic runner banners and volatile-only tokens (e.g. a bare
    ``pid:12345``) that would otherwise pollute the failure heatmap.  Kept
    deliberately narrow: a genuine Tcl/GTest/sentinel test name never
    contains a ``:`` in its name portion, so these rules cannot reject one.
    """
    n = name.strip()
    if not n:
        return False
    low = n.lower()
    if any(sub in low for sub in _GENERIC_NOISE):
        return False
    if n.startswith("pid:") or re.fullmatch(r"pid[:=]\s*\d+", n):
        return False
    return True


def sanitize_cached_failure(test_name: str) -> Optional[str]:
    """Clean a failure name already stored in the cache for display.

    Mirrors the parser's own filtering so rows written by an older parser
    version render cleanly at report time without requiring a full re-parse:

    * volatile tokens (pids/ports/addresses) are normalized so incidents
      aggregate into one row
    * generic runner banners and volatile-only tokens are dropped (return
      None) — the run still shows as failed via its job conclusion

    Returns the cleaned name, or None if the row should be dropped as noise.
    """
    cleaned = _scrub_volatile(test_name)
    # Rows parsed before weekly release-branch splitting carry the fan-out
    # job prefix (e.g. "run-daily-for-release-branches (8.1) / test-x:
    # unattributed failure"); strip it so historical and freshly-parsed
    # rows aggregate into the same heatmap row.
    parsed = parse_branch_job(cleaned)
    if parsed is not None:
        cleaned = parsed[1]
    if not _is_valid_test_name(cleaned):
        return None
    return cleaned


# ---------------------------------------------------------------------------
# Reading the log (ported from the detector, see the module docstring)
# ---------------------------------------------------------------------------

_LOG_TIMESTAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z ")
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_SUMMARY_RE = re.compile(r"^\*\*\* \[(?P<status>[A-Za-z]+)\]: (?P<data>.+)$")
_TEST_IN_FILE_RE = re.compile(r"^(?P<name>.+) in (?P<file>tests/\S+\.tcl)$")
# A test client that times out outside a test is reported by its state, not a
# test name. Those change every run, so the failure is keyed by one stable name.
_CLIENT_STATE_RE = re.compile(r"^(?:pid:\d+|port \d+|ASSIGNED: .*|SLEEPING\b.*)$")
FILE_TIMEOUT_TEST_NAME = "test client timed out"
_EXCEPTION_RE = re.compile(r"^\[exception\]: (?P<data>.+)$")
_TCL_FRAME_RE = re.compile(r"^\s*in \S+ at (?P<file>tests/\S+\.tcl):\d+$")
_TCL_FILE_FRAME_RE = re.compile(r'^\s*\(file "(?P<file>tests/\S+\.tcl)" line \d+\)$')
_TCL_TEST_INVOCATION_RE = re.compile(r'^"test \{(?P<name>.+)\} \{$')
_TEST_START_RE = re.compile(
    r"^### Starting test (?P<name>.+) in (?P<file>tests/\S+\.tcl)$"
)
_TCL_FRAMEWORK_RE = re.compile(r"^tests/(?:support/|helpers/|test_helper\.tcl$)")
_LOG_BOUNDARY_RE = re.compile(
    r"^(?:##\[|\[(?:ok|err|exception|TIMEOUT|skip|ignore)\]:|\*\*\* |Killing still running)"
)
_EXCEPTION_LINES = 200
_REPORT_RE = re.compile(r"^(?P<kind>Valgrind error|Sanitizer error):")
_VALGRIND_ERROR_RE = re.compile(
    r"^==\d+== (?P<error>(?:Invalid|Mismatched|Conditional jump|Use of uninitialised|Syscall param|"
    r"Source and destination overlap|Argument|Warning:)[^\n]*|[\d,]+ (?:\([^)]*\) )?bytes in [\d,]+ blocks are "
    r"(?:definitely|possibly) lost)"
)
_ALLOCATOR_FRAME_RE = re.compile(
    r"^(?:(?:c|m|re)alloc|operator new.*|z\w*alloc\w*|je_\w+)$"
)
_VALGRIND_FRAME_RE = re.compile(
    r"^==\d+==\s+(?:at|by) 0x[0-9A-Fa-f]+: (?P<function>[^\s(]+)"
)
_SANITIZER_ERROR_RE = re.compile(
    r"(?P<error>ERROR: \w+Sanitizer: [\w-]+|runtime error: .+)"
)
_SANITIZER_FRAME_RE = re.compile(r"^\s*#\d+ 0x[0-9a-f]+ in (?P<function>\S+)")
_REPORT_FRAMES = 3
_REPORT_LINES = 400
_REPLY_SCHEMA_ERROR_RE = re.compile(
    r"^JSON schema validation error on \S+: (?P<error>.+)$"
)
_REPLY_SCHEMA_ARGV_RE = re.compile(r"^argv: (?P<argv>\[.*\])$")
_REPLY_SCHEMA_RESPONSE_RE = re.compile(r"^Response: (?P<response>.+)$")
_REPLY_SCHEMA_LINES = 20
_LEAK_CHECK_RE = re.compile(r"^Check for memory leaks\b")
# Steps that prepare the runner rather than build or test the repository.
_SETUP_STEP_RE = re.compile(
    r"^(?:set up job|initialize containers|complete job|stop containers|run actions/|post )"
    r"|\b(?:install|checkout|cache|upload|prep|testprep|libbacktrace)\b",
    re.IGNORECASE,
)
_GTEST_RUN_RE = re.compile(r"^\[ RUN      \] (?P<test>\S+)$")
_GTEST_FAILED_RE = re.compile(
    r"^\[  FAILED  \] (?P<test>[^,\s]+)(?:, where .*)? \(\d+ ms\)$"
)
_GTEST_LOCATION_RE = re.compile(
    r"^(?P<file>[\w./-]+\.(?:c|cc|cpp|h|hpp)):\d+: Failure$"
)
# The sentinel and legacy cluster harnesses report ``09:24:21> <name>: FAILED``.
_INSTANCE_FAILURE_RE = re.compile(r"^\d\d:\d\d:\d\d> (?P<name>.+?): FAILED\b")

# What a valgrind report with no error shows: the server's tags, set where the
# server started, and the test that passed last.
_SERVER_START_RE = re.compile(r"^=== \((?P<tags>[^)]*)\) Starting server on ")
_OK_RE = re.compile(r"^\[ok\]: (?P<name>.+?)(?: \(\d+ ms\))?$")
_CONTEXT_LOOKBACK = 400

_Finding = Tuple[str, str, str, str]  # status, data, error, kind


def _strip_log_prefix(line: str) -> str:
    return _LOG_TIMESTAMP_RE.sub("", _ANSI_RE.sub("", line)).strip()


def _test_in_file(data: str) -> Optional[Tuple[str, str]]:
    match = _TEST_IN_FILE_RE.match(data)
    if match is None:
        return None
    name = match.group("name")
    if _CLIENT_STATE_RE.fullmatch(name):
        name = FILE_TIMEOUT_TEST_NAME
    return name, match.group("file")


def _gtest_failure(line: str) -> Optional[str]:
    match = _GTEST_FAILED_RE.match(line)
    return match.group("test") if match else None


def _gtest_file_of(test: str, before: List[str]) -> str:
    """Base name of the file of ``test``'s first failed assertion, or ""."""
    file = ""
    for line in reversed(before):
        run = _GTEST_RUN_RE.match(line)
        if run and run.group("test") == test:
            break
        location = _GTEST_LOCATION_RE.match(line)
        if location:
            file = location.group("file").rsplit("/", 1)[-1]
    return file


def _gtest_cause(test: str, before: List[str]) -> str:
    file = _gtest_file_of(test, before)
    return f"Unit test {test} failed in {file}" if file else f"Unit test {test} failed"


def _exception_location(following: List[str]) -> str:
    in_stack = False
    for line in following:
        frame = _TCL_FRAME_RE.match(line) or _TCL_FILE_FRAME_RE.match(line)
        if frame is not None:
            in_stack = True
            if not _TCL_FRAMEWORK_RE.match(frame.group("file")):
                return frame.group("file")
            continue
        if in_stack or _LOG_BOUNDARY_RE.match(line):
            break
    return ""


def _exception_test(
    before: List[str], following: List[str], file: str
) -> Optional[Tuple[str, str]]:
    name = ""
    for line in following:
        match = _TCL_TEST_INVOCATION_RE.match(line)
        if match:
            name = match.group("name")
            break
        if _LOG_BOUNDARY_RE.match(line):
            break
    if not name:
        return None
    if file:
        return name, file
    for line in reversed(before):
        match = _TEST_START_RE.match(line)
        if match and match.group("name") == name:
            return name, match.group("file")
    return None


def _reply_schema_command(argv: List[object]) -> str:
    tokens = [str(value) for value in argv]
    if not tokens:
        return ""
    command = tokens[0].upper()
    if len(tokens) < 2:
        return command
    with_subcommand = {
        "ACL", "CLIENT", "CLUSTER", "COMMAND", "CONFIG", "DEBUG", "FUNCTION",
        "MEMORY", "MODULE", "SCRIPT", "SENTINEL", "XGROUP",
    }  # fmt: skip
    if command not in with_subcommand:
        return command
    command += f" {tokens[1].upper()}"
    if command == "CONFIG SET" and len(tokens) >= 3:
        command += f" {tokens[2]}"
    return command


def _reply_schema_cause(error: str, following: List[str]) -> str:
    argv: List[object] = []
    response = ""
    for line in following:
        match = _REPLY_SCHEMA_ARGV_RE.match(line)
        if match:
            try:
                value = ast.literal_eval(match.group("argv"))
            except (SyntaxError, ValueError):
                value = []
            if isinstance(value, list):
                argv = value
        else:
            match = _REPLY_SCHEMA_RESPONSE_RE.match(line)
            if match:
                response = match.group("response").strip()
        if argv and response:
            break
    command = _reply_schema_command(argv)
    cause = (
        f"Reply schema validation failed{f' for {command}' if command else ''}: {error}"
    )
    if response:
        cause += f" (response: {response[:160]})"
    return cause


def _report_cause(kind: str, first: str, following: List[str]) -> Optional[str]:
    """``<kind>: <first error> at <frames>`` from the report, or None.

    None when the report names no error: valgrind prints only its banner when
    the server is killed.
    """
    report = [first[len(kind) + 1 :].strip()]
    for line in following:
        if _SUMMARY_RE.match(line):
            break
        report.append(line)
    if kind == "Valgrind error":
        error_re, frame_re = _VALGRIND_ERROR_RE, _VALGRIND_FRAME_RE
    else:
        error_re, frame_re = _SANITIZER_ERROR_RE, _SANITIZER_FRAME_RE
    for index, line in enumerate(report):
        error = error_re.search(line)
        if error is None:
            continue
        stack = [
            frame.group("function")
            for frame in map(frame_re.match, report[index + 1 : index + 30])
            if frame
        ]
        while len(stack) > 1 and _ALLOCATOR_FRAME_RE.search(stack[0]):
            stack.pop(0)
        frames = stack[:_REPORT_FRAMES]
        return f"{kind}: {error.group('error').strip()}" + (
            f" at {' < '.join(frames)}" if frames else ""
        )
    return None


def _banner_only_cause(first: str, plain: List[str], index: int) -> str:
    """A key for a valgrind report that names no error, from where it happened.

    The server's pid and addresses change every night and the banner is the
    same for every such report, so neither tells two causes apart. What does
    is the test tags the server was started with and the test that passed
    last before it. The detector doc keys a report by its first error and
    frames; with no error, this is the nearest stable fact. Shortcut: a new
    test inserted before the failing one renames the key, so one old row
    stops and a new one starts.
    """
    pid = re.search(r"==(\d+)==", first)
    start = index
    if pid:
        marker = f"===== Start of server log (pid {pid.group(1)}) ====="
        for i in range(index):
            if plain[i] == marker:
                start = i
                break
    tags = ""
    last_ok = ""
    for line in reversed(plain[max(0, start - _CONTEXT_LOOKBACK) : start]):
        if not tags:
            m = _SERVER_START_RE.match(line)
            if m:
                tags = m.group("tags")
        if not last_ok:
            m = _OK_RE.match(line)
            if m:
                last_ok = m.group("name")
        if tags and last_ok:
            break
    cause = "Valgrind error: report has no error line"
    if tags:
        cause += f", server ({tags})"
    if last_ok:
        cause += f", after '{last_ok}'"
    return cause


def _findings(plain: List[str]) -> List[_Finding]:
    lines: List[_Finding] = []
    for index, line in enumerate(plain):
        match = _SUMMARY_RE.match(line)
        if match:
            data = match.group("data").strip()
            kind = "test"
            report = _REPORT_RE.match(data)
            if report:
                kind = "cause"
                cause = _report_cause(
                    report.group("kind"),
                    data,
                    plain[index + 1 : index + 1 + _REPORT_LINES],
                )
                if cause is not None:
                    data = cause
                elif report.group("kind") == "Valgrind error":
                    data, kind = _banner_only_cause(data, plain, index), "valgrind"
            lines.append((match.group("status"), data, "", kind))
            continue
        match = _EXCEPTION_RE.match(line)
        if match:
            before = plain[max(0, index - _EXCEPTION_LINES) : index]
            following = plain[index + 1 : index + 1 + _EXCEPTION_LINES]
            where = _exception_location(following)
            message = match.group("data").strip() + (f" at {where}" if where else "")
            test = _exception_test(before, following, where)
            if test:
                lines.append(
                    (
                        "err",
                        f"{test[0]} in {test[1]}",
                        f"[exception]: {message}",
                        "test",
                    )
                )
            else:
                lines.append(("exception", message, "", "cause"))
            continue
        unit_test = _gtest_failure(line)
        if unit_test is not None:
            lines.append(("err", _gtest_cause(unit_test, plain[:index]), "", "cause"))
            continue
        match = _REPLY_SCHEMA_ERROR_RE.match(line)
        if match:
            cause = _reply_schema_cause(
                match.group("error"), plain[index + 1 : index + 1 + _REPLY_SCHEMA_LINES]
            )
            lines.append(("err", cause, "", "cause"))
    return lines


def _window(plain: List[str], index: int, radius: int = 8) -> str:
    return "\n".join(plain[max(0, index - radius) : index + radius + 1])


def parse_job_log(
    raw_log: str, job_name: Optional[str] = None, failed_step: str = ""
) -> List[TestFailure]:
    """Parse a raw CI job log and return the failures it shows.

    *job_name* keys the per-job "unattributed failure" row. *failed_step* is
    the name of the step the job failed in: a job that failed in a setup step
    and printed no failure gets no row.

    Returns an empty list when the log shows no failure.
    """
    if not raw_log or not raw_log.strip():
        return []

    plain = [_strip_log_prefix(raw) for raw in raw_log.splitlines()]
    failures: List[TestFailure] = []
    seen: set = set()

    def add(name: str, summary: str, context: str, kind: str) -> None:
        name = name.strip()
        if name in seen or not _is_valid_test_name(name):
            return
        seen.add(name)
        failures.append(TestFailure(name, summary.strip(), context.strip(), kind))

    for status, data, error, kind in _findings(plain):
        index = next((i for i, line in enumerate(plain) if data in line), 0)
        context = _window(plain, index)
        test = _test_in_file(data)
        if (
            kind != "test"
            or test is None
            or status == "exception"
            or _LEAK_CHECK_RE.match(data)
        ):
            add(f"[{status}]: {data}", error or data, context, kind)
        else:
            add(
                f"{test[0]} in {test[1]}",
                error or f"[{status}]: {data}",
                context,
                "test",
            )

    if not failures:
        # Sentinel and legacy-cluster tests print ``<time>> <name>: FAILED``.
        for index, line in enumerate(plain):
            match = _INSTANCE_FAILURE_RE.match(line)
            if match:
                add(match.group("name"), "FAILED", _window(plain, index), "sentinel")

    index = next((i for i, line in enumerate(plain) if "##[error]" in line), -1)
    if not failures and index >= 0 and not _SETUP_STEP_RE.search(failed_step):
        # The job failed and said why nowhere: one row per job keeps it visible.
        summary = plain[index].split("##[error]", 1)[1].strip()
        bucket = (
            f"{job_name}: unattributed failure" if job_name else "unattributed failure"
        )
        add(bucket, summary, _window(plain, index, 15), "unattributed")

    return failures
