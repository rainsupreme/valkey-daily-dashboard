"""Basic unit tests for the Valkey CI log parser.

Tests are based on real log patterns observed in valkey-io/valkey CI runs.
"""

from __future__ import annotations

from valkey_oncall.log_parser import parse_job_log


class TestParseJobLogEmpty:
    """Parser returns empty list for logs with no failures."""

    def test_empty_string(self) -> None:
        assert parse_job_log("") == []

    def test_whitespace_only(self) -> None:
        assert parse_job_log("   \n\n  ") == []

    def test_clean_log(self) -> None:
        log = (
            "[ok]: Some passing test in tests/unit/basic.tcl (42 ms)\n"
            "[ok]: Another passing test in tests/unit/basic.tcl (10 ms)\n"
            "Passed 2, Failed 0\n"
        )
        assert parse_job_log(log) == []


class TestSummaryErrPattern:
    """Parser extracts failures from *** [err] summary lines."""

    def test_summary_line(self) -> None:
        log = (
            "\n                   The End\n\n"
            "!!! WARNING The following tests failed:\n\n"
            "*** [err]: Primaries will not time out in tests/unit/cluster/failover2.tcl\n"
            "expected message found in log file: *Failover attempt expired*\n"
        )
        failures = parse_job_log(log)
        assert len(failures) == 1
        assert "Primaries will not time out" in failures[0].test_name
        assert "failover2.tcl" in failures[0].test_name

    def test_summary_deduplicates_with_inline(self) -> None:
        """If both inline [err] and summary *** [err] exist, don't duplicate."""
        log = (
            "[err]: Test X in tests/unit/x.tcl\n"
            "some error\n"
            "\n"
            "*** [err]: Test X in tests/unit/x.tcl\n"
        )
        failures = parse_job_log(log)
        assert len(failures) == 1
        assert failures[0].test_name == "Test X in tests/unit/x.tcl"


class TestTimeoutPattern:
    """Parser extracts failures from [TIMEOUT] markers."""

    def test_timeout_with_summary_line(self) -> None:
        """*** [TIMEOUT] summary line extracts test name + file."""
        log = (
            "[TIMEOUT]: clients state report follows.\n"
            "sock55daabee8d50 => (IN PROGRESS) test io-threads are runtime modifiable\n"
            "Killing still running Valkey server 17910\n"
            "\n"
            "*** [TIMEOUT]: test io-threads are runtime modifiable in tests/unit/other.tcl\n"
        )
        failures = parse_job_log(log)
        assert len(failures) == 1
        assert (
            failures[0].test_name
            == "test io-threads are runtime modifiable in tests/unit/other.tcl"
        )
        assert "TIMEOUT" in failures[0].error_summary

    def test_timeout_no_duplicate_with_summary(self) -> None:
        """Generic [TIMEOUT] is suppressed when *** [TIMEOUT] captures same test."""
        log = (
            "[TIMEOUT]: clients state report follows.\n"
            "sock55daabee8d50 => (IN PROGRESS) test io-threads are runtime modifiable\n"
            "*** [TIMEOUT]: test io-threads are runtime modifiable in tests/unit/other.tcl\n"
        )
        failures = parse_job_log(log)
        # Should produce exactly 1 failure, not 2
        assert len(failures) == 1
        assert "tests/unit/other.tcl" in failures[0].test_name
