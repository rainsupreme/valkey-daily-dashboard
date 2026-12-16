"""Compare the dashboard log parser with the Test Failure Detector's readers.

For every failed job in a directory of cached run data, run both readers on
the same log and report, per job, the names each one finds and whether they
agree. The detector is imported from a clone of valkey-io/valkey-ci-agent, so
this needs no copy of its code.

Input layout (written by ``tools/fetch_parity_logs.sh`` or by hand):

    <logs>/jobs-<run id>.json   output of ``gh api .../runs/<id>/jobs``
    <logs>/job-<job id>.log     output of ``gh api .../jobs/<id>/logs``

Usage:

    python tools/parity_harness.py --logs DIR --ci-agent DIR [--json OUT]

Logs are never written to the repository.
"""

from __future__ import annotations

import argparse
import inspect
import json
import re
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Dict, List, Set, Tuple


def _load_jobs(logs: Path) -> List[Dict]:
    """Every job of every ``jobs-*.json`` file, with its run id."""
    jobs: List[Dict] = []
    decoder = json.JSONDecoder()
    for path in sorted(logs.glob("jobs-*.json")):
        run_id = int(path.stem.split("-", 1)[1])
        text = path.read_text()
        pos = 0
        while pos < len(text):
            while pos < len(text) and text[pos].isspace():
                pos += 1
            if pos >= len(text):
                break
            page, pos = decoder.raw_decode(text, pos)
            for job in page.get("jobs", []):
                job["_run_id"] = run_id
                jobs.append(job)
    return jobs


class _LogClient:
    """The detector's ArtifactClient, answering from files on disk."""

    def __init__(self, logs: Path) -> None:
        self._logs = logs

    def download_job_log(self, repo: str, job_id: int) -> str:
        path = self._logs / f"job-{job_id}.log"
        return path.read_text(errors="replace") if path.exists() else ""


def _detector_job(api: Dict) -> SimpleNamespace:
    return SimpleNamespace(
        id=api["id"],
        name=api["name"],
        conclusion=api["conclusion"],
        html_url=api.get("html_url", ""),
        steps=[
            SimpleNamespace(name=s["name"], conclusion=s.get("conclusion"))
            for s in api.get("steps", [])
        ],
    )


def failed_step(api: Dict) -> str:
    for step in api.get("steps", []):
        if step.get("conclusion") in ("failure", "timed_out"):
            return step.get("name", "")
    return ""


def detector_names(detector, client, api: Dict) -> Dict:
    """What the detector files for one job: test names, causes, and why not."""
    unexplained: List[str] = []
    tests, causes = detector.find_unrecorded_failures(
        client,
        "valkey-io/valkey",
        {},
        jobs=[_detector_job(api)],
        unexplained=unexplained,
    )
    names = [f"{t.test_name} in {t.test_file}" for t in tests]
    names += [c.summary[0] for c in causes]
    return {"names": names, "unexplained": bool(unexplained)}


def dashboard_names(parser, raw: str, api: Dict) -> List[Tuple[str, str]]:
    """``(name, kind)`` per row the dashboard parser stores, as the scorecard cleans it.

    A parser without ``kind`` (before the detector-compatible reader) has its
    rows classed by name.
    """
    kwargs = {"job_name": api["name"]}
    if "failed_step" in inspect.signature(parser.parse_job_log).parameters:
        kwargs["failed_step"] = failed_step(api)
    clean = []
    for f in parser.parse_job_log(raw, **kwargs):
        name = parser.sanitize_cached_failure(f.test_name)
        if name is None:
            continue
        kind = getattr(f, "kind", None)
        if kind is None:
            kind = "unattributed" if _UNATTRIBUTED.search(name) else "test"
        clean.append((name, kind))
    return clean


_VALGRIND = re.compile(r"Valgrind error")
_CRASH_BUCKET = re.compile(r": server crash$")
_UNATTRIBUTED = re.compile(r"unattributed failure$")


# The detector keys a valgrind report with no error line by its banner.
_BANNER_KEY = re.compile(
    r"Valgrind error: ==(?:\d+|<pid>)== Memcheck, a memory error detector$"
)
# Kinds of row the dashboard adds on purpose; see log_parser's docstring.
_EXTENSIONS = ("sentinel", "valgrind", "unattributed")


def compare(logs: Path, ci_agent: Path) -> Dict:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    sys.path.insert(1, str(ci_agent))
    from scripts.common.workflow_jobs import FAILED_JOB_CONCLUSIONS
    from scripts.test_failure_detector import job_failures as detector

    from valkey_oncall import log_parser as parser

    client = _LogClient(logs)
    rows = []
    for api in _load_jobs(logs):
        if api.get("conclusion") not in FAILED_JOB_CONCLUSIONS:
            continue
        path = logs / f"job-{api['id']}.log"
        if not path.exists():
            continue
        raw = path.read_text(errors="replace")
        det = detector_names(detector, client, api)
        # Compare after the dashboard's own cleaning (pid and address
        # scrubbing), which the scorecard applies to every stored name.
        det_clean = sorted(
            {n for n in map(parser.sanitize_cached_failure, det["names"]) if n}
        )
        named = dict(dashboard_names(parser, raw, api))
        dash = sorted(named)
        kinds = {n: named[n] for n in named}
        core = [n for n in dash if kinds[n] not in _EXTENSIONS]
        det_core = [n for n in det_clean if not _BANNER_KEY.search(n)]
        if dash == det_clean:
            verdict = "match"
        elif core == det_core:
            verdict = "intended"
        elif not det_clean:
            verdict = "dashboard-only"
        elif not dash:
            verdict = "detector-only"
        else:
            verdict = "differ"
        rows.append(
            {
                "run": api["_run_id"],
                "date": (api.get("started_at") or "")[:10],
                "job": api["name"],
                "step": failed_step(api),
                "dashboard": dash,
                "kinds": kinds,
                "detector": det_clean,
                "detector_unexplained": det["unexplained"],
                "verdict": verdict,
            }
        )
    return {"rows": rows, "summary": summarize(rows)}


def _valgrind_keys(rows: List[Dict], side: str) -> Set[str]:
    return {n for r in rows for n in r[side] if _VALGRIND.search(n)}


def name_level(rows: List[Dict]) -> Dict:
    """Per name instead of per job.

    ``detector_names`` is what the detector files, leaving out its banner-only
    valgrind keys (the dashboard keys those differently on purpose).
    ``found`` is how many of them the dashboard also has. ``extra`` is
    dashboard names of the detector's own kinds that the detector does not file.
    """
    detector_names = found = extra = 0
    for r in rows:
        det = [n for n in r["detector"] if not _BANNER_KEY.search(n)]
        detector_names += len(det)
        found += sum(1 for n in det if n in r["dashboard"])
        core = [n for n in r["dashboard"] if r["kinds"].get(n) not in _EXTENSIONS]
        extra += sum(1 for n in core if n not in r["detector"])
    return {
        "detector_names": detector_names,
        "found_by_dashboard": found,
        "dashboard_extra": extra,
        "recall": round(found / detector_names, 4) if detector_names else None,
    }


def _fingerprints(causes: Set[str]) -> int:
    """How many issues the detector opens for these causes.

    It keys an issue by a hash of the cause with every number replaced, so
    causes that differ only in a pid or an address are one issue.
    """
    from scripts.common.incidents import compute_fingerprint

    return len({compute_fingerprint(namespace=("cause",), shapes=(c,)) for c in causes})


def summarize(rows: List[Dict]) -> Dict:
    counts = Counter(r["verdict"] for r in rows)
    total = len(rows)
    dash_names = [n for r in rows for n in r["dashboard"]]
    return {
        "failed_jobs": total,
        "verdicts": dict(counts),
        "match_rate": round(counts["match"] / total, 4) if total else None,
        "match_or_intended_rate": (
            round((counts["match"] + counts["intended"]) / total, 4) if total else None
        ),
        "names": name_level(rows),
        "dashboard_rows": len(dash_names),
        "dashboard_crash_rows": sum(1 for n in dash_names if _CRASH_BUCKET.search(n)),
        "dashboard_unattributed_rows": sum(
            1 for n in dash_names if _UNATTRIBUTED.search(n)
        ),
        "detector_valgrind_issues": _fingerprints(_valgrind_keys(rows, "detector")),
        "dashboard_valgrind_keys": sorted(_valgrind_keys(rows, "dashboard")),
        "distinct_valgrind_keys_dashboard": len(_valgrind_keys(rows, "dashboard")),
        "detector_valgrind_keys": sorted(_valgrind_keys(rows, "detector")),
    }


def render(result: Dict) -> str:
    out = [
        "| date | job | step | verdict | dashboard | detector |",
        "|---|---|---|---|---|---|",
    ]
    for r in sorted(result["rows"], key=lambda r: (r["date"], r["job"])):
        dash = "; ".join(r["dashboard"]) or "-"
        det = "; ".join(r["detector"]) or (
            "(unexplained)" if r["detector_unexplained"] else "-"
        )
        out.append(
            f"| {r['date']} | {r['job']} | {r['step']} | {r['verdict']} | "
            f"{dash[:90]} | {det[:90]} |"
        )
    s = result["summary"]
    out += ["", f"failed jobs: {s['failed_jobs']}", f"verdicts: {s['verdicts']}"]
    out.append(f"match rate (whole job, same set of names): {s['match_rate']}")
    out.append(
        "match or intended difference (sentinel, valgrind context, "
        f"unattributed rows only): {s['match_or_intended_rate']}"
    )
    out.append(f"names: {s['names']}")
    out.append(
        f"dashboard rows: {s['dashboard_rows']} (crash bucket "
        f"{s['dashboard_crash_rows']}, unattributed {s['dashboard_unattributed_rows']})"
    )
    out.append(f"dashboard valgrind keys: {len(s['dashboard_valgrind_keys'])}")
    for k in s["dashboard_valgrind_keys"]:
        out.append(f"  - {k}")
    out.append(
        f"detector valgrind keys: {len(s['detector_valgrind_keys'])}"
        f" (issues the detector opens for them: {s['detector_valgrind_issues']})"
    )
    for k in s["detector_valgrind_keys"]:
        out.append(f"  - {k}")
    return "\n".join(out)


def main(argv: List[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--logs", required=True, type=Path)
    ap.add_argument("--ci-agent", required=True, type=Path)
    ap.add_argument("--json", type=Path, help="also write the full result here")
    args = ap.parse_args(argv)
    result = compare(args.logs, args.ci_agent)
    print(render(result))
    if args.json:
        args.json.write_text(json.dumps(result, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
