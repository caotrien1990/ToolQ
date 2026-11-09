"""Calibrate each pass from completions in the same pass and backend epoch."""
from collections import deque
from datetime import datetime
import json
import re

from clm_lib.qnight_pass import calibration, percentile
from qsleep.state_io import read_json

_PASS = re.compile(r"qnight pass (\d{8}T\d{6})-\w+ RESULT=\S+ rc=\S+ elapsed=([\d.]+)s")


def intervals(ledger):
    spans = []
    try:
        with (ledger / "qnight_resident.log").open(encoding="utf8", errors="replace") as stream:
            for line in stream:
                match = _PASS.search(line)
                if match:
                    start = datetime.strptime(match[1], "%Y%m%dT%H%M%S").timestamp()
                    spans.append((start, start + float(match[2])))
    except FileNotFoundError:
        pass
    return sorted(spans)


def cluster_times(ledger, backend, model, since=0.):
    times = deque(maxlen=1000)
    try:
        with (ledger / "processed_clusters.jsonl").open(encoding="utf8") as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                    stamp = float(row["completed_at"])
                except (ValueError, TypeError, KeyError):
                    continue
                if (row.get("backend"), row.get("model")) == (backend, model) and stamp >= since:
                    times.append(stamp)
    except FileNotFoundError:
        pass
    return sorted(times)


def from_ledger(ledger, config):
    backend, model = config.get("backend"), config.get("model")
    fingerprint = (config.get("model_fingerprint") or {}).get("sha256")
    dated = []
    older = []
    epochs = [float(config.get("calibration_since") or 0.)]
    for path in (ledger / "qnight_pass_results").glob("*.json"):
        if len(path.stem) != 32:
            continue
        record = read_json(path) or {}
        summary = record.get("summary") or record.get("evidence") or {}
        old = summary.get("calibration") or {}
        seen = old.get("fingerprint")
        if not seen:
            continue
        value = record.get("timestamp") or summary.get("updated") or 0.
        stamp = (datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
                 if isinstance(value, str) else float(value))
        if seen != fingerprint:
            older.append(stamp)
        elif (old.get("backend"), old.get("model")) == (backend, model):
            dated.append((stamp, summary))
            epochs.append(float(old.get("epoch_started_at") or 0.))
    since = max(*epochs, max(older, default=0.))
    marks = cluster_times(ledger, backend, model, since=since)
    lower = max(since, marks[0] if marks else since)
    # Window other distributions alongside the same 1,000 completion markers.
    # Before any cluster completes, keep at most 1,000 same-epoch pass observations.
    rows = [row for stamp, row in sorted(dated, key=lambda x: x[0]) if stamp >= lower][-1000:]
    gaps = []
    for start, end in intervals(ledger):
        segment = [t for t in marks if start <= t <= end]
        gaps.extend(b-a for a,b in zip(segment, segment[1:]) if b > a)
    closing = [r["closing_seconds"] for r in rows if "closing_seconds" in r]
    # The immutable final remains unchanged; resident measures its closing tail.
    book = read_json(ledger / "resident_pass_accounting.json") or {}
    closing.extend(x["closing_seconds"] for x in book.get("applied", {}).values()
                   if x.get("fingerprint") == fingerprint and x.get("closing_seconds") is not None
                   and float(x.get("accounted_at", 0)) >= lower)
    waits = [e for r in rows for e in r.get("wait_events", [])]
    subprocess_waits = [e for e in waits if e.get("lane") == "subprocess"]
    metrics: dict = calibration(gaps, closing, subprocess_waits, markers=len(marks))
    inprocess = [e for e in waits if e.get("lane") == "inprocess"]
    measured = calibration([], [], inprocess) if len(inprocess) >= 200 else None
    phase_gaps = [gap for r in rows for gap in (r.get("progress") or {}).get("phase_gaps", [])]
    quiet = percentile(gaps, .99)
    if len(marks) < 200:
        quiet = max(2593.92, quiet or 0.)
    metrics.update(backend=backend, model=model, fingerprint=fingerprint, epoch_started_at=since,
                   markers=len(marks), gap_count=len(gaps), phase_samples=len(phase_gaps),
                   phase_fresh_seconds=percentile(phase_gaps, .95), quiet_seconds=quiet,
                   writer_wait_samples=len(subprocess_waits), inprocess_samples=len(inprocess),
                   inprocess_wait_s=measured["writer_wait_s"] if measured else metrics["writer_wait_s"],
                   inprocess_provisional=not measured)
    return metrics
