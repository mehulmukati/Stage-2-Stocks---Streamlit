"""One bounded recovery attempt; independent scheduled slots provide delayed retries."""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import IST  # noqa: E402
from scripts.refresh_market_data import (  # noqa: E402
    DATASET_SERIES,
    check_publication,
    completed_session,
    market_requests,
    missing_requested_series,
    publication_coverage,
    refresh_prices,
)

SCHEDULES = {"15 14 * * *", "15 15 * * *", "15 17 * * *", "15 3 * * *", "15 9 * * *"}
FINAL_SCHEDULE = "15 9 * * *"


def recovery_plan(schedule="", now=None, target_date=None):
    """Pin delayed/queued runs to their scheduled slot, including across midnight."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("Recovery time must include a timezone")
    nominal = now.astimezone(timezone.utc)
    if schedule:
        if schedule not in SCHEDULES:
            raise ValueError(f"Unknown recovery schedule: {schedule}")
        minute, hour, *_ = schedule.split()
        slot = nominal.replace(hour=int(hour), minute=int(minute), second=0, microsecond=0)
        nominal = slot if slot <= nominal else slot - timedelta(days=1)
    target = target_date or completed_session(nominal.astimezone(IST))
    # Also validates explicit workflow inputs before they enter logs or outputs.
    target = datetime.strptime(target, "%Y-%m-%d").strftime("%Y-%m-%d")
    deadline = (datetime.strptime(target, "%Y-%m-%d") + timedelta(days=1)).replace(hour=14, minute=45, tzinfo=IST)
    return dict(
        target_date=target,
        final_attempt=schedule == FINAL_SCHEDULE,
        scheduled_at=nominal.isoformat(),
        attempt_allowed=not schedule or nominal <= deadline,
    )


def run_attempt(plan, force=False, *, dataset=None, checkpoint=None):
    """Use accepted coverage as the success marker; page reads never fetch upstream."""
    import market_data as md
    from scripts.refresh_constituents import refresh as refresh_constituents

    target = plan["target_date"]
    report = dict(plan)
    accepted = False
    kinds = DATASET_SERIES.get(dataset)
    check_options = {"dataset": dataset} if dataset else {}
    try:
        if not force:
            try:
                coverage = check_publication(target, **check_options)
                report.update(coverage)
            except RuntimeError:
                pass
            else:
                accepted = not coverage["missing_target_benchmarks"]
                snapshot = None if dataset == "indices" else md.load_snapshot(include_indices=dataset != "stocks")
                prices = md.load_index_prices()[0] if snapshot is None else snapshot.prices
                requests = market_requests(snapshot, target, kinds)
                missing = missing_requested_series(prices, requests, target)
                report["missing_target_series"] = sorted(missing)
                if not missing and accepted:
                    return report | {"status": "already_current"}
        if not force and not plan.get("attempt_allowed", True):
            if accepted:
                return report | {"status": "already_current", "recovery_window_exhausted": True}
            raise RuntimeError("Scheduled recovery window exhausted; no further provider requests for this session")
        if dataset != "indices":
            refresh_constituents()
        refresh_options = {}
        if dataset:
            refresh_options = dict(dataset=dataset, missing_only=not force, checkpoint=checkpoint)
        report.update(refresh_prices(target_date=target, require_coverage=True, **refresh_options))
        report.update(check_publication(target, **check_options))
        if dataset == "indices" and report["missing_target_benchmarks"]:
            raise RuntimeError("Required benchmarks missing: " + ", ".join(report["missing_target_benchmarks"]))
        return report | {"status": "recovered"}
    except Exception as exc:
        report["error"] = str(exc)
        # Keep attempted coverage separate: accepted coverage below still describes
        # the unchanged file, rather than erasing the evidence of a partial response.
        if hasattr(exc, "candidate_coverage"):
            report["candidate_coverage"] = exc.candidate_coverage
            report["provider_errors"] = exc.provider_errors
            report["provider_diagnostics"] = getattr(exc, "provider_diagnostics", {})
        try:
            if dataset == "indices":
                report.update(check_publication(target, dataset=dataset))
            else:
                snapshot = md.load_snapshot(include_indices=dataset != "stocks")
                report.update(publication_coverage(snapshot.prices, snapshot.symbols(as_of=target), target, dataset))
            if dataset and accepted and not force and hasattr(exc, "candidate_coverage"):
                return report | {"status": "already_current"}
        except Exception as source_error:
            report["coverage_error"] = str(source_error)
        return report | {"status": "failed"}


def run_split_attempt(plan, force=False, checkpoint=None):
    stocks = run_attempt(plan, force, dataset="stocks", checkpoint=checkpoint)
    indices = run_attempt(plan, force, dataset="indices")
    return combine_reports(stocks, indices)


def combine_reports(stocks, indices):
    datasets = {"stocks": stocks, "indices": indices}
    errors = [f"{dataset}: {report['error']}" for dataset, report in datasets.items() if report["status"] == "failed"]
    status = "failed" if errors else "recovered"
    if all(report["status"] == "already_current" for report in datasets.values()):
        status = "already_current"
    return stocks | {
        "datasets": datasets,
        "missing_target_benchmarks": indices.get("missing_target_benchmarks", []),
        "status": status,
        "error": "; ".join(errors) if errors else "none",
    }


def describe_report(report):
    target = report["target_date"]
    missing = report.get("missing_target_symbols", [])
    candidate = report.get("candidate_coverage")
    attempted = (
        f"Rejected candidate coverage: {candidate['target_session_symbol_count']}/"
        f"{candidate['current_symbol_count']} current stocks; missing benchmarks: "
        f"{', '.join(candidate['missing_target_benchmarks']) or 'none'}\n\n"
        if candidate
        else ""
    )
    errors = report.get("provider_errors", report.get("errors", {}))
    details = "".join(f"- {symbol}: {reason}\n" for symbol, reason in sorted(errors.items())[:20])
    diagnostics = (
        f"\nProvider/symbol diagnostics ({len(errors)}; full list in artifact):\n\n{details}" if errors else ""
    )
    retry = (
        "This attempt failed; later scheduled recovery slots may retry through 2:45 PM IST the next day.\n\n"
        if report["status"] == "failed" and not report.get("final_attempt") and report.get("attempt_allowed", True)
        else ""
    )
    indices = report.get("datasets", {}).get("indices")
    index_summary = ""
    if indices:
        stocks = report["datasets"]["stocks"]
        dates = ", ".join(
            f"{name} ({day or 'unavailable'})"
            for name, day in indices.get("index_latest_dates", {}).items()
            if day != target
        )
        index_summary = (
            f"Stock refresh: **{stocks['status']}**\n\n"
            f"Index refresh: **{indices['status']}**\n\n"
            f"Stale index closes: {dates or 'none'}\n\n"
        )
    return (
        f"## Market data recovery: {target}\n\n"
        f"Status: **{report['status']}**\n\n{index_summary}"
        f"Latest accepted price date: {report.get('max_price_date') or 'unavailable'}\n\n"
        f"Accepted target coverage: {report.get('target_session_symbol_count', 0)}/"
        f"{report.get('current_symbol_count', 0)} current stocks\n\n"
        f"Missing benchmarks: {', '.join(report.get('missing_target_benchmarks', [])) or 'none'}\n\n"
        f"Missing stocks ({len(missing)}): {', '.join(missing[:40]) or 'none'}"
        f"{' (full list in recovery artifact)' if len(missing) > 40 else ''}\n\n"
        f"Yahoo fallback: {len(report.get('fallback_accepted_series', []))} accepted / "
        f"{len(report.get('fallback_requested_series', []))} requested series\n\n"
        f"Remaining requested series: "
        f"{len(report['missing_target_series']) if 'missing_target_series' in report else 'not evaluated'}\n\n"
        f"{attempted}{retry}"
        f"Failure reason: {report.get('error', 'none')}\n{diagnostics}"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan-only", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dataset", choices=DATASET_SERIES)
    mode.add_argument("--combine-reports", action="store_true")
    options = parser.parse_args()
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text()) if os.getenv("GITHUB_EVENT_PATH") else {}
    created = os.getenv("RECOVERY_RUN_CREATED_AT")
    now = datetime.fromisoformat(created.replace("Z", "+00:00")) if created else None
    inputs = event.get("inputs") or {}
    plan = recovery_plan(event.get("schedule", ""), now=now, target_date=inputs.get("target_date") or None)
    plan["final_attempt"] = plan["final_attempt"] or str(inputs.get("final_attempt", "false")).lower() == "true"
    if os.getenv("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as handle:
            handle.write(f"target_date={plan['target_date']}\nfinal_attempt={str(plan['final_attempt']).lower()}\n")
    if options.plan_only:
        return 0
    import market_data as md

    force = str(inputs.get("force", "false")).lower() == "true"
    output = md.ROOT / "outputs"
    output.mkdir(parents=True, exist_ok=True)
    checkpoint = output / "stock_refresh_pending.parquet"
    path = output / "market_refresh_status.json"
    if options.dataset:
        dataset = options.dataset
        report = run_attempt(plan, force, dataset=dataset, checkpoint=checkpoint if dataset == "stocks" else None)
        path = output / f"market_refresh_{dataset}.json"
    elif options.combine_reports:
        reports = []
        for dataset in DATASET_SERIES:
            report_path = output / f"market_refresh_{dataset}.json"
            if report_path.is_file():
                reports.append(json.loads(report_path.read_text(encoding="utf-8")))
            else:
                reports.append(plan | {"status": "failed", "error": "Refresh stopped before writing its report"})
        report = combine_reports(*reports)
    elif md.INDEX_PATH.is_file():
        report = run_split_attempt(plan, force, checkpoint)
    else:
        report = run_attempt(plan, force)
    path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    if options.dataset:
        print(f"{options.dataset}: {report['status']} ({report.get('error', 'none')})")
        return 1 if report["status"] == "failed" else 0
    summary = describe_report(report)
    print(summary)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as handle:
            handle.write(summary)
    return 1 if report["status"] == "failed" else 0


if __name__ == "__main__":
    sys.exit(main())
