"""Pipeline orchestration entry points.

The same stage functions are used by the Airflow DAG (one task per stage) and by the CLI:

    python -m etl.pipeline run                       # init + every stage, new run id
    python -m etl.pipeline run --run-id my_run
    python -m etl.pipeline stage validate --run-id my_run
    python -m etl.pipeline init-db
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone

from etl import db
from etl.extract import extract_amazon, extract_olist, extract_states
from etl.load import run_load, save_rejects
from etl.logger import get_logger
from etl.quality import run_quality_checks
from etl.transform import run_transform
from etl.validate import enforce_thresholds, run_validate

log = get_logger("pipeline")


def stage_init(run_id: str) -> dict:
    db.init_schema()
    db.start_run(run_id)
    return {"schema": "ok"}


def stage_extract_olist(run_id: str) -> dict:
    return extract_olist(run_id, already_loaded=db.processed_files())


def stage_extract_amazon(run_id: str) -> dict:
    return extract_amazon(run_id, already_loaded=db.processed_files())


def stage_extract_states(run_id: str) -> dict:
    return extract_states(run_id, already_loaded=db.processed_files())


def stage_validate(run_id: str) -> dict:
    reports, rejected = run_validate(run_id)
    saved = save_rejects(run_id, rejected)
    enforce_thresholds(reports)  # raises AFTER the rejects are persisted for debugging
    return {"rejected_rows": saved,
            **{r.dataset: {"total": r.total, "valid": r.valid} for r in reports if r.total}}


def stage_transform(run_id: str) -> dict:
    return run_transform(run_id)


def stage_load(run_id: str) -> dict:
    return run_load(run_id)


def stage_quality(run_id: str) -> dict:
    return run_quality_checks(run_id)


STAGES = {
    "init": stage_init,
    "extract_olist": stage_extract_olist,
    "extract_amazon": stage_extract_amazon,
    "extract_states": stage_extract_states,
    "validate": stage_validate,
    "transform": stage_transform,
    "load": stage_load,
    "quality": stage_quality,
}


def run_all(run_id: str) -> dict:
    stats: dict = {}
    name = "init"
    try:
        for name, fn in STAGES.items():
            log.info("===== stage: %s (run %s) =====", name, run_id)
            stats[name] = fn(run_id)
    except Exception as exc:
        log.exception("Run %s failed in stage %s", run_id, name)
        try:
            db.finish_run(run_id, "failed", stats, error=f"{name}: {exc}"[:2000])
        except Exception:  # noqa: BLE001 - never hide the original error
            log.exception("could not record the failure")
        raise
    db.finish_run(run_id, "success", stats)
    log.info("Run %s finished successfully", run_id)
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="E-commerce ETL pipeline")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_run = sub.add_parser("run", help="run every stage")
    p_run.add_argument("--run-id")
    p_stage = sub.add_parser("stage", help="run a single stage")
    p_stage.add_argument("name", choices=list(STAGES))
    p_stage.add_argument("--run-id", required=True)
    sub.add_parser("init-db", help="create database, schemas, tables, indexes and views")
    args = parser.parse_args(argv)

    if args.cmd == "init-db":
        db.init_schema()
    elif args.cmd == "run":
        run_all(args.run_id or "manual__" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S"))
    else:
        print(STAGES[args.name](args.run_id))
    return 0


if __name__ == "__main__":
    sys.exit(main())
