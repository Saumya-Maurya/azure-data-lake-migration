"""
Pipeline Orchestrator
=====================
Ties extract → quality check → transform (SCD) → load → optimize together.

Usage:
  python src/pipeline.py --mode full_load
  python src/pipeline.py --mode incremental
  python src/pipeline.py --mode full_load --table customers
"""

import argparse
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config.config_loader import load_config, get_table_configs
from src.utils.spark_session import create_spark_session
from src.extract.source_extractor import SourceExtractor
from src.transform.data_quality import DataQualityChecker
from src.transform.scd_processor import SCD2Processor
from src.load.delta_writer import DeltaLakeWriter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pipeline")


def run_pipeline(mode: str, target_table: str = None):
    run_start = time.time()
    log.info("=" * 60)
    log.info("Pipeline starting | mode=%s | table=%s", mode, target_table or "ALL")
    log.info("=" * 60)

    cfg        = load_config()
    spark      = create_spark_session()
    extractor  = SourceExtractor(spark, cfg["source"])
    dq_checker = DataQualityChecker(cfg["data_quality"])
    scd_proc   = SCD2Processor(spark, cfg["delta_lake"]["base_path"])
    writer     = DeltaLakeWriter(spark, cfg["delta_lake"])
    tables     = get_table_configs(cfg)

    if target_table:
        tables = [t for t in tables if t.name == target_table]
        if not tables:
            log.error("Table '%s' not found in config", target_table)
            sys.exit(1)

    pipeline_stats = []

    for table in tables:
        table_start = time.time()
        log.info("--- Processing table: %s ---", table.name)

        try:
            # 1. Extract
            if mode == "full_load":
                df = extractor.extract_full(table)
            else:
                watermark = extractor.get_watermark(table.name)
                df = extractor.extract_incremental(table, watermark)

            # 2. Data quality
            result = dq_checker.run(df, table)
            dq_checker.assert_pass(result)

            # 3. Transform + Load (SCD)
            if table.scd_type == 2:
                stats = scd_proc.apply_scd2(df, table)
            else:
                stats = scd_proc.apply_scd1(df, table)

            # 4. Optimize
            zorder = [table.primary_key] if table.primary_key else None
            writer.optimize(table.name, zorder_cols=zorder)

            # 5. Stats
            writer.log_table_stats(table.name)
            storage = writer.get_storage_stats(table.name)

            elapsed = round(time.time() - table_start, 2)
            pipeline_stats.append({
                "table":         table.name,
                "status":        "SUCCESS",
                "scd_type":      table.scd_type,
                "rows_inserted": stats["rows_inserted"],
                "rows_expired":  stats["rows_expired"],
                "elapsed_sec":   elapsed,
                "size_mb":       storage.get("size_mb", "—"),
            })
            log.info("Completed %s in %.1fs", table.name, elapsed)

        except Exception as e:
            elapsed = round(time.time() - table_start, 2)
            log.error("FAILED %s after %.1fs: %s", table.name, elapsed, e, exc_info=True)
            pipeline_stats.append({
                "table": table.name, "status": "FAILED",
                "error": str(e), "elapsed_sec": elapsed,
            })

    total_elapsed = round(time.time() - run_start, 2)
    log.info("=" * 60)
    log.info("Pipeline complete in %.1fs", total_elapsed)
    log.info("=" * 60)

    for s in pipeline_stats:
        if s["status"] == "SUCCESS":
            log.info(
                "  %-20s SUCCESS | inserted=%d expired=%d | %.1fs | %sMB",
                s["table"], s["rows_inserted"], s["rows_expired"],
                s["elapsed_sec"], s["size_mb"],
            )
        else:
            log.error("  %-20s FAILED  | %s", s["table"], s.get("error", ""))

    failed = [s for s in pipeline_stats if s["status"] == "FAILED"]
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Azure Data Lake Migration Pipeline")
    parser.add_argument("--mode",  choices=["full_load", "incremental"], default="full_load")
    parser.add_argument("--table", default=None, help="Run single table only")
    args = parser.parse_args()
    run_pipeline(args.mode, args.table)
