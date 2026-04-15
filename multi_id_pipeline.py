#!/usr/bin/env python3
"""Command-line entrypoint for the multi-ID Spark pipeline."""

from pipeline.utils import LOGGER
from pipeline.orchestration import run_pipeline
from pipeline.spark_session import build_spark


def main() -> None:
    """Build Spark, run the pipeline, and shut Spark down cleanly."""
    spark = build_spark()

    try:
        run_pipeline(spark)
    except Exception:
        LOGGER.exception("Pipeline execution failed")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
