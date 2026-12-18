"""Shared Windows-safe SparkSession configuration helper."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Dict


def configure_spark_env() -> str:
    """Configure Spark environment variables before SparkSession creation."""
    python_exe = sys.executable
    os.environ["PYSPARK_PYTHON"] = python_exe
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_exe
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

    import pyspark  # noqa: E402

    # Preserve a valid Spark installation (particularly in Docker).
    configured_home = os.environ.get("SPARK_HOME")
    spark_home = Path(configured_home) if configured_home else None
    submit_names = ("spark-submit", "spark-submit.cmd", "spark-submit.exe")

    if spark_home is None or not any(
        (spark_home / "bin" / name).is_file() for name in submit_names
    ):
        spark_home = Path(pyspark.__file__).resolve().parent

    os.environ["SPARK_HOME"] = str(spark_home)
    return python_exe


def build_local_spark_session(
    app_name: str,
    master: str = "local[*]",
    extra_configs: Dict[str, str] | None = None,
):
    """Create a local SparkSession with Windows loopback and Python worker settings."""
    python_exe = configure_spark_env()
    from pyspark.sql import SparkSession  # noqa: E402

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", python_exe)
        .config("spark.pyspark.driver.python", python_exe)
        .config("spark.hadoop.io.native.lib.available", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if extra_configs:
        for k, v in extra_configs.items():
            builder = builder.config(k, v)
    return builder.getOrCreate()
