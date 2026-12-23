"""Exercises the orders notebooks on local Spark up to the Delta write boundary."""

import runpy
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

SOURCE = (
    Path(__file__).resolve().parents[1]
    / "examples/customer-orders/customer_orders_bundle/src"
)


def test_late_order_replays_only_its_business_date(tmp_path, monkeypatch):
    pyspark = pytest.importorskip("pyspark.sql")
    from pyspark.sql.readwriter import DataFrameWriter

    monkeypatch.chdir(tmp_path)
    spark = (
        pyspark.SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        bronze = spark.createDataFrame(
            [
                ("A", "2026-12-01", "2026-12-01", "12.50"),
                ("B", "2026-12-01", "2026-12-02", "7.50"),
                ("C", "2026-12-02", "2026-12-02", "6.00"),
            ],
            ["order_id", "order_timestamp", "_ingest_run_date", "amount"],
        ).selectExpr(
            "*",
            "'buyer' AS customer_id",
            "'paid' AS status",
            "'file' AS _source_file",
            "current_timestamp() AS _ingest_timestamp",
        )
        tables = {"main.demo.bronze_orders_raw": bronze}
        settings = {"catalog": "main", "schema": "demo", "run_date": "2026-12-01"}
        widgets = SimpleNamespace(text=lambda *args: None, get=settings.__getitem__)
        bindings = {"spark": spark, "dbutils": SimpleNamespace(widgets=widgets)}
        monkeypatch.setattr(spark, "table", tables.__getitem__)
        monkeypatch.setattr(spark.catalog, "tableExists", lambda name: True)
        predicates = []
        original_option = DataFrameWriter.option

        def record_option(writer, key, value):
            if key == "replaceWhere":
                predicates.append(value)
            return original_option(writer, key, value)

        monkeypatch.setattr(DataFrameWriter, "option", record_option)
        monkeypatch.setattr(
            DataFrameWriter,
            "saveAsTable",
            lambda writer, name: tables.update({name: writer._df}),
        )
        runpy.run_path(str(SOURCE / "transform_silver.py"), init_globals=bindings)
        runpy.run_path(str(SOURCE / "publish_gold.py"), init_globals=bindings)
        (summary,) = tables["main.demo.gold_daily_order_summary"].collect()
        assert summary.order_date == date(2026, 12, 1)
        assert summary.order_count == 2 and summary.gross_revenue == 20
        assert predicates == ["order_date = DATE '2026-12-01'"] * 2

        settings["run_date"] = "2026-12-02"
        runpy.run_path(str(SOURCE / "transform_silver.py"), init_globals=bindings)
        assert [
            row.order_id for row in tables["main.demo.silver_orders"].collect()
        ] == ["C"]
        settings["run_date"] = "2026-12-03"
        with pytest.raises(ValueError, match="No orders"):
            runpy.run_path(str(SOURCE / "transform_silver.py"), init_globals=bindings)
        assert len(predicates) == 3
    finally:
        spark.stop()
