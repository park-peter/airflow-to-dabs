"""Exercises the orders notebooks on local Spark up to the Delta write boundary."""

import runpy
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

SOURCE = (
    Path(__file__).resolve().parents[1]
    / "examples/customer-orders/customer_orders_bundle/src"
)


def test_late_order_replays_only_its_business_date(tmp_path, monkeypatch):
    pyspark = pytest.importorskip("pyspark.sql")
    from pyspark.sql import functions as F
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
                ("A", "2026-12-01", "2026-12-02", "12.50"),
                ("B", "2026-12-01", "2026-12-02", "7.50"),
                ("C", "2026-12-02", "2026-12-02", "6.00"),
            ],
            ["order_id", "order_timestamp", "_ingest_run_date", "amount"],
        ).selectExpr(
            "*",
            "'buyer' AS customer_id",
            "'paid' AS status",
            "concat('file-', _ingest_run_date) AS _source_file",
            "cast(_ingest_run_date as timestamp) AS _ingest_timestamp",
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

        silver = tables["main.demo.silver_orders"]
        assert silver.where("order_id = 'A'").first()._source_file == "file-2026-12-01"

        conflict = bronze.where("order_id = 'A'").withColumn("amount", F.lit("13.50"))
        tables["main.demo.bronze_orders_raw"] = bronze.unionByName(conflict)
        with pytest.raises(ValueError, match="Conflicting order versions"):
            runpy.run_path(str(SOURCE / "transform_silver.py"), init_globals=bindings)
        assert tables["main.demo.silver_orders"] is silver
        assert len(predicates) == 2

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


@pytest.mark.parametrize(
    ("flag", "validation_failed", "expected_publish"),
    [
        ("true", False, True),
        ("false", False, True),
        ("true", True, False),
        (None, False, False),
        ("False", False, False),
        ("", False, False),
    ],
)
def test_validation_join(flag, validation_failed, expected_publish):
    """Checks the two branch edges and models NONE_FAILED with all-excluded propagation."""
    resource = SOURCE.parent / "resources/customer_orders_job.yml"
    job = yaml.safe_load(resource.read_text())["resources"]["jobs"]["customer_orders_lakeflow_job"]
    tasks = {task["task_key"]: task for task in job["tasks"]}
    choice = tasks["choose_validation"]
    assert choice["depends_on"] == [{"task_key": "dq_order_totals"}]
    assert choice["condition_task"] == {
        "left": "{{job.parameters.run_full_validation}}",
        "op": "EQUAL_TO",
        "right": "true",
    }
    outcome = None if flag is None else str(flag == "true").lower()
    states = {}
    for arm, selected in (("full_validation", "true"), ("skip_full_validation", "false")):
        assert tasks[arm]["depends_on"] == [{"task_key": "choose_validation", "outcome": selected}]
        if selected != outcome:
            states[arm] = "excluded"
        elif arm == "full_validation":
            states[arm] = "failed" if validation_failed else "success"
        else:
            notebook = tasks[arm]["notebook_task"]
            assert notebook["base_parameters"]["run_full_validation"] == choice["condition_task"]["left"]
            widgets = SimpleNamespace(text=lambda *args: None, get={"run_full_validation": flag}.__getitem__)
            try:
                runpy.run_path(
                    str(resource.parent / notebook["notebook_path"]),
                    init_globals={"dbutils": SimpleNamespace(widgets=widgets)},
                )
            except ValueError as error:
                assert "must be exactly true or false" in str(error)
                states[arm] = "failed"
            else:
                states[arm] = "success"

    join = tasks["publish_gold"]
    assert join["run_if"] == "NONE_FAILED"
    assert join["depends_on"] == [{"task_key": arm} for arm in states]
    publish = "failed" not in states.values() and "success" in states.values()
    assert publish is expected_publish
