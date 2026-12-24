"""Structural checks for the skill's behavior-shaping rules.

`SKILL.md` is the single instruction surface; it defers detail to `references/`. These
tests check two things that survive rewording:

* every hardening rule is carried by `SKILL.md`, matched on `<!-- contract: id -->`
  anchors rather than on sentences;
* the parts with machine-readable structure (bundle YAML, Make recipes, code fences,
  operator sections, plugin manifests) assert on that structure.

Run with: make test
"""

from __future__ import annotations

import ast
import json
import re
from datetime import date, timedelta
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
# Every rule an agent must apply. Removing a rule's anchor from SKILL.md fails here.
REQUIRED_CONTRACTS = frozenset(
    {
        "bundles-product-name",
        "no-guessed-executable-default",
        "branch-datetime-dayofweek",
        "constant-sensors",
        "file-arrival-queue",
        "recursive-listing",
        "mixed-schedule-manual",
        "soft-fail-condition-gate",
        "retained-sensor-poke",
        "spark-python-plain-script",
        "lifecycle-retry-disclosure",
        "manifest-recipe-guard",
        "required-var-not-a-fix",
        "dataset-or-time-schedule",
        "dataproc-payload-routing",
        "dbt-intersected-selector",
        "serverless-default-compute",
        "shared-default-args",
        "dbt-shell-command-word",
        "resolve-imported-code",
        "host-environment-references",
        "default-timezone-disclosure",
        "paused-cutover",
        "managed-airflow-handoff",
        "publication-replay",
        "run-now-parameters",
        "ready-to-deploy-summary",
        "target-platform-migration",
        "parse-time-dag-generation",
        "worker-runtime-dependencies",
        "policy-settings-mapping",
    }
)

_ANCHOR = re.compile(r"<!--\s*contract:\s*([a-z0-9-]+)\s*-->")
_FENCED_PYTHON = re.compile(r"```python\n(.*?)```", re.DOTALL)
_FENCED_YAML = re.compile(r"```yaml\n(.*?)```", re.DOTALL)


def _text(relative_path: str) -> str:
    return (ROOT / relative_path).read_text(encoding="utf-8")


def _anchors(relative_path: str) -> set[str]:
    return set(_ANCHOR.findall(_text(relative_path)))


def test_skill_frontmatter_carries_only_the_discovery_keys():
    # Claude/Cursor skill frontmatter supports `name` and `description`; the version of
    # record is the git tag.
    body = _text("SKILL.md")
    assert body.startswith("---\n")
    frontmatter = yaml.safe_load(body.split("---\n", 2)[1])

    assert set(frontmatter) == {"name", "description"}
    assert "Declarative Automation Bundles" in frontmatter["description"]


def test_plugin_manifests_install_the_root_skill():
    # The repo is its own single-plugin marketplace; the root SKILL.md loads as the plugin's
    # only skill. With no manifest version, installs are keyed to the git commit.
    skill_name = yaml.safe_load(_text("SKILL.md").split("---\n", 2)[1])["name"]
    plugin = json.loads(_text(".claude-plugin/plugin.json"))
    marketplace = json.loads(_text(".claude-plugin/marketplace.json"))
    [entry] = marketplace["plugins"]

    assert plugin["name"] == skill_name
    assert entry["name"] == skill_name
    assert entry["source"] == "./"
    assert "version" not in plugin
    assert "version" not in entry
    assert not (ROOT / "skills").exists(), "a skills/ directory would replace the root SKILL.md"


def test_gap_resolver_vendors_dataproc_knowledge():
    provider = json.loads(_text("providers/flowx-gap-resolver/provider.json"))
    knowledge_paths = {entry["path"] for entry in provider["knowledge"]}

    assert "../../references/dataproc-migration.md" in knowledge_paths


def test_skill_carries_every_hardening_contract():
    missing = sorted(REQUIRED_CONTRACTS - _anchors("SKILL.md"))
    assert not missing, f"SKILL.md is missing contracts: {missing}"


def test_skill_declares_no_unknown_contract():
    unknown = sorted(_anchors("SKILL.md") - REQUIRED_CONTRACTS)
    assert not unknown, f"SKILL.md declares unknown contracts: {unknown}"


def test_recursive_listing_helper_is_bounded_and_portable():
    for relative_path in ("references/operator-mapping.md",):
        blocks = [b for b in _FENCED_PYTHON.findall(_text(relative_path)) if "list_files_recursive" in b]
        assert blocks, f"{relative_path} has no list_files_recursive definition"
        for block in blocks:
            code = "\n".join(
                line for line in block.splitlines() if not line.lstrip().startswith("#")
            )
            assert "entry.isDir()" not in code, f"{relative_path}: isDir() is absent from the SDK FileInfo"
            assert 'endswith("/")' in code, f"{relative_path}: directory test must use the trailing slash"
            assert "TimeoutError" in code, f"{relative_path}: listing walk needs a timeout"
            assert "MAX_FILES" in code, f"{relative_path}: listing walk needs a size bound"


def test_documented_file_arrival_jobs_enable_queueing():
    # A file_arrival trigger without `queue` drops arrivals detected at the concurrency limit.
    for relative_path in (
        "references/schedule-trigger-mapping.md",
        "references/dab-schema-reference.md",
        "assets/templates/job-resource.yml.tmpl",
    ):
        body = _text(relative_path)
        for block in _FENCED_YAML.findall(body) or [body]:
            if "file_arrival:" in block:
                assert "queue:" in block, f"{relative_path}: file_arrival block without queue"


def test_checked_in_file_arrival_job_enables_queueing():
    resource = yaml.safe_load(
        _text("examples/customer-orders/customer_orders_bundle/resources/customer_orders_job.yml")
    )
    job = resource["resources"]["jobs"]["customer_orders_lakeflow_job"]

    assert "file_arrival" in job["trigger"]
    assert job["queue"] == {"enabled": True}


def test_widened_ingestion_scope_is_disclosed_in_the_example_notes():
    # The source sensor globs one partition (`orders/<ds>/*.json`) while the trigger and
    # Auto Loader read the whole landing prefix, so the notes must name the scope
    # difference and say `_ingest_run_date` labels the run instead of filtering it.
    dag = _text("examples/customer-orders/airflow/customer_orders_dag.py")
    ingestion = _text("examples/customer-orders/customer_orders_bundle/src/ingest_bronze.py")
    notes = _text("examples/customer-orders/customer_orders_bundle/MIGRATION_NOTES.md")

    assert 'bucket_key="orders/{{ ds }}/*.json"' in dag
    assert '.option("pathGlobFilter", "*.json")' in ingestion

    scope_row = next(line for line in notes.splitlines() if line.startswith("| File discovery scope"))
    assert "basename" in scope_row
    assert "not a partition filter" in scope_row
    assert "_ingest_run_date" in scope_row


def test_generated_job_template_enables_queueing_by_default():
    template = yaml.safe_load(_text("assets/templates/job-resource.yml.tmpl"))
    job = next(iter(template["resources"]["jobs"].values()))

    assert job["queue"] == {"enabled": True}


_COMPUTE_FIELDS = ("job_cluster_key", "new_cluster", "existing_cluster_id")
_ENVIRONMENT_TASKS = ("spark_python_task", "python_wheel_task", "dbt_task")


def _tasks(node):
    if isinstance(node, dict):
        if any(key.endswith("_task") for key in node) and "task_key" in node:
            yield node
        for value in node.values():
            yield from _tasks(value)
    elif isinstance(node, list):
        for value in node:
            yield from _tasks(value)


def test_generated_templates_default_to_serverless_with_required_compute_variables():
    bundle = yaml.safe_load(_text("assets/templates/databricks.yml.tmpl"))
    job = next(iter(yaml.safe_load(_text("assets/templates/job-resource.yml.tmpl"))["resources"]["jobs"].values()))

    for name in ("spark_version", "node_type_id", "warehouse_id"):
        assert "default" not in bundle["variables"][name], f"{name} must be a required variable"
    assert "job_clusters" not in job
    assert not any(field in task for task in job["tasks"] for field in _COMPUTE_FIELDS)


def test_no_placeholder_defaults_for_compute_or_warehouse_variables():
    placeholder_default = re.compile(r'default:\s*"?<(SPARK_VERSION|NODE_TYPE_ID|WAREHOUSE_ID)>')
    paths = [ROOT / "SKILL.md", ROOT / "README.md"]
    paths += list((ROOT / "references").glob("*.md")) + list((ROOT / "assets" / "templates").glob("*.tmpl"))
    paths += list((ROOT / "examples").glob("*/*_bundle/databricks.yml"))

    for path in paths:
        assert not placeholder_default.search(path.read_text(encoding="utf-8")), (
            f"{path.relative_to(ROOT)} gives a compute or warehouse variable a placeholder default"
        )


def test_serverless_python_wheel_and_dbt_tasks_reference_an_environment():
    documents = [
        (relative_path, block)
        for relative_path in ("references/dab-schema-reference.md", "references/operator-mapping.md",
                              "references/conversion-examples.md", "references/dataproc-migration.md")
        for block in _FENCED_YAML.findall(_text(relative_path))
    ]
    documents += [
        (str(path.relative_to(ROOT)), path.read_text(encoding="utf-8"))
        for path in (ROOT / "examples").glob("*/*_bundle/resources/*.yml")
    ]

    for relative_path, block in documents:
        try:
            parsed = yaml.safe_load(block)
        except yaml.YAMLError:
            continue
        for task in _tasks(parsed):
            if any(kind in task for kind in _ENVIRONMENT_TASKS) and not any(field in task for field in _COMPUTE_FIELDS):
                assert "environment_key" in task, (
                    f"{relative_path}: serverless task {task['task_key']} needs an environment_key"
                )


def test_operator_sections_declare_a_databricks_mapping():
    # Family sections cover several operators through a decision tree and route to the
    # per-operator sections instead of naming one task type.
    family_sections = {
        "Snowflake operators (snowflake provider)",
        "dbt CLI Operators (DbtOperator / DbtRunOperator / DbtTestOperator / DbtSeedOperator / DbtSnapshotOperator / DbtBuildOperator)",
        "Cosmos DbtDag / DbtTaskGroup (astronomer-cosmos)",
        "Cloud & messaging operator families",
    }
    body = _text("references/operator-mapping.md")

    for section in re.split(r"^### ", body, flags=re.MULTILINE)[1:]:
        name = section.split("\n", 1)[0].strip()
        if name in family_sections:
            continue
        assert "**DABs task type:**" in section or "**DABs equivalent:**" in section, (
            f"operator section '{name}' declares no DABs mapping"
        )


def test_new_operator_sections_reach_the_readme_coverage_table():
    readme = _text("README.md")
    for operator in (
        "BranchDateTimeOperator",
        "BranchDayOfWeekOperator",
        "BashSensor",
        "PythonSensor",
        "DataprocSubmitJobOperator",
        "DataprocCreateBatchOperator",
        "DataprocJobSensor",
        "DataprocBatchSensor",
    ):
        assert f"`{operator}`" in readme, f"{operator} is absent from the README coverage table"


def test_dataproc_reference_routes_payloads_and_compute_constraints():
    body = _text("references/dataproc-migration.md")

    for operator in (
        "DataprocSubmitJobOperator",
        "ManagedSparkSubmitJobOperator",
        "DataprocCreateBatchOperator",
        "DataprocCreateClusterOperator",
        "DataprocJobSensor",
        "DataprocBatchSensor",
    ):
        assert operator in body

    expected_routes = {
        "pyspark_job": "spark_python_task",
        "pyspark_batch": "spark_python_task",
        "pyspark_notebook_batch": "notebook_task",
        "spark_job": "spark_jar_task",
        "spark_batch": "spark_jar_task",
        "spark_sql_job": "sql_task",
        "spark_r_job": "notebook_task",
    }
    for discriminator, task_type in expected_routes.items():
        row = next(
            line
            for line in body.splitlines()
            if line.startswith("|") and f"`{discriminator}`" in line
        )
        assert f"`{task_type}`" in row

    spark_r_row = next(
        line for line in body.splitlines() if line.startswith("|") and "`spark_r_job`" in line
    )
    assert "classic" in spark_r_row.lower()

    recognition = body.split("## Recognition", 1)[1].split("## Inventory contract", 1)[0].lower()
    assert "preferred" not in recognition
    assert "compatibility" not in recognition


def test_dataproc_example_collapses_lifecycle_to_one_native_task():
    bundle = yaml.safe_load(_text("examples/dataproc/dataproc_events_bundle/databricks.yml"))
    resource = yaml.safe_load(
        _text("examples/dataproc/dataproc_events_bundle/resources/dataproc_events_job.yml")
    )
    notes = _text("examples/dataproc/dataproc_events_bundle/MIGRATION_NOTES.md")
    job = resource["resources"]["jobs"]["dataproc_events_job"]

    assert all("default" not in bundle["variables"][key] for key in ("spark_version", "node_type_id"))
    assert [task["task_key"] for task in job["tasks"]] == ["transform_events"]
    assert "spark_python_task" in job["tasks"][0]
    assert "spark_submit_task" not in json.dumps(resource)
    assert all(prefix not in json.dumps(resource) for prefix in ("yarn:", "hdfs:", "mapred:"))

    parameters = {parameter["name"]: parameter["default"] for parameter in job["parameters"]}
    assert parameters["run_date"] == ""
    assert parameters["trigger_date"] == "{{job.trigger.time.iso_date}}"

    retry_section = notes.split("## Retry and lifecycle differences", 1)[1]
    assert "| Airflow retry boundary | Lakeflow retry boundary | Repeated-side-effect risk |" in retry_section

    logical_date_section = notes.split("## Logical date semantics", 1)[1]
    assert "Airflow 2" in logical_date_section
    assert "previous" in logical_date_section.lower()

    backfill_row = next(
        line for line in logical_date_section.splitlines() if line.startswith("| Native backfill |")
    )
    assert "`run_date` remains empty" in backfill_row
    assert "`trigger_date={{backfill.iso_date}}`" in backfill_row


def test_dataproc_spark_python_task_uses_a_plain_python_file():
    script = _text("examples/dataproc/dataproc_events_bundle/src/transform_events.py")
    first_line = script.splitlines()[0]

    assert "Databricks notebook source" not in first_line
    assert "argparse.ArgumentParser()" in script
    assert "timedelta(days=1)" in script


def test_dataproc_example_preserves_airflow_2_logical_date():
    module = ast.parse(
        _text("examples/dataproc/dataproc_events_bundle/src/transform_events.py")
    )
    resolver = next(
        node
        for node in module.body
        if isinstance(node, ast.FunctionDef) and node.name == "resolve_run_date"
    )
    namespace = {"date": date, "timedelta": timedelta}
    exec(compile(ast.Module(body=[resolver], type_ignores=[]), "<resolver>", "exec"), namespace)

    assert namespace["resolve_run_date"]("", "2026-01-02") == "2026-01-01"
    assert namespace["resolve_run_date"]("2025-12-15", "2026-01-02") == "2025-12-15"


def test_dataproc_sensor_mapping_treats_batch_output_as_an_object():
    body = _text("references/operator-mapping.md")
    section = body.split("### DataprocJobSensor / DataprocBatchSensor", 1)[1].split("\n### ", 1)[0]

    assert "`batch_id`" in section
    assert re.search(r"batch (dictionary|dict|object)", section, re.IGNORECASE)


def test_backfill_date_is_not_described_as_airflow_interval_start():
    for relative_path in (
        "references/dab-schema-reference.md",
        "references/schedule-trigger-mapping.md",
    ):
        lines = [line for line in _text(relative_path).splitlines() if "backfill.iso_date" in line]
        assert lines
        assert any("scheduled trigger date" in line.lower() for line in lines)


def test_manifest_recipe_fails_when_dbt_does_not_write_manifest():
    for relative_path in (
        "assets/templates/dbt-Makefile.tmpl",
        "examples/dbt-cosmos/orders_analytics_bundle/Makefile",
    ):
        assert 'test -f "target/$(TARGET)/manifest.json"' in _text(relative_path)


def test_no_superseded_terms_remain():
    # `fail_stop` and `entry.isDir()` are named where the docs record what replaced them,
    # so they are checked in the sections that must not prescribe them, not repo-wide.
    superseded = ("SpecsHandler", "tests_<resource>", "databricks-dbt-factory==0.2.")
    scanned = list(ROOT.glob("*.md")) + list((ROOT / "references").glob("*.md"))

    for path in scanned:
        body = path.read_text(encoding="utf-8")
        for term in superseded:
            assert term not in body, f"{path.relative_to(ROOT)} still references '{term}'"


_EXAMPLE_BUNDLES = sorted((ROOT / "examples").glob("*/*_bundle"))
_SCHEDULE_BLOCKS = ("schedule", "trigger", "continuous")


def _documented_yaml():
    for relative_path in ("references/dab-schema-reference.md", "references/operator-mapping.md",
                          "references/conversion-examples.md", "references/schedule-trigger-mapping.md",
                          "references/dataproc-migration.md", "references/lakeflow-connect.md",
                          "examples/customer-orders/TECHNICAL_DEEP_DIVE.md"):
        for block in _FENCED_YAML.findall(_text(relative_path)):
            yield relative_path, block
    for bundle in _EXAMPLE_BUNDLES:
        for path in (bundle / "resources").glob("*.yml"):
            yield str(path.relative_to(ROOT)), path.read_text(encoding="utf-8")


def _blocks_with_pause_status(node):
    if isinstance(node, dict):
        if "pause_status" in node:
            yield node["pause_status"]
        for value in node.values():
            yield from _blocks_with_pause_status(value)
    elif isinstance(node, list):
        for value in node:
            yield from _blocks_with_pause_status(value)


def test_generated_schedules_and_triggers_start_paused():
    seen = 0
    for relative_path, block in _documented_yaml():
        try:
            parsed = yaml.safe_load(block)
        except yaml.YAMLError:
            continue
        for status in _blocks_with_pause_status(parsed):
            seen += 1
            assert status == "PAUSED", f"{relative_path}: generated jobs must start PAUSED, found {status}"
    assert seen, "no pause_status found in documented or example YAML"

    template = _text("assets/templates/job-resource.yml.tmpl")
    assert "pause_status: PAUSED" in template
    assert "UNPAUSED" not in template


def test_example_notes_carry_a_cutover_step():
    for bundle in _EXAMPLE_BUNDLES:
        notes = (bundle / "MIGRATION_NOTES.md").read_text(encoding="utf-8")
        assert "## Cutover" in notes, f"{bundle.relative_to(ROOT)} has no cutover step"


def _dag_start_date(tree: ast.AST) -> ast.expr | None:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", getattr(node.func, "attr", None)) in ("DAG", "dag"):
            for keyword in node.keywords:
                if keyword.arg == "start_date":
                    return keyword.value
    return None


def _start_date_is_aware(value: ast.expr | None) -> bool:
    if not isinstance(value, ast.Call):
        return False
    function = getattr(value.func, "attr", getattr(value.func, "id", ""))
    keywords = {keyword.arg for keyword in value.keywords}
    return (function == "datetime" and bool(keywords & {"tzinfo", "tz"})) or (
        isinstance(value.func, ast.Attribute) and getattr(value.func.value, "id", "") == "pendulum"
    )


def test_examples_disclose_an_assumed_timezone():
    for example in sorted((ROOT / "examples").iterdir()):
        bundles = list(example.glob("*_bundle"))
        dags = list((example / "airflow").glob("*.py"))
        if not bundles or not dags:
            continue
        jobs = [yaml.safe_load(path.read_text(encoding="utf-8")) for path in (bundles[0] / "resources").glob("*.yml")]
        scheduled = any("schedule" in job for doc in jobs for job in doc.get("resources", {}).get("jobs", {}).values())
        if not scheduled:
            continue
        start_date = _dag_start_date(ast.parse(dags[0].read_text(encoding="utf-8")))
        if _start_date_is_aware(start_date):
            continue
        notes = (bundles[0] / "MIGRATION_NOTES.md").read_text(encoding="utf-8")
        assert "default_timezone" in notes, f"{example.name}: schedule timezone is assumed but not disclosed"


def test_dbt_factory_table_routes_run_operation_outside_the_factories():
    operator_mapping = _text("references/operator-mapping.md")
    [row] = [line for line in operator_mapping.splitlines() if line.startswith("| `run-operation")]

    assert "not a manifest node" in row
    assert "not factory-eligible" in row


def test_documented_dbt_tasks_carry_no_host_references():
    for relative_path, block in _documented_yaml():
        try:
            parsed = yaml.safe_load(block)
        except yaml.YAMLError:
            continue
        for task in _tasks(parsed):
            dbt = task.get("dbt_task")
            if not dbt:
                continue
            assert not any("$" in command for command in dbt.get("commands", [])), (
                f"{relative_path}: {task['task_key']} keeps a host variable in a dbt command"
            )
            assert not str(dbt.get("project_directory", "")).startswith("/"), (
                f"{relative_path}: {task['task_key']} uses an absolute host project_directory"
            )


def test_workspace_host_is_never_interpolated():
    interpolated_host = re.compile(r"^\s*host:\s*\$\{", re.MULTILINE)
    paths = [ROOT / "SKILL.md", ROOT / "README.md"]
    paths += list((ROOT / "references").glob("*.md")) + list((ROOT / "assets" / "templates").glob("*.tmpl"))
    paths += list((ROOT / "examples").glob("*/*_bundle/databricks.yml"))

    for path in paths:
        assert not interpolated_host.search(path.read_text(encoding="utf-8")), (
            f"{path.relative_to(ROOT)} interpolates workspace.host, which the CLI rejects"
        )


def test_documented_timeouts_with_retries_also_retry_on_timeout():
    for relative_path, block in _documented_yaml():
        try:
            parsed = yaml.safe_load(block)
        except yaml.YAMLError:
            continue
        for task in _tasks(parsed):
            if task.get("timeout_seconds") and task.get("max_retries"):
                assert task.get("retry_on_timeout") is True, (
                    f"{relative_path}: {task['task_key']} retries but would not retry a timeout"
                )


def _mapping_rows(relative_path: str) -> dict[str, str]:
    rows = {}
    for line in _text(relative_path).splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if line.startswith("| `") and len(cells) >= 2:
            rows[cells[0]] = cells[1]
    return rows


def test_run_policy_settings_have_a_documented_mapping():
    rows = _mapping_rows("references/schedule-trigger-mapping.md")

    assert "max_concurrent_runs" in rows["`max_active_runs`"]
    assert "Job `tags`" in rows["`tags`"]
    assert "retry_on_timeout: true" in rows["`execution_timeout`"]
    assert "webhook_notifications.on_failure" in rows["`on_failure_callback`"]
    assert "Airflow 2" in rows["`catchup`"]
    for setting in ("`retry_exponential_backoff` / `max_retry_delay`",
                    "`pool` / `pool_slots` / `priority_weight` / `weight_rule`",
                    "`max_active_tasks` / `concurrency`"):
        assert "no " in rows[setting] and "equivalent" in rows[setting] or "no per-job" in rows[setting], setting

def test_run_now_example_preserves_explicit_job_parameters():
    section = _text("references/operator-mapping.md").split("### DatabricksRunNowOperator /", 1)[1].split("---", 1)[0]
    source = ast.parse(_FENCED_PYTHON.findall(section)[0])
    call = source.body[0].value
    arguments = {item.arg: ast.literal_eval(item.value) for item in call.keywords}
    task = yaml.safe_load(_FENCED_YAML.findall(section)[0])[0]
    assert task["task_key"] == arguments["task_id"]
    assert arguments["wait_for_termination"] is True
    assert task["run_job_task"]["job_id"] == arguments["job_id"]
    assert task["run_job_task"]["job_parameters"] == {
        key: value.replace("{{ params.", "{{job.parameters.").replace(" }}", "}}")
        for key, value in arguments["job_parameters"].items()
    }


def test_managed_airflow_handoff_covers_source_formats_and_recovery():
    guide = _text("references/schedule-trigger-mapping.md").split("### Managed Airflow checklist", 1)[1]
    for name in ("Amazon MWAA", "MWAA Serverless", "Cloud Composer", "Workflow Orchestration Manager",
                 "Fabric Apache Airflow jobs", "Astronomer Astro"):
        assert name in guide
    assert "workflow YAML" in guide
    assert "first unpublished batch" in guide
    assert "skipping later committed dates" in guide


def test_release_targets_have_stable_state_paths():
    paths = [ROOT / "assets/templates/databricks.yml.tmpl", *sorted((ROOT / "examples").glob("*/*_bundle/databricks.yml"))]
    for path in paths:
        bundle = yaml.safe_load(path.read_text())
        assert "default" not in bundle["variables"]["deployment_root"]
        assert "deployment_root" in bundle["targets"]["dev"]["variables"]
        assert bundle["targets"]["prod"]["workspace"]["root_path"] == (
            "${var.deployment_root}/${bundle.name}/${bundle.target}"
        )


def test_batch_examples_explicitly_queue_on_demand_and_scheduled_jobs():
    paths = [ROOT / "assets/templates/job-resource.yml.tmpl", *sorted((ROOT / "examples").glob("*/*_bundle/resources/*.yml"))]
    for path in paths:
        jobs = yaml.safe_load(path.read_text())["resources"].get("jobs", {})
        for name, job in jobs.items():
            assert job.get("queue") == {"enabled": True}, (path, name)
