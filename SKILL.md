---
name: airflow-to-dabs
description: Converts Apache Airflow DAG files into Databricks Declarative Automation Bundles projects, formerly called Databricks Asset Bundles and commonly abbreviated DABs. Use when migrating Airflow DAGs to Databricks Lakeflow Jobs, converting Airflow or Dataproc operators to bundle task types, converting dbt-on-Airflow workloads (astronomer-cosmos DbtDag/DbtTaskGroup, dbt operators) to per-model Lakeflow jobs, or generating databricks.yml and job resource YAML from Airflow Python files. Triggers on mentions of Airflow migration, Dataproc migration, DAG conversion, Airflow to Databricks, Airflow to Lakeflow, cosmos or dbt DAG migration, Asset Bundles, Declarative Automation Bundles, or DABs generation from Airflow.
---

# Airflow to Databricks Declarative Automation Bundles Converter

Convert Apache Airflow DAG files into complete Databricks Declarative Automation Bundles projects (formerly Databricks Asset Bundles; DABs), producing `databricks.yml`, `resources/*.yml` job definitions, and extracted `src/` source files ready for `databricks bundle deploy`.

## Capabilities

- Parse Airflow DAG files to extract tasks, dependencies, operators, schedules, and parameters
- Map 40+ Airflow operator types (including all Databricks provider operators) to their DABs task type equivalents using a tiered mapping system
- Convert Airflow cron expressions and presets to Quartz cron format
- Convert Airflow sensors (S3, HDFS, file, table, external task) to DABs triggers (file_arrival, table_update)
- Extract inline Python callables, SQL strings, and bash commands into standalone source files
- Convert Airflow Jinja template variables to DABs dynamic value references
- Map `default_args` (retries, timeouts, email notifications), including shared defaults imported from another module and edited in the DAG file, to DABs job/task settings
- **dbt factory mode (default for dbt workloads)**: convert dbt workloads — including astronomer-cosmos `DbtDag`/`DbtTaskGroup` — into a separate Lakeflow job with one task per dbt model/seed/snapshot/test, generated at deploy time from the dbt manifest via PyDABs and `databricks-dbt-factory`; single `dbt_task` remains as a fallback
- Generate `MIGRATION_NOTES.md` documenting conversion decisions and manual action items
- Handle TaskGroups, SubDAGs, branching operators, Airflow dynamic task mapping, and XCom patterns
- **Hadoop/HDFS migration**: detect `spark-submit` in BashOperator/SSHOperator, clean up YARN Spark configs, map HDFS paths, convert HiveQL to Spark SQL, handle SqoopOperator alternatives
- **Dataproc migration**: recognize both `Dataproc*` names and `ManagedSpark*` aliases, route job and batch payloads to native Lakeflow task types, absorb Dataproc cluster lifecycle into Jobs compute, and fail closed for non-Spark engines
- Bulk conversion guidance for DAGs with hundreds of Spark tasks

## Workflow

### Phase 1: Parse the Airflow DAG

For a managed source, read the managed Airflow checklist in `references/schedule-trigger-mapping.md`. Compare in-scope deployed DAG IDs with the export, check import errors and identify every scheduler or external caller. Stop short of claiming coverage when the export is incomplete. Record the platform, deployed revision, dependency versions, connection IDs and remaining actions in `MIGRATION_NOTES.md`. Never collect secret values. <!-- contract: managed-airflow-handoff -->

Read the provided Airflow DAG file(s) and extract the following structure:

1. **DAG metadata**: `dag_id`, `schedule_interval`/`schedule`, `default_args`, `catchup`, `tags`, `params`, `dagrun_timeout`, `sla_miss_callback`, `max_consecutive_failed_dag_runs`
   - Resolve each value through module-level names, not only literals in the `DAG(...)` call. A `dag_id` built from `os.path.basename(__file__)` is the DAG file's stem.
   - **Shared `default_args`**: when `default_args` is imported or built elsewhere, follow the import to its source and apply every module-level edit in file order (`default_args['retries'] = 3`, `.update(...)`, `{**base, ...}`) before mapping. When the source module is not among the provided files, ask for it. Without it, map only the keys the DAG file sets and list every unresolved key that changes behavior (`retries`, `retry_delay`, `start_date` and its timezone, `email*`, `execution_timeout`, `on_failure_callback`, `depends_on_past`, `owner`) in `MIGRATION_NOTES.md` as a required action. Never treat an unreadable `default_args` as empty.
   - **Run and task policy**: also capture `max_active_runs`, `max_active_tasks`/`concurrency`, `pool`/`pool_slots`/`priority_weight`, `retry_exponential_backoff`/`max_retry_delay`, and every callback (`on_failure_callback`, `on_success_callback`, `on_retry_callback`, `on_execute_callback`, `on_skipped_callback`) at DAG, task, and `default_args` level. Callbacks usually live in shared defaults; read the callback's source to learn what it does.
2. **Task inventory**: For each task, capture:
   - `task_id` and operator class (e.g., `PythonOperator`, `BashOperator`)
   - Operator-specific parameters (`python_callable`, `bash_command`, `sql`, `application`, `json`, etc.)
   - `op_kwargs`, `op_args`, `params`, `templates_dict`
   - **Airflow version signals**: recognize both Airflow 2 imports (`airflow.operators.*`, `airflow.sensors.*`) and **Airflow 3** imports (`airflow.sdk.*`, `airflow.providers.standard.{operators,sensors}.*`). The operator mappings are the same; only the import path differs. A task whose import path is unrecognized must be surfaced, never dropped. `schedule_interval`, `airflow.operators.*`, `airflow.sensors.*`, `days_ago`, and `SubDagOperator` were removed in Airflow 3, so any of them marks the DAG as Airflow 2; when nothing decides the version, ask, because version-dependent defaults (`catchup`, the meaning of `logical_date`) follow from it. See `references/airflow3-migration.md`.
3. **Dependency graph**: Extract `>>` / `<<` chains, `set_upstream`/`set_downstream` calls, **and TaskFlow call wiring** (`b(a())` / passing one `@task`'s return into another implies `depends_on`; `.override(task_id=...)` sets the task key). Merge classic and TaskFlow edges into one graph.
4. **Sensors**: Identify sensor tasks and their trigger conditions (S3 path, table name, external DAG, time). Capture whether the sensor returns data consumed downstream and the exact predicate/listing contract, including prefix recursion, pagination, glob/suffix filters, sorting, and timeout/soft-fail behavior.
5. **TaskGroups / SubDAGs**: Identify grouped tasks and their internal structure, including **mapped task groups** (`@task_group.expand()` / `TaskGroup.partial().expand()`)
6. **Flags**: Note any custom operators (subclasses of BaseOperator), XCom usage (`xcom_push`/`xcom_pull`), Airflow Variables, Airflow Connections, dynamic task mapping (`.expand()`/`.expand_kwargs()`), **deferrable operators/sensors** (any Airflow version, 2.2+ — `deferrable=True`/`*DeferrableOperator`/`mode="reschedule"`; ignore the deferrability and map the underlying operation; a sensor converting to a job trigger generates no polling, a retained sensor keeps its poke_interval — see the deferrable note in `references/operator-mapping.md`), and custom timetable/dataset schedules. **Airflow 3-specific:** `Asset` scheduling (`schedule=[Asset(...)]`, boolean asset expressions, `AssetOrTimeSchedule`, and the Airflow 2.4–2.10 `DatasetOrTimeSchedule`), native async `@task` (3.2.0 `async def`; rewrite hooks to native async clients), and resumable external jobs (`ResumableJobMixin`, 3.3.0; preserve reattachment or flag) — see `references/airflow3-migration.md`.
7. **dbt workloads**: Detect and flag dbt usage — these are subject to the dbt conversion decision point in Phase 2:
   - cosmos imports: `from cosmos import DbtDag, DbtTaskGroup, ProjectConfig, ProfileConfig, RenderConfig, ExecutionConfig`, `cosmos.profiles.*` mappings, `cosmos.operators.*`
   - dbt CLI operator families: `airflow_dbt.operators.dbt_operator` and `airflow_dbt_python.operators.dbt` (`DbtRunOperator`, `DbtTestOperator`, `DbtSeedOperator`, `DbtSnapshotOperator`, `DbtDepsOperator`, `DbtBuildOperator`)
   - dbt Cloud provider: `airflow.providers.dbt.cloud.operators.dbt.DbtCloudRunJobOperator`, `DbtCloudJobRunSensor`
   - `BashOperator`/`SSHOperator` commands whose command word is dbt: a bare `dbt`, a path ending in `/dbt`, or a variable reference such as `$DBT_PATH`/`${DBT_BIN}` followed by a dbt subcommand (`deps`, `seed`, `snapshot`, `run`, `test`, `build`, `run-operation`, `source freshness`, `compile`, `docs`). Split the command on `&&`, `;`, `|` and newlines and check the command word of each segment, so `cd proj && $DBT_PATH run` and wrapper scripts that end in a dbt call are detected. Resolve commands assigned to module-level variables first.
   - For Cosmos, inspect `RenderConfig` including `select`, `exclude`, named selectors and `test_behavior`. Compare the rendered task graph with the matching target's `dbt ls` results, including indirect tests. A full manifest alone cannot prove which models run. Verify the downstream model waits for all required staging tests in both bundled and unbundled modes.
   - Capture: `project_dir`/`dbt_project_path` (for shell dbt: `--project-dir`, else the operator's `cwd`, else a preceding `cd`), `profiles_dir`/profile mapping, `target`, `select`/`exclude`/`models`, `vars`, `full_refresh`, and whether the dbt project source or a `manifest.json` is available to the conversion
   - Summary-table convention: a cosmos `DbtDag`/`DbtTaskGroup` appears as one row with DABs Task Type `dbt factory job (or dbt_task)`, Tier 2, note "decision point -- see Phase 2". dbt CLI operator and shell dbt tasks keep their own rows (Tier 1) with the same DABs Task Type and note; multiple dbt tasks over the same project (e.g. seed >> run >> test) collapse into a single factory job in Phase 3
8. **Parse-time DAG generation**: A DAG file may build DAGs or tasks in code: a loop or comprehension over a list or config, a factory function (`create_dag(...)`) whose result is assigned through `globals()[dag_id]`, or a config-driven generator (the `dag-factory` library, `gusty`, YAML/JSON specs read at parse time). Expand the generator statically from the provided config and convert every DAG or task it produces, one job per generated DAG. When the inputs come from somewhere the conversion cannot read (`Variable.get`, a database query, an API call, a file outside the provided files), ask for the resolved values; never convert one instance as if it were the whole set. When the generated DAGs differ only in parameters, offer one job resource per DAG generated from a shared template (a PyDABs `load_resources` loop) and record the choice in `MIGRATION_NOTES.md`.
9. **Imported code**: Resolve every name the DAG imports from its own codebase (custom operators, `python_callable` targets, SQL or command constants, shared defaults, helper classes) against the provided files and read the source. A custom operator's real contract is its `execute()`: record the connection IDs, target tables, write mode, and columns it hardcodes, even when they differ from its constructor arguments. When an imported module is not among the provided files, ask for it; without it, mark the task manual review and name the missing module in `MIGRATION_NOTES.md` and in the summary row.
   - A templated field whose value ends in one of the operator's `template_ext` extensions (`sql="queries/load.sql"`, `bash_command="scripts/run.sh"`) names a file, resolved against the DAG folder and the DAG's `template_searchpath`. Read the file and apply the Jinja conversion rules to its contents.
   - **Shared framework code**: modules imported by many DAGs (shared defaults, custom operators, callbacks, helpers) are ported once. In a multi-DAG conversion, place each in one shared package (`src/<package>/`, or a wheel when several bundles use it) and import it from every job; convert a custom operator once and apply the same mapping to every task that uses it.
   - **Worker runtime dependencies**: collect the third-party packages the ported code imports (for example `pandas`, `snowflake-connector-python`, `sqlalchemy`) and declare them in the task's serverless environment `dependencies` or a notebook `%pip install`, pinned when the source pins them. Airflow and provider packages are replaced, not installed. A shell command that calls a tool not on the Databricks runtime (`sqlcmd`, `bcp`, `psql`, `aws`, `gcloud`, `az`, vendor CLIs) needs a replacement (a Python client, the Databricks SDK, a JDBC read) or a flag.
10. **Host environment references**: Record every value that depends on the Airflow machine: `os.getenv`/`os.environ` reads at DAG-parse time, `$VAR`/`${VAR}` references in shell commands, operator `env`/`append_env`, `cwd`, and absolute host paths (`/home/...`, `/opt/...`, `/usr/local/airflow/...`). Map each one to a bundle variable (per-target values belong in `targets.<name>.variables`), a job parameter, a secret, or a bundle-relative path, and drop it only when Databricks supplies the equivalent (a dbt binary path under `dbt_task`). Never leave an unresolved reference in a generated command, where it expands to an empty string. An environment switch (`ENV = os.getenv("CLOUD_ENVIRONMENT", "sandbox")`, `if ENV == "prod":`, a dict keyed by environment) maps to bundle targets: per-environment values become target variables, and a branch that changes the task graph becomes a per-target resource override or a flag. List each mapping or required action in `MIGRATION_NOTES.md`.
11. **Dataproc workloads**: Detect imports from `airflow.providers.google.cloud.operators.dataproc` and `airflow.providers.google.cloud.operators.managed_spark`, plus `DataprocJobSensor` and `DataprocBatchSensor`. Capture the complete `job`, `batch`, `cluster_config`, `virtual_cluster_config`, workflow-template body/parameters, asynchronous/deferrable settings, GCS artifacts, Spark properties, files/archives/JARs, labels, service account, and whether returned job/batch/cluster values are consumed. Determine the nested one-of payload (`pyspark_job`, `spark_job`, `spark_sql_job`, `spark_r_job`, `pyspark_batch`, `pyspark_notebook_batch`, `spark_batch`, `spark_sql_batch`, or `spark_r_batch`) before choosing a Databricks task type. Read `references/dataproc-migration.md`.

Present a summary table to the user before proceeding:

```
| Task ID           | Operator                | DABs Task Type      | Tier | Notes              |
|-------------------|-------------------------|---------------------|------|--------------------|
| extract_data      | PythonOperator          | notebook_task       | 1    |                    |
| check_env         | BranchPythonOperator    | condition_task      | 2    | Simple equality    |
| wait_for_file     | S3KeySensor             | trigger.file_arrival| 3    | Review scope|
| custom_step       | MyCustomOperator        | notebook_task       | 4    | MANUAL REVIEW      |
```

### Phase 2: Map Operators to DABs Task Types

Read `references/operator-mapping.md` in this skill's directory for the authoritative mapping table.

**Source-aware classification (before the Tier tables).** Operator class alone does not fix the mapping — the connection does. Resolve `operator → connection type → operation intent → data direction → destination contract → strategy` first: a Databricks SQL connection → `sql_task`; a remote federatable DB with a read-only SELECT → Lakehouse Federation over a foreign catalog; remote DML/DDL → connector notebook or migrate the target; recurring source→Delta ingestion from an eligible source → **Lakeflow Connect** (`references/lakeflow-connect.md`); files in cloud storage → Auto Loader; unsupported source → notebook/SDK + flag. **Connection resolution is fail-closed**: route automatically only from operator/provider certainty, the actual sanitized `conn_type`, or an explicit user mapping — a `conn_id` name/host is a hint only, and unresolved connections are manual review. Hints (the `conn_id` name, a host string, the query's SQL dialect) set the proposed answer in the question to the user and the generated code may assume it, but the task stays manual review until the connection type is confirmed. Never inline credentials. **Never emit a guessed executable default** for an unresolved catalog, schema, table, path, connection, job, warehouse, or other identifier; use a required bundle variable with no default or a deliberately invalid `<REQUIRED_...>` placeholder and add a required action to `MIGRATION_NOTES.md`. (Athena/Trino/Presto are NOT federatable.)

**Target platform migration.** When a DAG reads from or writes to an external warehouse (Snowflake, Redshift, BigQuery, Synapse, Teradata, an on-premises SQL warehouse), ask once per warehouse: "Is <warehouse> also migrating to Databricks?" Evidence in the provided files sets the proposed answer (dbt models or SQL already converted to Databricks SQL suggest yes for the data they cover); still ask to confirm, and generate for the proposed answer while recording it as an assumption.
   - **Migrating**: writes into that warehouse become writes to Unity Catalog tables, using a required mapping from its `database.schema` to `catalog.schema` (bundle variables, no guessed default); reads from it become reads of the migrated tables; its Airflow connection is dropped. An operator that moved data from a source system into the warehouse (`SqlToSnowflakeOperator`, `S3ToRedshiftOperator`, `GCSToBigQueryOperator`) is re-routed by source-aware classification with the UC table as its destination.
   - **Staying**: keep it remote per the source-aware rules (federation for reads, connector notebook for writes).
   - **Unknown**: mark the affected tasks manual review. Never keep writing to the old warehouse by default, and never silently redirect writes to UC.
   - SQL that runs on a remote engine keeps its dialect: a connector or JDBC read sends the query unchanged (`spark.read.format("jdbc").option("query", ...)`, or the source's own client). Rewrite it to Databricks SQL only when the query itself moves to Databricks; record dialect-specific behavior that changes (for example `GETDATE()` is the source server's local time).

**Snowflake & SQL checks.** Snowflake has no managed connector — route by intent: read-only SQL → federation over a Snowflake foreign catalog; recurring Snowflake→Delta → query-based Lakeflow Connect via foreign catalog; DML/DDL → connector notebook or rewrite. `SnowflakeOperator`/`S3ToSnowflakeOperator` are removed (use `SQLExecuteQueryOperator`/`CopyFromExternalStageToSnowflakeOperator`); recognize both `@task.snowpark` and `snowpark_task`. SQL data-quality **check** operators (`SQLColumnCheck`/`SQLTableCheck`/`SQLValueCheck`/`SQLThresholdCheck`/`SQLIntervalCheck`, `Snowflake*Check`) → a `sql_task` using `assert_true()`; preserve tolerance/interval/partition/null/dynamic-threshold semantics or flag. `@task.sql` is NOT a check — it's generic `SQLExecuteQueryOperator`; route by connection + SQL intent, `assert_true()` only if it's actually an assertion. See `references/operator-mapping.md`.

For each task in the inventory:

1. **Tier 1 (direct)**: Apply the 1:1 mapping. Copy field values to DABs YAML fields per the reference.
2. **Tier 2 (semantic)**: Reason about the operator's intent.
   - `DatabricksRunNowOperator`: distinguish keeping Airflow as the caller from replacing it with a Run Job task. Preserve explicit named `job_parameters`, verify the target workspace and job ID, and review implicit DAG parameter forwarding, positional arguments, asynchronous submission and retry identity before migration. See `references/operator-mapping.md`. <!-- contract: run-now-parameters -->
   - `BranchPythonOperator`: If the branching logic is a simple comparison, use `condition_task`. Keep a separate terminal task on each arm when both paths must rejoin. An outcome dependency on the join itself can restrict it to one branch. If complex, use a two-step pattern (notebook + condition).
   - `BranchDateTimeOperator` / `BranchDayOfWeekOperator`: use an evaluator `notebook_task` plus `condition_task`; preserve logical-date versus wall-clock choice, DAG timezone, inclusive/overnight range semantics, branch lists, and Airflow skip-propagation caveats per `references/operator-mapping.md`.
   - `DummyOperator`/`EmptyOperator`: Keep an explicit branch terminal when a join depends on its success or exclusion. Otherwise remove from the task list and rewire `depends_on` so downstream tasks point to the dummy's upstream tasks.
   - `SubDagOperator`/`TaskGroup`: Flatten into the parent job with prefixed task keys, or extract to a separate job via `run_job_task`. (`SubDagOperator` is removed in Airflow 3.)
   - **Dynamic task mapping** (`.expand()`/`.expand_kwargs()`): map to `for_each_task` with `{{input}}` in the nested task; `.partial()` kwargs become constant `base_parameters`. Only when the collection is a literal or an upstream task-value/job-param ref (choose the transport by size — literal ≤5,000 chars, task value ≤48 KiB, job param ≤10,000 chars, all JSON). Flag multi-arg Cartesian products, chained/reduced mapping, and non-deterministic collections. See the Dynamic-task-mapping support matrix in `references/operator-mapping.md`.
   - **Mapped task group** (`@task_group.expand()`): map to `for_each_task` → `run_job_task` → a **child job** holding the group's subgraph (a `for_each_task` nests one task, not a subgraph). Set the parent `concurrency`, raise the child job's `max_concurrent_runs`, and set `queue: {enabled: true}` on the child; keep total Run Job nesting ≤ 3. Per-iteration outputs can't be consumed downstream. See the Mapped-task-group section in `references/operator-mapping.md`.
   - **Dataproc / Managed Spark operators**: route by the nested job or batch payload, never by the operator class alone. PySpark script → `spark_python_task`; PySpark notebook batch → `notebook_task`; JVM Spark → `spark_jar_task`; compatible Spark SQL → `sql_task`; SparkR → R `notebook_task` on classic compute. Never emit the deprecated `spark_submit_task`. Collapse create/start/stop/delete cluster tasks into Jobs compute only when their IDs/outputs are not consumed outside the migrated workload; flatten workflow templates into the Lakeflow task graph; pair asynchronous submissions with their Dataproc sensor before collapsing them. Hadoop MapReduce, Pig, Flink, Presto/Trino, unresolved template bodies, unsupported auxiliary artifacts, or retained external Dataproc control-plane behavior require the explicit fallbacks in `references/dataproc-migration.md`.
   - **Cloud & messaging operator families** (AWS Athena/EMR/Glue/Lambda/Redshift/SageMaker/SQS/SNS; GCP BigQuery/Dataflow/PubSub; Azure ADF/Synapse; HTTP/SFTP/Kafka/Trino/etc.): no 1:1 task — route by intent per the classification step. Remote query → federation (federatable sources only; Athena/Trino/Presto are not); recurring source→Delta → Lakeflow Connect; remote compute → migrate to notebook/SQL/pipeline; retained remote orchestration → SDK notebook; Kafka→Delta → managed Kafka connector or Structured Streaming; messaging side-effects → SDK notebook. State exact import paths only if verified. See the Cloud & messaging section in `references/operator-mapping.md`.
3. **Tier 3 (sensors)**: Keep scheduled and mid-DAG waits as tasks. Consider a job trigger only for a root gate that covers the entire graph and has no consumed output. Confirm that an event may replace waiting for existing data, including any change to timeout, polling, skip policy and replay. Read `references/schedule-trigger-mapping.md` in this skill's directory.
   - For an approved file-event redesign use `trigger.file_arrival`; set `queue.enabled: true`, keep trigger and ingestion discovery recursive over the same root, preserve the original filter, and document the initial run needed for files that predate trigger creation
   - When one landing path spans several business dates, identify the source partition key and timezone. Keep ingestion time separate. Read the requested partition across ingestion runs and scope the target write to the same partition. For Delta partition rebuilds, prefer an atomic selective overwrite and specify the empty-input policy. Verify a late file and a repeated backfill leave neighboring dates unchanged. Record how affected dates are selected for replay in `MIGRATION_NOTES.md`.
   - Retain SQL predicates, connection mapping and failure semantics. Use `trigger.table_update` only when any update suffices. A SQL trigger condition evaluates once per trigger event.
   - For external task sensors, correlate the upstream logical run and task state. Pass the business date through a parent job and verify a matching close record when that is the agreed contract. Job completion alone cannot do this.
   - **Retained sensors that return file collections** stay in the task graph and must preserve the source listing semantics exactly. For a recursive source-prefix listing, copy the `list_files_recursive()` pattern from `references/operator-mapping.md` into the generated notebook and call it on every polling attempt before applying the original filters. Never replace recursive discovery with a single shallow `dbutils.fs.ls(root)` call.
   - `BashSensor` / `PythonSensor`: convert to a supported job trigger only when the complete root predicate is provably equivalent and its output is unused; otherwise retain a polling notebook with timeout, return-value, and side-effect semantics documented. A retained sensor keeps its `poke_interval` at every `mode`/`deferrable` setting. `soft_fail=True` always requires a `condition_task` on `sensor_satisfied` gating the downstream subgraph, because Airflow's skip propagates under the default `all_success` trigger rule.
   - Remove only sensors that become job-level triggers; retained polling/output sensors remain as tasks in the original graph.
4. **Tier 4 (unsupported)**: Flag for manual review. Suggest `notebook_task` as fallback. Add entry to `MIGRATION_NOTES.md`. A custom operator whose source was read and whose behavior was ported takes the tier of what it became (a ported query-and-append notebook is Tier 2); it is manual review only while something it depends on is unresolved.

**dbt decision point**: For any dbt workload flagged in Phase 1, **default to dbt factory mode** — read the dbt conversion decision point in `references/operator-mapping.md` (Tier 1 dbt CLI operators section) for the full rules and the cosmos section in Tier 2 for the generated artifacts. Key rules:
   - Enable only the factories matching the union of detected dbt commands (`run`->model, `seed`->seed, `snapshot`->snapshot, `test`->test, `build`->all); `deps`/`docs`-only workloads are not factory-eligible.
   - `run-operation` invokes a macro, which is not a manifest node, so no factory can express it. A workload whose `run-operation` calls are interleaved with node commands, or ordered relative to specific nodes, is not factory-eligible: use `dbt_task` (see the fallback below). Run-operations that only precede or only follow the whole node workload may run as `dbt_task`s before or after the factory `run_job_task` hop.
   - **Fallback `dbt_task` mapping**: one `dbt_task` per Airflow dbt task, keeping each task's commands in order and its `--select`/`--exclude` verbatim, so the retry boundaries match. Collapsing a chain into one `dbt_task` with an ordered `commands` list is a collapsed retry envelope; record it. `project_directory` comes from the captured project dir, copied into the bundle; the dbt binary path and host `cwd` are dropped. When the dbt project itself is not provided, ask for it; until then `project_directory` is a required bundle variable and `MIGRATION_NOTES.md` lists the missing project as a blocker. The `dbt_task` environment pins `dbt-databricks` and `dbt-core` by the same rule as factory mode's `pyproject.toml`: the exact pins go in the job `environments` entry's `dependencies`, resolved with `uv` in a scratch project; when the dbt project is missing, use the tested default pair and list the pins as a check once the project arrives. Include `dbt deps` when the project declares packages, or when that is unknown because the project is missing.
   - Multiple dbt operator tasks over the same project (e.g. seed >> run >> test) collapse into ONE factory job with ONE `run_job_task` hop.
   - **Task-count check (1,000-task per-job limit):** after `make manifest`, run `make task-count` to compare the unbundled vs bundled task counts. If the unbundled count exceeds the warn threshold (900), warn the user and offer to set `BUNDLE_TESTS = True` in the glue — this collapses each resource's single-model tests into one `<resource>_test` task, the biggest available reduction, at the cost of coarser retry granularity (a model's tests rerun together, not per individual test). Keep `BUNDLE_TESTS = False` (per-test observability) when the count is within budget. If even the bundled count exceeds 1,000, do NOT auto-fall-back: record the options in MIGRATION_NOTES (split the project by dbt tag into multiple factory jobs, await a dbt-factory sub-job-splitting API, or a user-chosen single `dbt_task`). The glue also fails closed at deploy time above 1,000 tasks.
   - Fall back to a single `dbt_task` on a disqualifier: dbt project **source** unavailable (a manifest alone is not enough — runtime needs the project files; source without a manifest is fine), unconfirmed selector subsetting, unresolved `full_refresh=True` (never applied automatically), graph-changing or conflicting per-operator vars (static vars live in one committed `dbt_vars.json`, read by `make manifest` at parse time and by the runner at run time), more than one dbt project in the bundle, or explicit user opt-out.
   - **dbt Cloud (`DbtCloudRunJobOperator`) never falls back to `dbt_task`** (dbt_task runs dbt Core and cannot trigger a dbt Cloud job) — route to Tier 4.
   - Surface the choice and its toolchain implications (PyDABs `python:` block, `pyproject.toml` + `.venv`, `Makefile`, `uv`) in the Phase 1 summary so the user can override before Phase 3.

**Compute decision point**: Run tasks on serverless jobs compute by default.
   - A task needs classic compute when its workload requires it: R, Spark properties outside the serverless allowlist, init scripts, GPUs, a custom container, or a cluster the source DAG configures (for example `DatabricksSubmitRunOperator` `new_cluster` or `DatabricksWorkflowTaskGroup` `job_clusters`).
   - Otherwise ask once in the Phase 2 summary: "Does the target workspace have serverless jobs compute? (default: yes)". When the user doesn't know, use serverless and record the assumption.
   - Serverless tasks omit `job_cluster_key`, `new_cluster`, and `existing_cluster_id`. Python script (`spark_python_task`), Python wheel, and dbt tasks also need an `environment_key` that references an entry in the job's `environments`.
   - Classic tasks use a job cluster built from `${var.spark_version}` and `${var.node_type_id}`, both declared as required bundle variables with no default. Preserve a runtime or node type only when the source DAG specifies it; never copy or guess one from a template, example, or another cloud.

For schedule conversion, read `references/schedule-trigger-mapping.md` in this skill's directory:
- Convert Airflow 5-field cron to 6-field Quartz cron (prepend `0` for seconds, adjust day-of-week numbering, and normalize Sunday `0/7 -> 1`)
- Convert Airflow presets (`@daily`, `@hourly`, etc.) to Quartz equivalents
- Extract the timezone from the `start_date` in the DAG or its resolved `default_args`. A naive `start_date` uses the deployment's `[core] default_timezone` from `airflow.cfg` (`utc` unless changed), which the DAG file cannot show. When the timezone is not visible (a naive or missing `start_date`), ask for the deployment's `default_timezone`; if it stays unknown, emit `UTC` and record the assumption in `MIGRATION_NOTES.md` as a required check.
- Set `queue.enabled: true` on batch jobs, including on-demand children. Check the deployed concurrency limits against overlapping parent runs. For every writer, identify the business key, isolate run-scoped staging, and verify a retry after a committed write. Document the replay and conflicting-delivery policy in `MIGRATION_NOTES.md`. See the publication checklist in `references/schedule-trigger-mapping.md`. <!-- contract: publication-replay -->
- Emit every `schedule`, `trigger`, and `continuous` block with `pause_status: PAUSED`. The source DAG is still live during the migration, so an unpaused job runs alongside it and duplicates its writes. Document the handoff and rollback procedure in `MIGRATION_NOTES.md`. Keep the original DAG available until rollback has been tested.
- Convert `@continuous` to job-level `continuous` mode
- For dataset/timetable schedules, map to `trigger.table_update` when deterministic, otherwise flag in `MIGRATION_NOTES.md`
- For Airflow `Asset`/`Dataset` scheduling (`schedule=[Asset(...)]`, boolean asset expressions, `AssetOrTimeSchedule`, and the Airflow 2.4–2.10 `DatasetOrTimeSchedule`), follow the Asset→UC-table resolution rule and boolean/time semantics in `references/schedule-trigger-mapping.md` — map asset-only schedules to `trigger.table_update` only when the asset resolves to a UC table; for a mixed time+asset schedule, emit a manual job with neither arm until the user chooses time, asset, or split jobs
- Map each task's `trigger_rule` to `run_if` per the table in `references/schedule-trigger-mapping.md`. Five rules map exactly; `none_failed*` are **approximations** (map `none_failed_min_one_success` → `NONE_FAILED`, never `AT_LEAST_ONE_SUCCESS`, and test both outcomes, a failure and all branches excluded. A join with every input excluded is itself excluded); `always`/`dummy`/`none_skipped`/`all_skipped`/`one_done` and setup/teardown rules have no faithful mapping → `condition_task` or flag. **Never default an unrecognized `trigger_rule` to `ALL_SUCCESS`** — that is indistinguishable from a correct mapping and hides the loss
- Map run and task policy per the tables in `references/schedule-trigger-mapping.md`: `max_active_runs` → `max_concurrent_runs` (Airflow's default is `[core] max_active_runs_per_dag`, 16; Databricks defaults to 1, so record the change when the DAG relied on overlapping runs); DAG `tags` → job `tags` entries; notification callbacks → `email_notifications`/`webhook_notifications` with notification destination IDs as required variables, and callbacks with other side effects → a task with the matching `run_if` or a flag; `execution_timeout` with retries → `timeout_seconds` plus `retry_on_timeout: true`, because Airflow retries a timed-out task and Databricks does not by default. `max_active_tasks`, pools, `priority_weight`, `on_retry_callback`, and `retry_exponential_backoff` have no Jobs equivalent; flag each one that limits load on an external system or changes retry timing. Never drop a callback silently.
- Map a static positive `dagrun_timeout` to Job `timeout_seconds`. Treat explicit disabled policy (`depends_on_past=False`, email flags `False`, `sla_miss_callback=None`, `max_consecutive_failed_dag_runs=0`, empty `env`) as no-ops. Flag active cross-run dependencies, retry email, arbitrary SLA callbacks, automatic pause after repeated failures, dynamic timeouts, and non-empty task environments; do not substitute concurrency controls for prior-run or failure-history semantics.

### Phase 3: Generate the DABs Project

Produce the following output files. When the user names an output directory, it is the bundle root. Read `references/dab-schema-reference.md` in this skill's directory for the complete YAML schema. Use `assets/templates/databricks.yml.tmpl` and `assets/templates/job-resource.yml.tmpl` as starting skeletons.

#### Output Modes

**Multi-DAG (default):** When converting multiple DAGs, produce a **single bundle** with one `databricks.yml` and a separate job resource file per DAG under `resources/`. This is the default because it enables cross-job references via `${resources.jobs.<name>.id}` and allows a single `databricks bundle deploy`.

**Single-DAG:** When converting one DAG, produce a standalone bundle directory.

**Split bundles (opt-in):** If the user explicitly requests separate bundles per DAG (e.g., "create a separate bundle for each DAG"), produce one bundle directory per DAG. Cross-DAG `TriggerDagRunOperator` references will require hardcoded job IDs and a note in MIGRATION_NOTES.md.

**dbt factory mode (default for dbt workloads):** Orthogonal to the modes above. For each dbt-bearing DAG (per the Phase 2 decision point), generate a second, Python-defined job — one task per dbt model/seed/snapshot/test, built at deploy time from the dbt manifest — and place a `run_job_task` in the DAG's YAML job where the dbt workload sat (upstream tasks → `run_job_task` → downstream tasks). See the factory-mode structure below and the artifact table in `references/operator-mapping.md` (Tier 2 cosmos section).

#### Multi-DAG Output Structure (default)

```
<bundle-name>/
  databricks.yml                    # Single bundle config with shared variables and targets
  resources/
    <dag_id_1>_job.yml              # One job resource per DAG
    <dag_id_2>_job.yml
    <dag_id_3>_job.yml
  src/
    <dag_id_1>/                     # Source files namespaced per DAG
      <task_id>.py
      <task_id>.sql
    <dag_id_2>/
      <task_id>.py
    <dag_id_3>/
      <task_id>.py
  MIGRATION_NOTES.md                # Consolidated migration notes for all DAGs
```

#### Single-DAG Output Structure

```
<dag_id>-bundle/
  databricks.yml
  resources/
    <dag_id>_job.yml
  src/
    <task_id>.py
    <task_id>.sql
  MIGRATION_NOTES.md
```

#### Factory-Mode Additions (per dbt-bearing DAG)

```
<bundle>/
  databricks.yml                  # + python: block and sync.include (additions template)
  pyproject.toml                  # pins databricks-bundles, databricks-dbt-factory; exact dbt-databricks + dbt-core
  Makefile                        # setup / manifest / validate / deploy
  resources/
    __init__.py                   # empty package marker
    <dag_id>_job.yml              # YAML job with run_job_task hop
    <dag_module>_dbt_job.py       # PyDABs hook (one per dbt-bearing DAG; dag_id sanitized to identifier)
  dbt_profiles/
    profiles.yml
  dbt_project.yml  models/  seeds/  ...   # the dbt project, colocated at bundle root
  target/dev/manifest.json        # per-target; git-ignored, produced by `make manifest TARGET=dev`
  dbt_vars.json                   # committed static vars ({} when none)
  dbt_serverless_env.yaml         # written at validate/deploy time by the hook
  src/
    run_dbt_command.py            # runner notebook (owned; from dbt-run-command.py.tmpl)
```

**File generation rules:**

1. **`databricks.yml`**: For multi-DAG, derive `bundle.name` from a user-provided name or the parent directory name. For single-DAG, derive from `dag_id` (kebab-case). Declare `spark_version` and `node_type_id` only when a task runs on classic compute, and `warehouse_id` only when the bundle has a `sql_task` or a warehouse-backed `dbt_task`; declare each with no default so `databricks bundle validate` reports the value the user must supply. Define `dev` and `prod` targets. Set a stable `workspace.root_path` for production. Use the template’s required `deployment_root` variable, scoped to the release identity, and provide the development value only on `dev`. Confirm the existing state path before changing any deployed bundle to avoid creating duplicate jobs. `workspace.host` takes a literal URL placeholder (`<DEV_WORKSPACE_URL>`) or is omitted; the CLI does not interpolate variables in authentication fields. Use `include: - resources/*.yml` to pull in all job definitions. In factory mode, merge in `assets/templates/dbt-factory-databricks-additions.yml.tmpl` (the `python:` block — one `resources.<dag_module>_dbt_job:load_resources` entry per dbt-bearing DAG, where `<dag_module>` is the dag_id sanitized to a valid Python identifier — and `sync.include`).

2. **`resources/<dag_id>_job.yml`**: One job resource file per DAG, each containing:
   - `schedule` or `trigger` from Phase 2
   - `email_notifications` from `default_args.email`
   - Job-level `timeout_seconds` from a static positive DAG `dagrun_timeout`
   - `parameters` from DAG `params` and Jinja variables like `{{ ds }}` (map `{{ ds }}`/`execution_date` to a `run_date` job parameter — classify wall-clock vs logical/partition semantics; for a logical date on a cron/scheduled job default it `{{job.trigger.time.iso_date}}` so native backfill can override the same parameter, but if code preserves an Airflow 2 previous-interval offset through a separate `trigger_date`, backfill must override `trigger_date` and leave `run_date` empty; on an event-triggered job derive the date from the event instead; ask the user when ambiguous — see `references/schedule-trigger-mapping.md`)
   - Compute per the Phase 2 compute decision point: no cluster fields for serverless tasks, a job-level `environments` entry for serverless Python script/wheel/dbt tasks, and `job_clusters` only for classic tasks
   - `tasks` list with all mapped tasks, preserving the dependency graph via `depends_on`
   - Task-level `max_retries` and `min_retry_interval_millis` from `default_args.retries` and `retry_delay`
   - Task-level `timeout_seconds` from `default_args.execution_timeout`
   - Cross-DAG references via `TriggerDagRunOperator` resolve to `${resources.jobs.<target-dag-job-key>.id}` within the same bundle

3. **`src/<dag_id>/*.py` Python sources**: For each `notebook_task` or `spark_python_task`:
   - In multi-DAG mode, namespace source files under `src/<dag_id>/` to avoid collisions
   - In single-DAG mode, place directly in `src/`
   - For `notebook_task`, start with `# Databricks notebook source` and use `dbutils.widgets.text()` / `dbutils.widgets.get()` for each `base_parameters` entry
   - For `spark_python_task`, generate a plain Python script whose first line does not contain `Databricks notebook source`; receive the task's `parameters` through `argparse` or `sys.argv`
   - Extract the `python_callable` function body (not the function signature itself)
   - When the callable is imported or is a method on an object built at DAG-parse time (`python_callable=DQ(ENV, "table").check_all`), copy the resolved module into the bundle (`src/<package>/...`) and have the notebook import it, construct the object with the same arguments (parse-time environment reads become task parameters), and call the method
   - BashOperator notebooks run the command with the original `cwd` and `env` mapped per the host-environment rule, and fail on a non-zero exit
   - Replace Airflow imports with Databricks equivalents (e.g., `from airflow.models import Variable` -> `dbutils.widgets.get()`)

4. **`src/<dag_id>/*.sql` files**: For each `sql_task` with inline SQL:
   - Extract the SQL string
   - Dynamic value references CANNOT be used inline in SQL files. Replace Airflow Jinja with named parameter markers and pass values through `sql_task.parameters` (that is where `{{job.parameters.*}}` references live):
     - `{{ ds }}` -> `:run_date` in the SQL, with `sql_task.parameters: {run_date: "{{job.parameters.run_date}}"}`
     - `{{ params.x }}` -> `:x` in the SQL, with `sql_task.parameters: {x: "{{job.parameters.x}}"}`
     - Parameter markers only substitute VALUES; for identifiers (catalog/schema/table) use `IDENTIFIER(:catalog || '.' || :schema || '.table_name')`

5. **`MIGRATION_NOTES.md`**: A single consolidated file documenting:
   - **Cutover**: confirm the deployed pause state, stop source submissions, drain runs, reconcile committed batches and enable only the selected trigger. Roll back by reversing ownership and replaying only unpublished batches.
   - Tier 4 operators flagged for manual review, and imported modules that were not provided
   - Unresolved shared `default_args` keys, the timezone source (stated or assumed), and every host environment reference with its mapping
   - XCom patterns that need conversion to `dbutils.jobs.taskValues`
   - Airflow Connections that need Databricks secrets or UC connections
   - Airflow Variables that need bundle variables or job parameters
   - `catchup=True` → the backfill expectation and which date/time parameter a native [Databricks backfill](https://docs.databricks.com/aws/en/jobs/backfill-jobs) must override with `{{backfill.iso_date}}`; normally this is `run_date`, but a preserved Airflow 2 previous-interval offset must override the corresponding `trigger_date`/logical-instant parameter so replayed and scheduled runs use the same derivation; active `depends_on_past`, retry email, `sla`/`sla_miss_callback`, `max_consecutive_failed_dag_runs`, and non-empty `default_args.env` settings that need explicit replacement
   - Sensor-to-trigger conversions with notes on external location setup
   - **Compute**: whether the workspace was confirmed or assumed to have serverless jobs compute, every task that runs on classic compute and why, the required `spark_version`/`node_type_id` values to supply, and how to switch a serverless task to classic (add `job_clusters`, set `job_cluster_key` on the task, declare both variables)
   - Every **collapsed retry envelope**: when multiple Airflow tasks or mapped stages become one Lakeflow task/job hop, identify the original retry boundaries, the new retry boundary, and the possible repeated side effects or expanded rerun scope
   - Setup/teardown lifecycle changes: Airflow teardown runs only after its setup succeeds, while an ordinary Lakeflow teardown task follows explicit dependencies and `run_if`; teardown failure affects the Lakeflow job result unless explicitly redesigned, whereas Airflow teardown failure is excluded from DAG-run status by default unless configured otherwise
   - **Cross-DAG dependency map**: which jobs reference other jobs via `run_job_task`, with resolved `${resources.jobs...}` substitutions
   - **Dataproc migration (when present)**: each payload discriminator and selected task type; every collapsed cluster or batch lifecycle task; cluster properties dropped or translated; unresolved runtime/node/autoscaling choices; GCS artifact and data access prerequisites; service-account replacement; workflow-template expansion; asynchronous submission/sensor collapse; output IDs or batch objects that were consumed; the Airflow version/date-window interpretation for every `{{ ds }}` use; unsupported Dataproc engines or auxiliary artifacts; and any semantic change in cancellation, retry, or rerun boundaries
   - **Factory mode (when active)**: selector semantics (whole-manifest explosion vs any Airflow-side `--select`/`--exclude`), serverless-only note with the classic-cluster manual variation (`job_cluster_key` in `DbtTaskOptions`), the measured task count and the 1,000-task per-job limit (whether `BUNDLE_TESTS` was enabled and its retry-granularity tradeoff; if over the limit even bundled, the split-by-tag / sub-job / single-`dbt_task` options), retry mapping (apply Airflow retries to the YAML job's own tasks only; never on the `run_job_task` hop, which would re-run the whole dbt job — per-model reruns use Lakeflow repair), vars semantics (static vars from the committed `dbt_vars.json` at parse AND run time; runtime `dbt_vars` overrides are graph-invariant only and trigger a per-task re-parse since the parse cache is bypassed), `full_refresh` manual-review note, the classic-compute variation requiring dbt installed on the cluster with both dbt-databricks AND dbt-core pinned exactly, and the fail-closed guards (a unique-task-key check and the 1,000-task per-job limit), the runner also rejecting a dbt command that carries its own `--vars` (vars must use the canonical `dbt_vars.json`/`dbt_vars` channel), `dbt_profiles/profiles.yml` values to fill (`<WAREHOUSE_ID>`, catalog/schema), and the `make setup && make manifest` prerequisite before the first deploy

6. **Factory-mode artifacts** (per dbt-bearing DAG, when the Phase 2 decision point selects factory mode):
   - `resources/<dag_module>_dbt_job.py` from `assets/templates/dbt-factory-resources.py.tmpl` (replace `<DAG_ID>`, `<DAG_MODULE>` = dag_id sanitized to a Python identifier, `<DAG_ID_KEBAB>`, and `<FACTORY_TYPES>` from the detected dbt commands)
   - `src/run_dbt_command.py` from `assets/templates/dbt-run-command.py.tmpl` (owned runner: dbt_vars + per-target parse cache)
   - `dbt_vars.json` at the bundle root: the DAG's static vars as a JSON object (`{}` when none) — single source for parse time (Makefile) and run time (runner fallback)
   - `resources/__init__.py` (empty), `pyproject.toml` from `dbt-pyproject.toml.tmpl`, `Makefile` from `dbt-Makefile.tmpl`, `dbt_profiles/profiles.yml` from `dbt-profiles.yml.tmpl` (profile name must match `profile:` in the customer's `dbt_project.yml`), and `tests/test_dbt_factory_glue.py` from `dbt-tests.py.tmpl` (regression tests for the glue's guards; run `make test`)
   - **Fill the `<DBT_DATABRICKS_VERSION>`/`<DBT_CORE_VERSION>` pins in `pyproject.toml`** — never leave either placeholder unresolved. One rule:
     - **Preserve every dbt constraint the customer already declares** (exact pins, ranges like `dbt-databricks<1.12`, or either package alone), add only the *missing* dbt package(s) unconstrained, run `uv` resolution, then exact-pin both to the resolved versions. This keeps `uv` inside the customer's declared ranges. (Note `dbt-databricks` depends on `dbt-core`, so an adapter constraint alone can select a compatible core; a core-only constraint cannot select an adapter — declaring both covers either case.)
     - **Only when the project declares no dbt constraints at all**, use the skill's tested default pair `dbt-databricks==1.12.2` / `dbt-core==1.11.12` (still run `uv` resolution on it).
     - **Failure handling (all cases), and never auto-change the resolved pins:**
       - *Unsatisfiable `uv` solve* — a real dependency-metadata conflict; stop and report for manual resolution, preserving the customer's declared constraints.
       - *Any other `uv` failure* (network, proxy, index auth, download/install) — environmental; surface and stop.
       - *`make manifest`/`bundle validate` failure* — `uv` only proves dependency-metadata compatibility, not that the runner's `dbtRunner` and the parse cache it injects agree at run time, so these are NOT automatically "unrelated." Preserve the pins; fix only clearly version-independent causes (auth, profiles, project parsing, bundle schema) directly; otherwise stop and surface the evidence. Repinning or a `dbt_task` fallback is then an explicit user decision — never automatic. (Automatic `dbt_task` fallback happens only for the enumerated factory disqualifiers in Phase 2, not for unexpected failures here.)
     - Exact pins give dbt version/runtime parity without a committed lockfile. The hook propagates whatever versions end up installed into the serverless base environment, so the two always match.
   - Copy the customer's dbt project to the bundle root (v1: exactly one dbt project per bundle; multiple projects require split bundles)
   - In the DAG's YAML job, define a `dbt_vars` job parameter (default `"{}"`) and place a `run_job_task` with `job_id: ${resources.jobs.<dag_module>_dbt_job.id}` and `job_parameters: {dbt_vars: "{{job.parameters.dbt_vars}}"}` where the dbt workload sat
   - In factory mode, run the YAML job's companion notebook tasks on serverless too: omit cluster fields (classic `job_clusters` fail at deploy on serverless-only workspaces)
   - `.gitignore` additions: `.venv/`, `uv.lock`, `logs/`, `dbt_packages/`, `target/**`, `dbt_serverless_env.yaml`. Generated artifacts are git-ignored: `target/<target>/manifest.json` is a LOCAL input the hook reads at deploy time (not synced); `dbt_serverless_env.yaml` and `target/*/partial_parse.msgpack` ARE uploaded via `sync.include` despite being git-ignored (`load_resources` writes the env before sync). Committed source: the owned runner (`src/run_dbt_command.py`), `dbt_vars.json`, `pyproject.toml`, and the other templates. `uv.lock` is git-ignored so the bundle carries no package-index URLs; exact `dbt-databricks`/`dbt-core` pins in `pyproject.toml` give dbt version/runtime parity (transitive deps are not locked)

### Phase 4: Review and Validate

After generating all files:

1. **Dependency check**: Verify every `depends_on` reference points to a valid `task_key` in the same job
2. **Orphan check**: Verify no tasks are unreachable (disconnected from the DAG)
3. **Task type check**: Verify each task has exactly one task type field
4. **Compute check**: Serverless notebook tasks omit ALL compute fields (an `environment_key` is optional, used to pin dependencies); serverless Python script, Python wheel, and dbt tasks must reference a defined `environment_key`. Every classic task has a workload reason or a user-confirmed no-serverless workspace, and `spark_version`/`node_type_id` are required variables with no default. For classic compute, verify `job_cluster_key`/`existing_cluster_id`/`new_cluster` is present, and that every referenced `job_cluster_key` or `environment_key` is defined on the job
5. **Parameter check**: Verify all `{{job.parameters.*}}` references have corresponding entries in the job `parameters` list
6. **Retained sensor semantics check**: Compare every retained file sensor's generated discovery with the original hook/callable. If the source prefix listing is recursive, a notebook that uses only a single shallow `dbutils.fs.ls(root)` is a validation error; require explicit directory traversal or equivalent paginated object-store discovery before accepting the bundle.
7. **Bundle schema check**: Run `databricks bundle validate --strict -t <target>` with the required target variables and fix schema warnings/errors (if auth is unavailable, validate offline with `databricks bundle schema > /tmp/dabs-schema.json` then `uv run --no-project --with check-jsonschema check-jsonschema --schemafile /tmp/dabs-schema.json databricks.yml resources/*.yml`, and report the limitation). An unassigned required bundle variable is an expected validate failure: report it as a value the user must supply, never resolve it by adding a default. In factory mode, complete step 8's setup/manifest sequence BEFORE this command -- validate executes the PyDABs hook, which needs the venv and manifest
8. **Factory-mode validation** (when active): Run `make setup` (creates `.venv` via `uv`), then `make manifest` (`dbt deps` + `dbt parse` — no warehouse connection needed, and the recipe must fail unless `target/<target>/manifest.json` exists), then `databricks bundle validate -t dev`. Validation executes the PyDABs hook, so it requires the venv and `target/dev/manifest.json` (per-target: `make manifest TARGET=prod` before any prod deploy — never reuse a dev-parsed manifest). A RuntimeError from the hook's fail-closed checks (a task-key collision, or a job over the 1,000-task limit) means fall back to single `dbt_task` for that workload; databricks-dbt-factory addresses each node with an intersected `fqn:`/`package:`/`file:`/`resource_type:` selector it validates against dbt's grammar, derives readable keys (`<resource>_<type>`, bundled `<resource>_test`) guaranteed unique and ≤100 chars, and emits unit-test tasks natively, and bundled test tasks repeat `--select` per test at `--indirect-selection empty` when `BUNDLE_TESTS = True`. Also run `make task-count` and act on the 1,000-task per-job limit per the Phase 2 task-count check; the hook additionally raises above 1,000 tasks so an over-limit job fails at validate rather than at the Jobs API. For any OTHER failure here, preserve the resolved pins, fix only clearly version-independent causes (auth, profiles, project parsing, bundle schema) directly, and otherwise stop and surface the evidence. Do NOT auto-fall-back to `dbt_task` for an unexpected failure — a dbt core/adapter incompatibility that failed `dbt parse` would recur under `dbt_task` anyway; repinning or a `dbt_task` fallback is an explicit user decision. Note the dbt pins were already resolved before this step (see Phase 3), so **skipping is allowed only when `uv`/`dbt` is unavailable at this validation step after pins resolved** — report the exact commands the user must run, same style as the offline-auth caveat in step 7; `uv` being unavailable during pin *resolution* must stop generation, not skip. Also check statically: every `python.resources` entry names an existing `resources/<module>.py` with a `load_resources` function, and each `run_job_task` reference `${resources.jobs.<key>.id}` matches the `JOB_KEY` passed to `resources.add_job`
9. **Dataproc validation** (when present): Verify every submit/create-batch payload has exactly one recognized discriminator and one native task target; no generated resource contains `spark_submit_task`; every `spark_python_task.python_file` is a plain Python script without a `Databricks notebook source` first-line marker; every R task uses classic compute; every Spark property copied to serverless is on the documented serverless allowlist or the task uses classic compute; every removed cluster/batch/control task has its dependencies rewired; every asynchronous submission/sensor pair is either collapsed together or retained together; all `gs://` artifacts and data paths have an explicit access decision; every date-sensitive `{{ ds }}` mapping records its Airflow-version/data-window decision; and every Dataproc/YARN/HDFS-only property is removed, translated, or listed in `MIGRATION_NOTES.md`. See `references/dataproc-migration.md`.
10. **Pause and host-reference check**: Every `schedule`, `trigger`, and `continuous` block has `pause_status: PAUSED`. No generated command, notebook, or YAML value still contains an unmapped `$VAR` reference or an absolute Airflow host path.
11. **Present summary**: Lead with readiness, then counts, then details:
    - `Ready to deploy: yes|no`. It is `no` while any task is manual review, any notebook is a stub that raises instead of running the original logic, any imported module is missing, or any required value (bundle variable, connection, secret, `default_args` key, timezone) is unresolved; list each blocker.
    - Task counts by outcome: converted exactly, converted with a recorded semantic change, and manual review. A Tier 4 task with a fallback notebook still counts as manual review until its logic is ported.
    - File list and the `MIGRATION_NOTES.md` items requiring attention.

## Resources

Progressive disclosure -- read these references as needed during each phase:

- `references/operator-mapping.md`: Complete Tier 1-4 mapping table with Airflow/DABs YAML examples for every operator type
- `references/dab-schema-reference.md`: Condensed DABs YAML schema covering all task types, triggers, clusters, variables, and dynamic value references
- `references/schedule-trigger-mapping.md`: Airflow cron-to-Quartz conversion table, preset mappings, sensor-to-trigger mappings, Airflow 3 Asset/`AssetOrTimeSchedule` scheduling with the Asset→UC-table resolution rule, default_args mappings, and Jinja variable conversions
- `references/conversion-examples.md`: 7 complete before/after examples (simple ETL, branching, sensor-triggered, multi-system, cosmos dbt factory mode, dynamic mapping + mapped task group, Dataproc)
- `references/airflow3-migration.md`: Airflow 3 recognition — `airflow.sdk` and `apache-airflow-providers-standard` import paths, Assets vs Datasets, asset scheduling, removed operators (`SubDagOperator`), and the recognize→safe-map→flag checklist
- `references/lakeflow-connect.md`: When to route recurring ingestion to Lakeflow Connect (vs a Jobs task), the three ingestion styles (CDC / query-based / foreign-catalog incl. Snowflake→Delta), eligibility, the DABs generation contract (`ingestion_definition`/`gateway_definition`/foreign catalog + `engine: direct`), continuous-vs-triggered orchestration, and the MIGRATION_NOTES checklist
- `references/dataproc-migration.md`: Dataproc/Managed Spark inventory, payload-directed Spark mappings, cluster lifecycle collapse, workflow-template expansion, GCS/auth migration, retained-external fallback, validation, and MIGRATION_NOTES checklist
- `references/hadoop-migration-guide.md`: HDFS path conversion, YARN Spark config cleanup, Hive-to-Unity-Catalog mapping, spark-submit detection in BashOperator/SSHOperator, Sqoop alternatives, and bulk conversion guidance for large DAGs
- `assets/templates/databricks.yml.tmpl`: Skeleton bundle configuration template
- `assets/templates/job-resource.yml.tmpl`: Skeleton job resource template
- `assets/templates/dbt-factory-resources.py.tmpl`: PyDABs hook module for factory mode (one per dbt-bearing DAG)
- `assets/templates/dbt-factory-databricks-additions.yml.tmpl`: `python:` block + `sync.include` to merge into `databricks.yml` in factory mode
- `assets/templates/dbt-pyproject.toml.tmpl`: Bundle Python deps for factory mode (databricks-bundles, databricks-dbt-factory, exact dbt-databricks + dbt-core)
- `assets/templates/dbt-Makefile.tmpl`: setup / manifest / validate / deploy targets for factory mode
- `assets/templates/dbt-profiles.yml.tmpl`: dbt profiles skeleton (host/token injected by the runner notebook)
- `assets/templates/dbt-run-command.py.tmpl`: owned runner notebook (packaged-runner base + `dbt_vars` and per-target parse cache)
- `assets/templates/dbt-tests.py.tmpl`: regression tests for the generated glue (selector shape, `--vars` guard, task-key and task-limit guards, pruning)
- `providers/flowx-gap-resolver/PROFILE.md`: flowx contract-v1 provider mode. Use this profile rather than the standalone DAG-to-bundle workflow when flowx supplies a fingerprint-bound `GapEnvelope` for one leaf placeholder.

## Examples

### Example: Convert a single DAG file

User says: "Convert this Airflow DAG to a Databricks Asset Bundles"
User provides: an Airflow DAG Python file (pasted or referenced via @file)

Result: Standalone DABs project with `databricks.yml`, `resources/<dag_id>_job.yml`, `src/` notebooks, and `MIGRATION_NOTES.md`.

### Example: Convert with specific target config

User says: "Migrate my_etl_dag.py to DABs targeting our dev workspace at https://my-workspace.databricks.com"

Result: DABs project with workspace URL pre-filled in `targets.dev.workspace.host`.

### Example: Convert multiple DAGs (default -- single bundle)

User says: "Convert all DAGs in the dags/ directory to Databricks Asset Bundles"

Result: A single bundle with one `databricks.yml`, a separate `resources/<dag_id>_job.yml` per DAG, source files namespaced under `src/<dag_id>/`, and a consolidated `MIGRATION_NOTES.md`. Cross-DAG `TriggerDagRunOperator` references resolve via `${resources.jobs.<name>.id}`.

### Example: Convert multiple DAGs into separate bundles (opt-in)

User says: "Convert all DAGs in the dags/ directory into separate bundles, one per DAG"

Result: One bundle directory per DAG, each with its own `databricks.yml`. Cross-DAG references use hardcoded job IDs with a note in each `MIGRATION_NOTES.md`.

### Example: Convert a dbt / cosmos DAG (factory mode)

User says: "Convert orders_analytics_dag.py to a Databricks Asset Bundle -- the dbt project is at ./dbt/orders_analytics"

Result: A two-job bundle — the YAML job with the non-dbt tasks and a `run_job_task` hop, plus a Python-generated dbt job (one task per dbt model/seed/snapshot/test) built at deploy time from the dbt manifest via PyDABs. See `examples/dbt-cosmos/` for a complete conversion.

### Example: Convert an Airflow DAG that submits Dataproc jobs

User says: "Convert this Airflow DAG that creates a Dataproc cluster, submits a PySpark job, waits for it, and deletes the cluster"

Result: A Lakeflow Job with a native `spark_python_task`; the Dataproc cluster lifecycle and wait sensor are removed and their edges rewired, compatible Spark properties move to Jobs compute, and GCS/auth/runtime differences are recorded in `MIGRATION_NOTES.md`. See `examples/dataproc/` and `references/dataproc-migration.md`.

<!-- Hardening contracts carried by this surface; tests/test_skill_contracts.py enforces the set. -->
<!-- contract: branch-datetime-dayofweek -->
<!-- contract: bundles-product-name -->
<!-- contract: constant-sensors -->
<!-- contract: dataproc-payload-routing -->
<!-- contract: dataset-or-time-schedule -->
<!-- contract: dbt-intersected-selector -->
<!-- contract: dbt-shell-command-word -->
<!-- contract: default-timezone-disclosure -->
<!-- contract: file-arrival-queue -->
<!-- contract: host-environment-references -->
<!-- contract: lifecycle-retry-disclosure -->
<!-- contract: manifest-recipe-guard -->
<!-- contract: mixed-schedule-manual -->
<!-- contract: no-guessed-executable-default -->
<!-- contract: parse-time-dag-generation -->
<!-- contract: paused-cutover -->
<!-- contract: policy-settings-mapping -->
<!-- contract: ready-to-deploy-summary -->
<!-- contract: recursive-listing -->
<!-- contract: required-var-not-a-fix -->
<!-- contract: resolve-imported-code -->
<!-- contract: retained-sensor-poke -->
<!-- contract: serverless-default-compute -->
<!-- contract: shared-default-args -->
<!-- contract: soft-fail-condition-gate -->
<!-- contract: spark-python-plain-script -->
<!-- contract: target-platform-migration -->
<!-- contract: worker-runtime-dependencies -->
