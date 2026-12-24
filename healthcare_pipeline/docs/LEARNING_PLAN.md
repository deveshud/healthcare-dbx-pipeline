# Healthcare Lakehouse: Learning Plan

**Goal:** learn Databricks hands-on and pass the **Databricks Certified Data Engineer Associate** exam (exam guide dated August 2026).
The VStone project spec (`ref_documents/`) is a **guide, not a rulebook**. Where it adds complexity without teaching anything, we skip it.

**Working rules**
- Development and testing happen in the **Databricks Free Edition UI** (serverless only). Code is committed from the Databricks Git folder.
- **Ideas first, then code.** Each step starts with the design discussion.
- **Keep it simple.** No control tables or extras unless a later step actually depends on them. Exception (Dec 20): a small **config dict** that drives the SDP Silver tables (and the Gold dimensions), because the tables would otherwise be copy-paste.
- Claude guides and reviews; it writes code only when asked.

---

## 1. Current state (Dec 24, 2026)

| Item | Status |
|---|---|
| GitHub repo `deveshud/healthcare-dbx-pipeline` (public), branches `dev` (default), `tst`, `prd` | ✅ |
| Databricks Git folder `/Workspace/Repos/<you>/healthcare-dbx-pipeline` | ✅ |
| Bundle `healthcare_pipeline/databricks.yml`: `dev` / `tst` / `prd` targets, variables `catalog`, `service_principal`, `trigger_status`, top-level `permissions` | ✅ Dec 16 |
| Catalogs `dev_healthcare`, `tst_healthcare`, `prd_healthcare` | ✅ |
| Schemas `raw`, `bronze`, `silver`, `gold` in each catalog | ✅ |
| Volumes `raw.source`, `raw.staging`, `raw.landing` (+ `raw.checkpoint` in the setup notebook) | ✅ |
| Kaggle data in `raw.source` (18 CSVs), chunks built in `raw.staging` | ✅ dev + tst + prd |
| Chunks released to `raw.landing/` | ✅ dev: chunks 1 + 2; tst: chunk 1; prd: chunk 1 |
| Bronze CSV tables (COPY INTO) | ✅ dev: chunks 1 + 2; tst + prd: chunk 1 (all 18 prd counts = tst) |
| Bronze table + audit column comments (`add_comments` job task) | ✅ dev, tst, prd |
| Lakeflow Job `bronze_ingestion_csv_<target>`, bundle-managed: Bronze → Silver pipeline → Gold pipeline → Gold views | ✅ dev `771401957786959` (bound); tst `579633573457760` and prd `965324681018714`, both deployed, owned and run by the service principal |
| Silver pipeline `healthcare_silver_<target>` (SDP, 17 tables, bundle-managed) | ✅ dev `da4948e5…`, tst `9b108f00…`, prd `005aa296…` |
| Gold pipeline `healthcare_gold_<target>` (SDP, 10 materialized views, bundle-managed) | ✅ dev `3a7155d6…`, tst `ded3644f…`, prd `dd9ff891…` |
| CI/CD (GitHub Actions + rulesets + environments) | ✅ Dec 16–20 (see Phase 8 and `docs/CICD_REFERENCE.md`) |
| Silver | ✅ dev (chunks 1 + 2); tst + prd (chunk 1: 1,055 patients, 27,612 encounters) |
| Gold | ✅ dev; tst + prd (chunk 1: `dim_patient` 1,055, `fact_encounter` 27,612, `fact_claim_line` 303,319; 0 NULL keys) |
| Governance | ✅ groups `data_engineer` / `data_analyst`; grants applied as code by the job (`access_process`) in dev, tst, prd |

---

## 2. Dataset

**Synthea synthetic EHR + claims**, from Kaggle `sameeralamynwa/synthea-dataset`.
18 CSV files, about 2.17 M rows, 660 MB. Data dictionary: https://github.com/synthetichealth/synthea/wiki/CSV-File-Data-Dictionary

Profiling findings (`01_setup/10_chunking_analysis`):
- 1,183 patients, all in Massachusetts (14 counties) → row-level security filters on **COUNTY**.
- Encounters span 1913 → 2022.
- Every event file links to `encounters` in one hop (`ENCOUNTER`, or `APPOINTMENTID` for claims and claim lines). No orphan rows.
- Many files have **no key column**. `imaging_studies.Id` is the study; the row key is `Id + INSTANCE_UID`.
- **Real duplicates** already exist: about 24 K in observations, 3 in procedures, 2 in medications.
- ZIP is 5-character text (`02468`). Type inference turns it into `2468`, so **Bronze keeps every column as STRING**.
- Dates come both as `yyyy-MM-dd` and as ISO timestamps with `Z`.

---

## 3. Chunking (done)

Full details: **`healthcare_pipeline/src/notebooks/01_setup/README.md`**.

| Chunk | Encounters starting | Format | Role |
|---|---|---|---|
| 1 | before 2011-10-01 | CSV | Initial (history) load |
| 2 | 2011-10-01 → 2015-11-01 | CSV | Refresh 1 |
| 3 | 2015-11-01 → 2019-07-01 | JSON | Refresh 2 (new source format) |
| 4 | from 2019-07-01 | XML | Refresh 3 (new source format) |

- Event rows follow their encounter, so each row is in exactly one chunk.
- Dimensions (patients, providers, organizations, payers) are a **full snapshot in every chunk**, with `SNAPSHOT_DATE`. Patients appear once born and `DEATHDATE` appears once the death has happened. Those are the changes for SCD2.
- `12_release_chunk` copies a chunk from `staging` into `landing` (a "data drop").

---

## 4. Ingestion strategy

### Order
1. **Chunk 1, end to end:** Bronze → Silver → Gold.
2. **Release chunk 2** (CSV) and rerun unchanged. Only new data should be processed; patients get new SCD2 versions.
3. **Release chunk 3** (JSON). Add a JSON Bronze loader and add it to the Silver union.
4. **Release chunk 4** (XML). Add an XML Bronze loader. `supplies` appears for the first time.

### Table layout
| Layer | Tables | Notes |
|---|---|---|
| Bronze | `bronze.<file>_csv` (chunks 1 + 2), `bronze.<file>_json` (chunk 3), `bronze.<file>_xml` (chunk 4) | One table per file **per format**, all STRING, plus audit columns (source file path, load time) |
| Silver | `silver.<file>` | Union of the formats, typed, deduplicated, with a source column |
| Gold | `dim_*` (SCD2), `fact_*`, aggregates | Star schema |

**Why one Bronze table per format:** each loader tracks progress differently (COPY INTO remembers files; Auto Loader uses a checkpoint; `spark.read` remembers nothing), the shapes differ (JSON leaves out null fields), and each source can be reloaded on its own.

### Load methods (each one practised on purpose)
| Source | Method | What it teaches |
|---|---|---|
| CSV, chunks 1 + 2 | **COPY INTO**, one statement per file with a pattern over `chunk_*_csv/<file>/` | Idempotent batch loads; rerunning picks up only new files |
| JSON, chunk 3 | **Auto Loader** in a notebook, `trigger(availableNow=True)`, checkpoint in `raw.checkpoint` | Streaming ingestion, checkpoints, schema inference and evolution, `_rescued_data` |
| XML, chunk 4 | **`spark.read.format("xml")`** + write | Batch read and write with no file tracking; you handle reruns yourself |
| Silver: patients | **Hand-written SQL** (temp views + MERGE) | MERGE, `QUALIFY`, quarantine, constraints, Delta operations |
| Silver: other tables + Gold | **Declarative pipeline** (Lakeflow SDP), config-driven | Streaming tables, materialized views, expectations, AUTO CDC |

Key concepts to understand along the way:
- Lakeflow Connect **standard** connectors (files: COPY INTO, Auto Loader, `read_files`) vs **managed** connectors (SaaS and databases).
- A table **written by a stream** is not the same as a **streaming table**. A streaming table is a pipeline-owned object.
- A pipeline can only read a normal table as a stream if that table is **append-only**.

---

## 5. Build phases and what each one teaches

### Phase 1: Bronze (chunk 1)
- [x] COPY INTO for the 18 CSV folders: one statement per file, then a loop over a list of file names (`02_bronze/01_copy_into`, schemaless tables + `mergeSchema`).
- [x] Audit columns from `_metadata.file_path` and `current_timestamp()` (not `input_file_name()`, which Unity Catalog doesn't support).
- [x] Table and column comments (Dec 20): `01_setup/03_comments`, run as job task `add_comments`. Only `*_csv` tables; a comment is applied only when it differs, because every `COMMENT ON` / `ALTER COLUMN` writes a new Delta version.
- [x] Rerun and confirm 0 rows loaded the second time (idempotency). Job reruns load 0 rows and create no new table versions.
- [x] Compare with CTAS + `read_files()` (Dec 20, scratch `00_analysis/ctas`).

Lessons learned (Phase 1):
- `read_files()` **infers types** for CSV; COPY INTO into a schemaless table without `inferSchema` keeps everything STRING. CTAS just stores what the SELECT returns.
- `read_files` adds `_rescued_data`: values that don't fit the schema (type mismatch, extra column, case mismatch), as JSON.
- CTAS reloads everything on each run (a full overwrite: bytes removed = bytes added). `CREATE OR REPLACE` **keeps** history; `DROP` + `CREATE` loses it.
- Incremental `read_files` = `CREATE STREAMING TABLE ... FROM STREAM read_files(...)` (Auto Loader).
- Comments need table ownership or `MODIFY`; in prd the service principal owns the tables, so comments must be applied by the job.

### Phase 2: Silver
Scope (decided Dec 20): build Silver for what **Gold needs**: patients, encounters, claims, claims_transactions, providers, organizations, payers, plus observations (the keyless table, for the row hash / UDF exercise). The other 10 tables are a stretch goal (one config entry each).

**Done: `silver.patients`**, hand-written in `03_silver/01_patients_silver` (dev, Dec 20):
`bronze.patients_csv` → `patients_typed` (rename, `nullif(trim())`, `try_cast`) → `patients_checked` (`dq_reason` CASE rules) → `silver.patients_quarantine` (`INSERT OVERWRITE`) / `patients_valid` → `patients_latest` (`QUALIFY ROW_NUMBER()` per id by `snapshot_date DESC, ingested_at DESC` + `row_hash`) → `MERGE` into `silver.patients` (1,112 rows) → constraints.
- [x] Cast types (`try_cast`), trim, snake_case. ZIP and FIPS stay STRING; money is `DECIMAL(18,2)`.
- [x] Deduplicate with `ROW_NUMBER()` + `QUALIFY` (2,167 Bronze rows → 1,112 patients).
- [x] Quarantine table, tested with 6 dummy Bronze rows (one per rule), then cleaned up.
- [x] MERGE INTO: update only when `row_hash` differs **and** the snapshot is not older; `UPDATE SET *` / `INSERT *`.
- [x] Delta: `DESCRIBE HISTORY`, `VERSION AS OF` / `@v`, `TIMESTAMP AS OF`, `RESTORE`, `VACUUM ... DRY RUN`, CDF with `table_changes()`.
- [x] `CHECK` constraints `chk_death_after_birth`, `chk_gender` (enforced; a violating INSERT failed) and PK `patients_key` (informational).

**Done (Dec 22): SDP Silver, config-driven** (`src/pipelines/silver/`, pipeline `healthcare_silver_<target>`)
- [x] `config.py`: `SILVER_TABLES`, one entry per table: `keys` (or `None` → row hash), `sequence_by`, explicit `types` (the data contract), `rules`, optional `null_values`, `scd_type`, `history_columns`. 17 tables (`supplies` waits for chunk 4).
- [x] `transformations/silver_tables.py`: `build_silver_table(name, cfg)` called in a loop (avoids Python late binding): `<name>_typed` view (`nullif(trim())`, `try_cast`) → `<name>_clean` view (`expect_all_or_drop`) → `create_streaming_table` + `create_auto_cdc_flow` → `<name>_quarantine` (same rules inverted, NULL-safe with `coalesce(rule, false)`, `failed_rules` array).
- [x] Keyless tables: `row_hash = sha2(to_json(struct(business columns)))` as the key; `dropDuplicates(["row_hash"])` (observations: 11,030 duplicates removed).
- [x] `claims_transactions.todate = 1970-01-01` is an epoch placeholder → `null_values` cleansing + selective full refresh (22,815 quarantined → 0).
- [x] **SCD2 for the snapshot entities** (patients, providers, organizations, payers): `stored_as_scd_type=2` + `track_history_column_list`. `silver.patients` moved into the pipeline (the notebook's table was dropped; `01_patients_silver` is kept as a learning artifact only, **don't run it**). Result: 1,131 rows, 1,112 current, 19 patients with history (all 19 = deaths between the snapshots).
- [x] The other 13 tables stay SCD1 (facts/events: 0 keys repeat across files).
- [x] Event log published as `silver.healthcare_silver_event_log`; metrics in `details:flow_progress.metrics` / `data_quality`.
- [ ] Skipped: the UDF comparison (Professional exam topic).

Lessons learned (SDP, Dec 22):
- `@dp.table` with a streaming read = streaming table; with a batch read = materialized view. `create_streaming_table` / `create_auto_cdc_flow` are plain calls, not decorators.
- Two phases: **definition** (your code runs once to build the graph), then **execution**. Functions defined in a loop must get their config as an argument (`build_silver_table(name, cfg)`), or they all see the last loop value.
- The pipeline **root folder** is on `sys.path` (that's how `from config import ...` works); every file in the source glob is loaded, so a stray sample file becomes part of the pipeline.
- Dry run (`validate_only`) checks definitions only; nothing is written.
- Refresh vs **full refresh** vs **selective full refresh** (resets only the chosen tables; **non-selected tables are not run at all**, so a new table isn't created). Changing a flow from SCD1 to SCD2 needs a full refresh of that table.
- AUTO CDC needs one distinct row per key per sequence value; snapshots use `sequence_by struct(snapshot_date, ingested_at)` as a tie-breaker.
- In SCD2, `__START_AT` / `__END_AT` take the **type of `sequence_by`**, here a STRUCT: use `__START_AT.snapshot_date`.
- `track_history_column_list`: only those columns open a new version; changes to the others overwrite the current row (e.g. `healthcare_expenses`, `revenue`, `utilization`).
- Key-based AUTO CDC does **not** detect deletes (a missing key is not a change row). Snapshot CDC infers deletes; key-based needs `apply_as_deletes`.
- SCD2 records when a change was **observed** (the snapshot date), not when it happened (death on 2014-08-26, version starts 2015-11-01).
- Expectations: NULL handling isn't documented, so rules are written NULL-safe. Dropped rows aren't kept anywhere; quarantine is a pattern.
- A streaming `dropDuplicates` keeps state forever (`dropDuplicatesWithinWatermark` bounds it).
- Never touch the `__materialization_*` tables; they're the internal storage of MVs and AUTO CDC targets.
- CDF can't produce deletes or history that never happened in the table; it's a change log with retention, not a history store.

Later (Silver):
- [ ] **Delete reconciliation** for snapshot entities: compare current Silver keys with the latest complete Bronze snapshot. Either a derived `is_active_in_source` flag in Gold, or synthetic `DELETE` change rows + `apply_as_deletes`. Never UPDATE an AUTO CDC target by hand.

Lessons learned (Phase 2):
- Serverless runs in **ANSI mode**: `cast('abc' AS INT)` fails the query; `try_cast` returns NULL. Comparing raw vs cast values finds bad rows.
- `count(DISTINCT *)` skips rows with **any** NULL column, so it undercounts. Use a row hash to count duplicates.
- Patient snapshots are **full** (chunk 2 = all 1,055 chunk 1 patients + 57 new). Order by business time (`snapshot_date`), not load time.
- The row hash must cover **business columns only**. With `snapshot_date` in it, every snapshot would look like a change. `to_json(struct(...))` keeps column names, so NULLs in different positions can't collide (unlike `concat_ws`).
- A temp view is a stored query, recomputed on every read; a table changes only when written. The quarantine stayed at 6 rows until `INSERT OVERWRITE` ran again.
- A MERGE with no changes **still adds a version** (0 rows).
- `CHECK` constraints live in the Delta log (`delta.constraints.*`, enforced); PK/FK live in Unity Catalog (informational, not in `DESCRIBE HISTORY`). CHECK expressions must be deterministic (no `current_date()`).
- Predictive optimization ran `OPTIMIZE` on its own after a DELETE (`clusterByAuto = true`). It doesn't appear in CDF (`dataChange = false`).
- `RESTORE` adds a new version; history is kept. In CDF it shows as file-level **delete + insert** (592 + 1,112), not as "520 rows back". Gold readers of CDF must handle this.
- SDP expectations (warn / drop / fail) don't keep dropped rows. Quarantine is a **pattern**, not a built-in action.

### Phase 3: Gold (done Dec 22, dev)
Separate pipeline `healthcare_gold_<target>` (`src/pipelines/gold/transformations/`), schema `gold`, event log `gold.healthcare_gold_event_log`. Gold reads **Silver only**; everything is a materialized view.
- [x] Design change: first tried SCD2 in Gold with AUTO CDC FROM SNAPSHOT reading Bronze (a function returning one snapshot at a time). Dropped it because Gold would bypass Silver (duplicated typing, no quality rules). History now lives in Silver (SCD2), and Gold reshapes it.
- [x] `dims.py`: `build_dim(name, cfg)` over a `DIMENSIONS` dict → `dim_patient` (1,131), `dim_provider` (837), `dim_organization` (837), `dim_payer` (10).
  - `<dim>_sk = sha2(id || '||' || version start)`: one deterministic key per **version** (stable across full refreshes).
  - `valid_from` = version start, except the **first version → 1900-01-01** (otherwise encounters before the first snapshot match nothing); `valid_to` = version end or **9999-12-31**; `is_current = __END_AT IS NULL`. Ranges have no gaps or overlaps.
- [x] `dim_date.py`: `explode(sequence(1900-01-01, 2030-12-31, 1 day))`, `date_key` int `yyyyMMdd` (47,847 rows; encounters start in 1913).
- [x] `facts.py`: `add_dim_key()` = point-in-time **left** join (`event_date >= valid_from AND event_date < valid_to`). `fact_encounter` (41,345; patient, provider, organization, payer keys; `duration_minutes`, `patient_cost`) and `fact_claim_line` (461,291; patient, provider keys). 0 NULL keys. 1,430 encounters correctly link to an older patient version.
- [x] `aggregates.py`: `agg_monthly_cost`, `agg_cost_by_payer_county` (county as of the encounter), `agg_readmissions_30d` (`lead()` over `patient_id`, **not** `patient_sk`). Totals reconcile to the cent with `fact_encounter`.
- [x] View `v_top10_patients_by_cost`: `src/queries/top_10_view.sql`, run by the job's `gold_views` SQL task (`USE CATALOG IDENTIFIER(:catalog)`; the view body can't contain parameters, it captures the current catalog/schema).
- [ ] Skipped: churn aggregate.

Lessons learned (Gold, Dec 22):
- SCD2 dimension = many rows per entity; the **date range** picks the version valid when the fact happened. SCD1 = what is true now, no dates.
- Surrogate keys: hash of (natural key, version start) ✅; IDENTITY not allowed on MVs and changes on rebuild; `monotonically_increasing_id()` ❌ (not deterministic).
- Use `<` on `valid_to`, or an event on the boundary day matches two versions.
- MV vs regular table: an MV is declarative (the pipeline orders dependencies, refreshes incrementally where it can, and does **NO_OP** when inputs are unchanged, as seen in `planning_information`), but it's **read-only** outside its pipeline. Regular tables are for when other processes must write (DML, GDPR deletes), custom MERGE logic, or dbt/notebook teams.
- A streaming table needs an append-only source; Silver AUTO CDC targets get updated, so Gold can't stream them (`skipChangeCommits` would silently drop the changes). Options: MV (chosen), read the change data feed into another AUTO CDC flow, or AUTO CDC FROM SNAPSHOT with a **table** source (reads and diffs the whole table every run; good for sources with no change information).
- Snowflaking: `dim_provider.organization` points to `dim_organization`.
- Transaction facts: corrections are new rows (reversal + new entry) with the same dimension keys and a link to the original; role-playing dates (service vs posting).

Later (Gold):
- [ ] Unknown-member rows (`_sk = -1`) instead of NULL keys; churn aggregate.

### Phase 4: Refreshes (chunks 2, 3, 4)
- [ ] Chunk 2 in tst/prd: release it and let the job run end to end (true branch); verify incremental behaviour and the first SCD2 versions there. *(dev already has chunks 1 + 2 through Gold.)*
- [ ] Chunk 3: Auto Loader JSON → `_json` Bronze tables → add to the Silver union.
- [ ] Chunk 4: XML → `_xml` Bronze tables → add to the Silver union. New table: `supplies`.

### Phase 5: Orchestration (Lakeflow Jobs)

**Job `bronze_ingestion_csv`** (defined in `resources/bronze_ingestion_csv.job.yml`):
- Tasks: `copy_into` (notebook) → `has_new_data` (If/else: `{{tasks.copy_into.values.total_inserted_rows}} > 0`) → true branch: `validate_counts` (SQL **file** task `src/queries/bronze_ingestion_validation.sql`) and `silver_pipeline` → `gold_pipeline` (**pipeline tasks**, `${resources.pipelines.<key>.id}`, `full_refresh: false`) → `gold_views` (SQL file task `src/queries/top_10_view.sql`). `add_comments` (notebook `01_setup/03_comments`) also runs after `copy_into`.
- Job parameters `catalog` (= `${var.catalog}`) and `schema`; file arrival trigger on `/Volumes/${var.catalog}/raw/landing/`, `pause_status: ${var.trigger_status}` (PAUSED in dev/tst, UNPAUSED in prd).
- Dev job `771401957786959` (bound from the UI job); tst job `579633573457760`; prd job `965324681018714` (first prd run: started by `FILE_ARRIVAL`, 252 s, all tasks succeeded).

Done (Dec 14–15):
- [x] Job parameters; Git provider source (the run records the commit hash).
- [x] Retries, timeout, duration warning. The timeout includes serverless setup (~130–155 s in Standard mode); `retry_on_timeout` is off by default, so a timeout is not retried.
- [x] Task value + If/else condition. The branch not taken is **Excluded** and the run still succeeds (vs **Upstream failed** = run fails; **Skipped** = run never started).
- [x] True branch forced by dropping a table: COPY INTO's file history lives in the table, so it reloads.
- [x] Repair run: reruns only failed tasks + downstream, same run ID, uses the **current** job definition and data.
- [x] Retries in action: a transient platform error on attempt 1, attempt 2 succeeded.
- [x] File arrival trigger tested (run started by `FILE_ARRIVAL`; `PATTERN` ignored the test file).
- [x] Run history / matrix view, View as YAML, max concurrent runs = 1 + queueing.
- [x] Saved query → SQL **file** task (the saved query got trashed and broke the job; see the lessons below).

Lessons learned:
- A **saved query** is a workspace object the bundle doesn't own; the job only stores its ID. Deleting or recreating it breaks the job. A `.sql` file in the repo is versioned and deployed with the bundle.
- **Job parameters are pushed down** to tasks that take key-value parameters (notebook widgets, SQL `:params`), so no task-level parameters are needed when the names match. A job parameter wins over a task parameter with the same name.
- One job = one trigger (scheduled, file arrival, table update or continuous). To have two, add a second job with a **Run Job** task that calls the first.
- Trigger settings: **Wait after last change** (wait until files stop arriving → one run per batch) vs **Minimum time between triggers** (at most one run per interval).

Done (Dec 22–23):
- [x] Pipeline tasks for Silver and Gold + SQL file task for the views, on the `has_new_data` true branch. Tested in dev and tst: with no new files everything downstream is **Excluded** and the run succeeds.
- [x] Run a subset on purpose: `databricks jobs run-now --json '{"job_id": <id>, "only": ["silver_pipeline", "gold_pipeline", "gold_views"]}'` (with `--json`, the job ID goes **inside** the JSON). The other tasks show as Disabled.

Lessons learned (Dec 22–23):
- **Repair run can't override a condition:** it keeps the upstream results, so a task whose If/else outcome was false is excluded again. Repair is for failed tasks.
- Excluded has two causes: the condition was not met, or all dependencies were excluded. Neither fails the run.
- Dropping a Bronze table to force the true branch would break the Silver streams in dev (the checkpoint is tied to the source table's identity) → full refresh needed. Don't destroy data to trigger a pipeline.
- `copy_into` timeout (600 s) and the notification address are **intentional**; leave them unless a run actually times out.

Done (Dec 23–24):
- [x] `force_run` job parameter (default `"false"`) + condition task `force_requested` (`{{job.parameters.force_run}} == "true"`). `silver_pipeline` depends on `has_new_data` (true) **or** `force_requested` (true): `run_if: AT_LEAST_ONE_SUCCESS`. Tested: `false` → Silver/Gold excluded; `true` → Silver, Gold, views ran, `validate_counts` excluded.
- [x] One-off parameter override without a deploy: **Run now with different parameters** (UI) or `run-now --json '{"job_id": …, "job_parameters": {…}}'`. No drift, since the job definition is unchanged.
- [x] SQL file task `access_process` (`src/queries/access_grants.sql`), see Phase 6.
- [x] prd filled for the first time with `force_run=true` (run `1031123955531572`, all tasks succeeded).

Lessons learned (Dec 23–24):
- OR logic in Jobs = several condition tasks + `run_if: AT_LEAST_ONE_SUCCESS`. A condition task that evaluated false still shows **Succeeded**; it's the dependent's `outcome` that decides.
- `run_if` options: `ALL_SUCCESS` (default), `ALL_DONE` (any outcome: cleanup, grants, notifications), `AT_LEAST_ONE_SUCCESS`, `NONE_FAILED`, `AT_LEAST_ONE_FAILED`, `ALL_FAILED`.
- **If all dependencies are excluded, the task is excluded, whatever its `run_if`.** `access_process` depending only on `gold_views` never ran on no-data days; adding the always-running `add_comments` as a second dependency fixed it (one excluded + one succeeded → `ALL_DONE` runs).

Open items:
- [ ] Optional: a `nightly` wrapper job (Run Job task + schedule); a For each task over the file list; table update trigger.

### Phase 6: Governance (Unity Catalog) (done Dec 23–24)
- [x] Groups `data_engineer` (silver + gold) and `data_analyst` (gold only), created in the UI. Free Edition accepts them in UC grants and in `is_account_group_member()`.
- [x] **Grants as code:** `src/queries/access_grants.sql`, run by job task `access_process` (SQL file task, `depends_on: gold_views + add_comments`, `run_if: ALL_DONE`). In tst/prd it runs as the service principal, so nobody grants by hand. Verified: the user reads tst/prd Silver and Gold through `data_engineer`.
  ```sql
  USE CATALOG IDENTIFIER(:catalog);
  GRANT USE CATALOG ON CATALOG IDENTIFIER(:catalog) TO `data_engineer`;   -- + data_analyst
  GRANT USE SCHEMA, SELECT ON SCHEMA silver TO `data_engineer`;
  GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `data_engineer`;             -- + data_analyst
  ```
- [x] One-time bootstrap by the catalog owner: `GRANT MANAGE ON CATALOG tst_healthcare / prd_healthcare TO <service principal>`.
- [x] Volume privileges (dev, manual): `data_engineer` has `USE SCHEMA` on `raw` + `READ VOLUME, WRITE VOLUME` on `raw.landing`; the analyst grant was revoked (analysts work from Gold).
- [x] Row filter + column mask on a scratch table `gold.patient_pii_demo` (dev only, kept as a sandbox, not in the repo): `county_filter(county, gender)` via `SET ROW FILTER … ON (county, gender)`; `ssn_mask(ssn, county, gender)` via `ALTER COLUMN ssn SET MASK … USING COLUMNS (county, gender)`.
- [x] Dynamic view vs row filter / column mask; ABAC policy syntax (studied, not built: governed tags need account admin).
- [x] Managed vs external (concept: no storage credentials on Free Edition, everything here is managed).
- [x] Lineage (Catalog Explorer tab, `system.access.table_lineage`) and system tables (`access.audit`, `billing.usage`, `lakeflow.job_run_timeline`, `query.history`).

Lessons learned (Phase 6):
- Reading a table needs **every gate**: `USE CATALOG` + `USE SCHEMA` + `SELECT`. `SELECT ON SCHEMA` covers current **and future** tables. The same goes for volumes: `READ VOLUME` does nothing without `USE SCHEMA`.
- Unity Catalog privilege names: `USE CATALOG` / `USE SCHEMA` (not Hive's `USAGE`), plain `SELECT` (not `SELECT SCHEMA`). `GRANT … TO`, `REVOKE … FROM`; no `DENY` for table privileges.
- **`ALL PRIVILEGES` does not include `MANAGE`.** Granting needs ownership or `MANAGE`; the service principal owned the tables but not the catalog/schemas, so it couldn't grant on them until it got `MANAGE`.
- `IDENTIFIER(:catalog)` works in `GRANT … ON CATALOG`; an expression inside it (`:catalog || '.gold'`) is a syntax error. Use `USE CATALOG IDENTIFIER(:catalog)` and bare schema names.
- Parameter markers get values only from a job, dashboard, API call or the editor's parameter box. Run by hand without a value: `PARSE_EMPTY_STATEMENT`.
- A row filter must combine **who** with **the row's value** (`is_account_group_member('x') OR county = …`); a body that ignores the column hides all or nothing. Filters and masks apply to the **owner too**.
- One row filter per table, one mask per column. Mask: first parameter = the masked column, the rest come from `USING COLUMNS`; it returns the column's type. The **filter runs before the mask**, so test them together per group (as an engineer, the mask's reveal branch was unreachable).
- `is_account_group_member()` = account groups; `is_member()` = workspace-local groups.
- Dynamic view: logic in the view, users need `SELECT` on the view **and none on the base table**, or they bypass it. Row filters / masks protect every query path.
- ABAC: governed tags + `CREATE POLICY … ON CATALOG|SCHEMA … ROW FILTER|COLUMN MASK fn TO … EXCEPT … FOR TABLES [WHEN has_tag_value(…)] MATCH COLUMNS has_tag(…) AS a [ON COLUMN a] USING COLUMNS (…)`. `ON COLUMN` is for masks only; `WHEN` = table tags, `MATCH COLUMNS` = column tags (not inherited). Policies grant nothing; conflicting policies block access. Put the pipeline's run-as identity in `EXCEPT`, or MVs get built from masked data.
- `information_schema` = what is now; `system.access.audit` = who did what, when; lineage = what feeds what; `billing.usage` = cost; `lakeflow.*` = job/pipeline runs. In lineage queries, `DISTINCT` with `event_time` is still one row per run; filter audit on `event_date` (partition column).

### Phase 7: Performance
- [ ] Liquid clustering vs partitioning + Z-order vs `CLUSTER BY AUTO` on a copy of the largest fact table; compare query timings.
- [ ] `spark.sql.shuffle.partitions`, broadcast joins, `EXPLAIN`, query profile.
- [ ] Data skew and salting (conceptual: the exam's AQE skew question).

### Phase 8: Bundles and CI/CD

| Git branch | Bundle target | Catalog | Mode | Status |
|---|---|---|---|---|
| `dev` | `dev` | `dev_healthcare` | development | ✅ deployed |
| `tst` | `tst` | `tst_healthcare` | production | ✅ deployed by CD on merge (+ smoke run) |
| `prd` | `prd` | `prd_healthcare` | production | ✅ deployed by CD on merge, after Environment approval |

Quick reference with diagram: **`docs/CICD_REFERENCE.md`**.

Done (Dec 15):
- [x] `databricks bundle generate job --existing-job-id …` (run it from the **bundle root**, where `databricks.yml` lives).
- [x] Cleaned the YAML: removed `git_source` / `parent_path`; relative `notebook_path: ../src/...`.
- [x] `databricks bundle deployment bind bronze_ingestion_csv 771401957786959`: same job ID and run history, now UI-locked.
- [x] Bundle variable `catalog` (default `dev_healthcare`, tst override `tst_healthcare`), used as `${var.catalog}`.
- [x] `tst` target: `mode: production` + explicit `workspace.root_path`.
- [x] tst data set up by rerunning `02`, `11`, `12` with `catalog = tst_healthcare`.
- [x] Tags in layers: `presets.tags.environment` per target; `workload: etl`, `layer: bronze` in the job YAML.

Lessons learned:
- `${...}` is resolved by the **bundle CLI at deploy time**; `{{...}}` by the **Jobs service at run time**.
- Variable priority: `--var` → `BUNDLE_VAR_<name>` → target override → `default`. **Lookup** variables resolve IDs by name (warehouse, query, cluster…).
- **Development mode:** `[dev <user>]` prefix + `dev: <user>` tag; pauses triggers unless `pause_status` is set explicitly; deploying from the workspace uses **source-linked deployment** (the job runs the live Git folder files, nothing copied).
- **Production mode:** no prefix; files **copied** to `root_path/files` (a fixed snapshot); needs `workspace.root_path`.
- `tags` on a target must sit under `presets:` (`targets.<t>.tags` is an unknown field).
- **There is one source:** `deploy -t <target>` reads whatever is in the folder you run it from. tst currently gets whatever is in your Git folder, so CI/CD must deploy tst/prd from their own branches.

Done (Dec 16–20):
- [x] Service principal `sp-job-execute` with an OAuth M2M secret (90 days) in GitHub secrets `DATABRICKS_HOST` / `CLIENT_ID` / `CLIENT_SECRET`.
- [x] tst/prd: fixed `root_path` in the service principal's home, `run_as` the service principal, top-level `permissions`, `trigger_status` variable.
- [x] `ci.yml`: `validate` (bundle validate against the PR's target branch) + `branch-policy` (allowed source branches); `permissions: contents: read`.
- [x] `cd.yml`: on push to `tst` / `prd`: validate → deploy (→ smoke run in tst); `concurrency`; `environment:` approval gate for prd.
- [x] Rulesets: `dev` (PR required, squash or merge, required checks, CodeQL code scanning) and `tst-prd` (PR required, merge commit only, branch up to date). Negative tests: direct push rejected; wrong source branch fails `branch-policy`.
- [x] Branching: `feature/*`, `bugfix/*` from dev; `hotfix/*` from prd, merged back to tst and dev.
- [x] prd data set up (chunk 1); `GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG prd_healthcare` to the user.

Lessons learned (Dec 16–20):
- The job creator becomes its owner; only an admin can change the owner. Fixed with `databricks permissions set` (replaces the list: exactly one `IS_OWNER`) rather than `update` (merges).
- Owning a catalog doesn't grant `SELECT` on tables owned by someone else; workspace admin ≠ data access.
- A ruleset target is one pattern per branch (`tst, prd` in one field matched nothing).
- An Environment reviewer must be **saved**, and admin bypass turned off, or prd deploys without approval.
- GH007: commits must use the GitHub noreply email (or turn off "block command line pushes"). Databricks Git folder commits take the author email from the Databricks login.

Done (Dec 22–23):
- [x] Pipelines in the bundle two ways: Silver by `bundle generate pipeline` + `deployment bind`; Gold the same after a UI rebuild. Promoted dev → tst → prd (#21, #22, #23); tst/prd pipelines created and run by the service principal.
- [x] Environment-specific pipeline names `healthcare_<layer>_${bundle.target}`.

Lessons learned (Dec 22–23):
- **Pipeline names must be unique in a workspace** (job names don't): tst and prd in one workspace both wanted `healthcare_silver` → 409 on the prd deploy. A deploy is **not atomic**: the job was updated, the pipeline failed.
- Renaming a bound resource updates it in place (the bundle tracks it by ID).
- Substitutions are `${...}`; `$(...)` is plain text to the bundle (shell syntax), so it deployed a pipeline literally named `healthcare_silver_$(bundle.target)`.
- `bundle generate` copies **resolved** values (e.g. `catalog: dev_healthcare` in the event log); replace every environment-specific value with a variable. When you move a file, search `resources/*.yml` for its old path.
- **UI edits to a bundle-managed resource are drift:** the next deploy restores the YAML (the Silver schema got switched to `gold` in the UI; a dev deploy fixed it). Bind once per resource; to keep a UI change, copy its YAML back into the file.
- **A pipeline's first run fixes where its tables live.** The Gold pipeline first ran with the default catalog, so its event log landed in `workspace.default`; later runs failed with "Can not move tables across catalogs". Set catalog, schema and event log before the first run (or create the pipeline from YAML).

Next session (CI/CD):
- [ ] Hotfix drill (`hotfix/*` from prd → PR to prd, tst, dev).
- [ ] Untick "require branch up to date" in the `tst-prd` ruleset (tst's merge commits never return to dev, so every promotion PR shows "out of date").
- [ ] Clean up: the old August pipeline, the home-folder `healthcare_silver/tests` folder.
- [ ] ruff + pytest as a required `test` check; pin `databricks/setup-cli`; `paths:` filter; newline at the end of `cd.yml`.
- [ ] Optional: replace the hardcoded `warehouse_id` with a lookup variable. Rotate the service principal secret before it expires (~March 2027).

---

## 6. Exam outline (August 2026) and where each section is practised

| Section | Weight | Phases |
|---|---|---|
| 1. Databricks Intelligence Platform | 6% | All (compute types, Delta, Unity Catalog) |
| 2. Data Ingestion and Loading | 21% | 1, 4 |
| 3. Data Transformation and Modeling | 22% | 2, 3 |
| 4. Working with Lakeflow Jobs | 16% | 5 |
| 5. Implementing CI/CD | 10% | 8 |
| 6. Troubleshooting, Monitoring, Optimization | 10% | 5, 7 |
| 7. Governance and Security | 15% | 6 |

Topics not naturally covered by the project. Study these from the docs:
- [ ] Lakeflow Connect managed connectors, JDBC/REST ingestion.
- [ ] Spark UI: skew, shuffle, spill (serverless shows a query profile instead).
- [ ] Cluster startup failures, library conflicts, out-of-memory errors.
- [x] ABAC policies (syntax, Dec 23). [ ] `DENY` policies (Beta).
- [ ] Compute types and cost models: all-purpose, job, serverless, SQL warehouse.

---

### Backlog
- [ ] **P1 orchestrator job** `healthcare_e2e`: Run Job task → `bronze_ingestion_csv` (Bronze only), then Silver pipeline → Gold pipeline → `gold_views` → `access_process`. Move the file arrival trigger to it; drop `force_run` / `force_requested` afterwards (a condition can't cross job boundaries; the pipelines are NO_OP when nothing changed).
- [ ] Volume grants in `access_grants.sql` (`raw.landing` for `data_engineer`), so tst/prd match dev.
- [ ] Delete reconciliation (Phase 2 later), unknown-member keys and the churn aggregate (Phase 3 later).

Study topics (concepts, no build):
- [ ] Data modeling methodologies: Kimball (star/snowflake), Inmon, Data Vault, One Big Table; SCD types 0/1/2/3/6; why SCD2 dims carry `valid_from` / `valid_to` / `is_current`.
- [ ] Fact types (transaction, periodic snapshot, accumulating snapshot, factless) and how each is handled in Bronze, Silver and Gold; corrections; late-arriving facts and dimensions.
- [ ] Gold build methods: materialized view, regular table (CTAS / `CREATE OR REPLACE` / MERGE), streaming table, AUTO CDC FROM SNAPSHOT (table vs function source), view.
- [ ] AUTO CDC flows: key-based (`sequence_by`, SCD1/SCD2, `apply_as_deletes`, tracked columns) vs from snapshot (periodic vs historical, inferred deletes); consuming the change data feed.

---

### Exam prep notes (mock tests, Dec 23)
Practice quizzes: 25/32, then 9/10 on Auto Loader + JSON. Weak spots to revise:
- **Auto Loader defaults:** JSON/CSV/XML columns are inferred as STRING (`schemaHints` / `inferColumnTypes`). No schema given → `addNewColumns` (fail → evolve → restart); schema given → `none`; `rescue` never fails; `failOnNewColumns`. Reader: `cloudFiles.schemaLocation`; writer: `checkpointLocation` (pipelines manage both). Millions of files → file notifications / managed file events. SQL: `STREAMING TABLE … FROM STREAM read_files(…)`.
- **Triggers:** `availableNow` (backlog in many batches, then stop); `once` deprecated; `processingTime`; `continuous` is experimental and not for Auto Loader. Serverless supports `availableNow` only. "Continuous" also means a pipeline setting and a job trigger type.
- **Semi-structured:** `.` for STRUCT, `:` for JSON STRING and VARIANT, `::` to cast, `[0]` is 0-based, a missing path → NULL. `from_json(col, schema)` → STRUCT; `parse_json` / `try_parse_json` → VARIANT; `to_json` goes back to text; `explode` makes rows, `flatten` doesn't. VARIANT = flexible + fast (binary, shredded); STRUCT = stable schema; STRING = re-parsed on every query.
- **Performance:** liquid clustering replaces partitioning and ZORDER (keys change without a rewrite, max 4); stats on the first 32 columns; AQE coalesces partitions, switches to broadcast, splits skew. Query profile: CPU ≈ task time → compute-bound; CPU ≪ task time → waiting on I/O, shuffle or spill; task time ≈ wall-clock → no parallelism.

---

## 7. Errors in the reference topic guide (don't copy these)

1. **SCD2 `upsert_scd2_dimension` is broken:** it inserts rows without SCD columns and duplicates versions on every run.
2. **Point-in-time query** misses current rows, whose `end_date` is NULL; use `COALESCE(end_date, '9999-12-31')`.
3. **`monotonically_increasing_id()`** is not a stable surrogate key.
4. **Row filter syntax is wrong:** the function receives only the `ON (...)` columns; check identity inside the function.
5. **Liquid clustering still needs `OPTIMIZE`** unless predictive optimization runs it. It can't be combined with partitioning or Z-order.
6. **Not on serverless:** RDDs, `sparkContext`, `bucketBy` (not for Delta).
7. **Auto Loader checkpoints** belong in a Volume, not on DBFS paths.
8. **A materialized view refresh** is scheduled with `SCHEDULE` / `REFRESH`, not with a table property.
9. **Only PK/FK constraints are informational.** `NOT NULL` and `CHECK` are enforced.
10. **The naming is outdated:** DLT → Lakeflow (Spark) Declarative Pipelines; Workflows → Lakeflow Jobs; Repos → Git folders; DABs → Declarative Automation Bundles; `APPLY CHANGES` → `AUTO CDC`.

---

## 8. Spec items deliberately skipped
- `ops` / control schema, run-log tables, metadata-driven config **tables**. (The SDP Silver tables use a config dict in code, reviewed through PRs; no control tables.)
- Deliberate dirty data (injected duplicates, mixed date formats, null keys) and late-arriving claims. The source already has real duplicates and mixed date and timestamp formats.
- **Currency normalization:** the data is USD only. Add a simulated second currency later only if wanted.

## 9. Free Edition constraints
- Serverless only: no cluster configuration and limited Spark confs.
- No external locations, so external tables are conceptual only.
- One workspace, so dev/tst/prd are separated by catalog.
