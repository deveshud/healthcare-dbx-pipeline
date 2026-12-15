# Healthcare Lakehouse: Learning Plan

**Goal:** learn Databricks hands-on and pass the **Databricks Certified Data Engineer Associate** exam (exam guide dated August 2026).
The VStone project spec (`ref_documents/`) is a **guide, not a rulebook**. Where it adds complexity without teaching anything, we skip it.

**Working rules**
- Development and testing happen in the **Databricks Free Edition UI** (serverless only). Code is committed from the Databricks Git folder.
- **Ideas first, then code.** Each step starts with the design discussion.
- **Keep it simple.** No control tables, frameworks or extras unless a later step actually depends on them.
- Claude reviews the repo for gaps; it does not write the learning parts.

---

## 1. Current state (Dec 15, 2026)

| Item | Status |
|---|---|
| GitHub repo `deveshud/healthcare-dbx-pipeline`, branches `dev`, `tst`, `prd` | ✅ |
| Databricks Git folder `/Workspace/Repos/<you>/healthcare-dbx-pipeline` | ✅ |
| Bundle `healthcare_pipeline/databricks.yml`: `catalog` variable, `dev` + `tst` targets, environment tags | ✅ Dec 15 |
| Catalogs `dev_healthcare`, `tst_healthcare`, `prd_healthcare` | ✅ |
| Schemas `raw`, `bronze`, `silver`, `gold` in each catalog | ✅ |
| Volumes `raw.source`, `raw.staging`, `raw.landing` (+ `raw.checkpoint` in the setup notebook) | ✅ |
| Kaggle data in `raw.source` (18 CSVs) | ✅ dev + tst (`02_dbx_raw_data_load` now has a `catalog` widget) |
| Chunks built in `raw.staging` | ✅ dev + tst (identical file sizes) |
| Chunks released to `raw.landing/` | ✅ dev: chunks 1 + 2; tst: chunk 1 |
| Bronze CSV tables (COPY INTO) | ✅ dev: chunks 1 + 2 (Dec 14); tst: chunk 1 (Dec 15, counts match dev chunk 1) |
| Lakeflow Job `bronze_ingestion_csv`, bundle-managed | ✅ dev job `771401957786959` (bound), tst job `216510830747324` (deployed) |
| Silver / Gold | ⏳ |
| CI/CD (GitHub Actions) | ⏳ **next session** (see Phase 8) |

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
| Gold | **Declarative pipeline** (Lakeflow) | Streaming tables, materialized views, expectations, AUTO CDC |

Key concepts to understand along the way:
- Lakeflow Connect **standard** connectors (files: COPY INTO, Auto Loader, `read_files`) vs **managed** connectors (SaaS and databases).
- A table **written by a stream** is not the same as a **streaming table**. A streaming table is a pipeline-owned object.
- A pipeline can only read a normal table as a stream if that table is **append-only**.

---

## 5. Build phases and what each one teaches

### Phase 1: Bronze (chunk 1)
- [x] COPY INTO for the 18 CSV folders: one statement per file, then a loop over a list of file names (`02_bronze/03_copy_into`, schemaless tables + `mergeSchema`).
- [x] Audit columns from `_metadata.file_path` and `current_timestamp()` (not `input_file_name()`, which Unity Catalog doesn't support).
- [ ] Table and column comments.
- [x] Rerun and confirm 0 rows loaded the second time (idempotency). Job reruns load 0 rows and create no new table versions.
- [ ] Compare with CTAS + `read_files()`, which has no file tracking.

### Phase 2: Silver (chunk 1)
- [ ] Cast types (`try_cast`, `to_date`, `to_timestamp`), trim, standardize column names to snake_case.
- [ ] Deduplicate: `dropDuplicates`, `ROW_NUMBER()` window, `QUALIFY`. Use a row hash for files without a key.
- [ ] Rows that fail rules go to a quarantine table.
- [ ] Python UDF vs Pandas UDF vs built-in functions (header standardization).
- [ ] MERGE INTO for upserts.
- [ ] Delta: `DESCRIBE HISTORY`, time travel, `RESTORE`, `VACUUM`, Change Data Feed.
- [ ] `NOT NULL` / `CHECK` constraints (enforced) vs PK/FK constraints (informational only).

### Phase 3: Gold (chunk 1)
- [ ] Star schema: `fact_encounter`, `fact_claim_line`, `dim_patient`, `dim_provider`, `dim_organization`, `dim_payer`, `dim_date`.
- [ ] SCD2 dimensions. Because the dimensions arrive as **snapshots**, the natural fit is **AUTO CDC FROM SNAPSHOT** in a declarative pipeline. Also build one dimension with a hand-written MERGE to compare.
- [ ] Surrogate keys: IDENTITY column vs hash key (and why not `monotonically_increasing_id`).
- [ ] Point-in-time join from facts to the SCD2 dimensions.
- [ ] Gold objects: one of each type (table, streaming table, materialized view, view).
- [ ] Aggregates: top 10 patients by cost, monthly cost trend, cost by payer and county, 30-day readmissions (window functions), churn (no encounter in 6 months).

### Phase 4: Refreshes (chunks 2, 3, 4)
- [ ] Chunk 2: rerun everything and verify incremental behaviour and new SCD2 versions. *(Bronze done Dec 14: e.g. encounters 27,612 + 13,733; Silver/Gold pending.)*
- [ ] Chunk 3: Auto Loader JSON → `_json` Bronze tables → add to the Silver union.
- [ ] Chunk 4: XML → `_xml` Bronze tables → add to the Silver union. New table: `supplies`.

### Phase 5: Orchestration (Lakeflow Jobs)

**Job `bronze_ingestion_csv`** (defined in `resources/bronze_ingestion_csv.job.yml`):
- Tasks: `copy_into` (notebook) → `has_new_data` (If/else: `{{tasks.copy_into.values.total_inserted_rows}} > 0`) → `validate_counts` (SQL **file** task `src/notebooks/02_bronze/bronze_ingestion_validation.sql`, true branch only).
- Job parameters `catalog` (= `${var.catalog}`) and `schema`; file arrival trigger on `/Volumes/${var.catalog}/raw/landing/` (paused).
- Dev job `771401957786959` (bound from the UI job); tst job `216510830747324` (created by the first `deploy -t tst`).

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

Open items:
- [ ] `copy_into` timeout to 1800 s and warning to 600 s **in the YAML** (still 600/300).
- [ ] Notification email (`devesh.uddj@` may be a typo).
- [ ] Optional: a `nightly` wrapper job (Run Job task + schedule).

Later:
- [ ] Job: release → Bronze → Silver → Gold pipeline, with task dependencies.
- [ ] Task types: pipeline; a For each task over the file list; table update trigger for Silver.

### Phase 6: Governance (Unity Catalog)
- [ ] Groups, `GRANT` / `REVOKE` on catalog, schema and table; Volume privileges.
- [ ] Row filter on `COUNTY`; column masks on SSN, names and addresses (`is_account_group_member`).
- [ ] Dynamic view vs row filter / column mask.
- [ ] Managed vs external tables (conceptual on Free Edition), `SET MANAGED` / `UNSET MANAGED`.
- [ ] Lineage, system tables (`system.billing.usage`, `system.access.audit`).

### Phase 7: Performance
- [ ] Liquid clustering vs partitioning + Z-order vs `CLUSTER BY AUTO` on a copy of the largest fact table; compare query timings.
- [ ] `spark.sql.shuffle.partitions`, broadcast joins, `EXPLAIN`, query profile.
- [ ] Data skew and salting (conceptual: the exam's AQE skew question).

### Phase 8: Bundles and CI/CD

| Git branch | Bundle target | Catalog | Mode | Status |
|---|---|---|---|---|
| `dev` | `dev` | `dev_healthcare` | development | ✅ deployed |
| `tst` | `tst` | `tst_healthcare` | production | ✅ deployed (manually, from the Git folder) |
| `prd` | `prd` | `prd_healthcare` | production | ⏳ |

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

Next session:
- [ ] Design: feature → PR → `dev` → PR → `tst` → PR → `prd`; validate on PR, deploy on merge.
- [ ] `prd` target + prd data (same setup notebooks with `catalog = prd_healthcare`).
- [ ] GitHub Actions: `ci.yml` (`bundle validate` on PR) and `cd.yml` (deploy `tst` / `prd` on merge to that branch).
- [ ] Auth: a PAT in GitHub secrets; service principal later. Required reviewer on `prd`.
- [ ] Branch protection on `dev`, `tst` and `prd` (no direct pushes; the last commits went straight to `dev`).
- [ ] Optional: replace the hardcoded `warehouse_id` with a lookup variable.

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
- [ ] ABAC policies, `DENY`.
- [ ] Compute types and cost models: all-purpose, job, serverless, SQL warehouse.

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
- `ops` / control schema, run-log tables, metadata-driven config tables.
- Deliberate dirty data (injected duplicates, mixed date formats, null keys) and late-arriving claims. The source already has real duplicates and mixed date and timestamp formats.
- **Currency normalization:** the data is USD only. Add a simulated second currency later only if wanted.

## 9. Free Edition constraints
- Serverless only: no cluster configuration and limited Spark confs.
- No external locations, so external tables are conceptual only.
- One workspace, so dev/tst/prd are separated by catalog.
