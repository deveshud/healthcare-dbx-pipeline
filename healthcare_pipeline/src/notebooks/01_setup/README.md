# Data chunking and ingestion strategy

This document explains how the Synthea source data is split into four chunks, what each chunk contains, and how the chunks flow through Bronze, Silver and Gold.

Notebooks: `healthcare_pipeline/src/notebooks/01_setup/`
- `10_chunking_analysis`: profiling of the source files
- `11_data_chunking`: builds the chunks in `raw.staging`
- `12_release_chunk`: copies one chunk into `raw.landing` (a "data drop")

---

## 1. Why chunk at all

The Kaggle download is one static set of CSV files. A real pipeline receives data **over time**, sometimes **from different systems in different formats**, and records **change** between deliveries. Chunking recreates that, so there is new data for every future refresh:

- chunk 1 is the initial (history) load;
- chunks 2, 3 and 4 are later refreshes;
- chunk 3 arrives as JSON and chunk 4 as XML, as if new source systems were onboarded.

---

## 2. Chunk dates

The cut dates are the 40 / 60 / 80 % percentiles of `encounters.START`, rounded to the first of the month.

```mermaid
flowchart LR
    A(["1913-03-27<br/>first encounter"]) --> C1["<b>Chunk 1</b><br/>CSV<br/>history"]
    C1 --> B1(["2011-10-01"])
    B1 --> C2["<b>Chunk 2</b><br/>CSV<br/>refresh 1"]
    C2 --> B2(["2015-11-01"])
    B2 --> C3["<b>Chunk 3</b><br/>JSON<br/>refresh 2"]
    C3 --> B3(["2019-07-01"])
    B3 --> C4["<b>Chunk 4</b><br/>XML<br/>refresh 3"]
    C4 --> E(["2022-10-20<br/>last encounter"])
```

| Chunk | Encounters starting | Format | Staging folder | Dimension `SNAPSHOT_DATE` |
|---|---|---|---|---|
| 1 | before 2011-10-01 | CSV  | `chunk_1_csv/`  | 2011-10-01 |
| 2 | 2011-10-01 to 2015-11-01 | CSV  | `chunk_2_csv/`  | 2015-11-01 |
| 3 | 2015-11-01 to 2019-07-01 | JSON | `chunk_3_json/` | 2019-07-01 |
| 4 | from 2019-07-01 | XML  | `chunk_4_xml/`  | 2022-11-01 |

Start dates are inclusive and end dates exclusive.

---

## 3. How rows are assigned to a chunk

| File type | Files | Rule |
|---|---|---|
| Anchor | `encounters` | Chunk decided by `START` |
| Linked events | `allergies, careplans, conditions, devices, imaging_studies, immunizations, medications, observations, procedures, supplies` | Same chunk as their encounter (`ENCOUNTER` column) |
| Billing | `claims, claims_transactions` | Same chunk as their encounter (`APPOINTMENTID` = `encounters.Id`) |
| No encounter link | `payer_transitions`, and about 32 K `observations` with an empty `ENCOUNTER` | Chunk decided by their own date (`START_DATE` / `DATE`) |
| Dimensions | `patients, providers, organizations, payers` | **Full snapshot in every chunk**, as of the chunk's end date, with a `SNAPSHOT_DATE` column |

Each event row appears in **exactly one** chunk. Dimension rows appear in **every** chunk.

---

## 4. What each chunk contains (row counts)

### Events and billing (each row in exactly one chunk)

| File | Chunk 1 | Chunk 2 | Chunk 3 | Chunk 4 | Total |
|---|---:|---:|---:|---:|---:|
| encounters | 27,612 | 13,733 | 13,826 | 13,950 | 69,121 |
| claims | 65,057 | 23,338 | 24,790 | 25,517 | 138,702 |
| claims_transactions | 303,319 | 157,972 | 181,562 | 188,424 | 831,277 |
| observations | 130,020 | 172,222 | 219,270 | 217,914 | 739,426 |
| procedures | 20,116 | 27,904 | 33,954 | 33,292 | 115,266 |
| medications | 37,445 | 9,605 | 10,964 | 11,567 | 69,581 |
| conditions | 21,995 | 7,050 | 7,039 | 7,511 | 43,595 |
| imaging_studies | 66,429 | 2,677 | 18,858 | 89 | 88,053 |
| immunizations | 1,604 | 4,444 | 5,268 | 6,049 | 17,365 |
| careplans | 1,692 | 921 | 759 | 902 | 4,274 |
| allergies | 632 | 85 | 81 | 33 | 831 |
| devices | 412 | 62 | 45 | 68 | 587 |
| supplies | 0 | 0 | 0 | 1,383 | 1,383 |
| payer_transitions | 39,110 | 3,939 | 3,626 | 3,338 | 50,013 |

### Dimensions (full snapshot per chunk)

| File | Chunk 1 | Chunk 2 | Chunk 3 | Chunk 4 |
|---|---:|---:|---:|---:|
| patients | 1,055 | 1,112 | 1,152 | 1,183 |
| providers | 837 | 837 | 837 | 837 |
| organizations | 837 | 837 | 837 | 837 |
| payers | 10 | 10 | 10 | 10 |

---

## 5. What changes between chunks

| Table | Change from one chunk to the next | Why it matters |
|---|---|---|
| patients | **New patients** appear once they are born (1,055 → 1,183). `DEATHDATE` is filled in once a death has happened (121 deaths known in chunk 1, 183 in chunk 4). | Real changes for SCD Type 2 in Gold: a patient gets a new version when the death date appears. |
| providers, organizations, payers | No changes. The same rows are delivered in every chunk. | Tests that the SCD logic does **not** create new versions when nothing changed. |
| all event files | Only new events for the next period. | Incremental loading: each refresh appends new facts. |
| supplies | First appears in chunk 4 (the data starts in 2020). | A new table arrives in a later refresh. |
| imaging_studies | Mostly in chunk 1, only 89 rows in chunk 4. | Uneven distribution is normal; don't assume each chunk is similar. |

Also note:
- **File format changes.** The same entities arrive as CSV (chunks 1–2), JSON (chunk 3) and XML (chunk 4). Values are unchanged; only the file format differs.
- **JSON leaves out null fields.** A record in chunk 3 simply has no key for an empty column.
- **XML layout.** One `<record>` element per row, inside a root element named after the file (for example `<encounters>`).

---

## 6. Folder layout

```
<catalog>.raw.source    /<file>.csv                     untouched Kaggle copy (18 files)
<catalog>.raw.staging   /chunk_<n>_<format>/<file>/     all four chunks, built once by 11_data_chunking
<catalog>.raw.landing   /chunk_<n>_<format>/<file>/     chunks released so far, the only place ingestion reads
```

Each `<file>` folder holds a single Spark part file (for example `part-00000-....csv`).

---

## 7. Ingestion strategy

### Order: build end-to-end on chunk 1, then refresh

1. **Release chunk 1** and build the whole flow on it: Bronze → Silver → Gold.
2. **Release chunk 2** (same CSV format) and rerun the same pipeline unchanged. Check that only new data is processed and that patients get new SCD2 versions.
3. **Release chunk 3** (JSON). Add a JSON Bronze loader, add it to the Silver union, rerun.
4. **Release chunk 4** (XML). Add an XML Bronze loader, add it to the Silver union, rerun. `supplies` appears for the first time.

Each release tests something new: chunk 2 tests incremental reruns, chunks 3 and 4 test onboarding a new source format.

### Same entity, different formats: one Bronze table per format, one Silver table per entity

Bronze stays **shaped like its source**: one table per entity **per format**. CSV chunks 1 and 2 share a table because they come from the same CSV feed. Silver **unions** the formats into one clean table per entity.

```mermaid
flowchart LR
    subgraph RAW["raw.landing (files)"]
        L1["chunk_1_csv/encounters"]
        L2["chunk_2_csv/encounters"]
        L3["chunk_3_json/encounters"]
        L4["chunk_4_xml/encounters"]
    end

    subgraph BRONZE["bronze (one table per format, all STRING + audit columns)"]
        B1["encounters_csv"]
        B3["encounters_json"]
        B4["encounters_xml"]
    end

    subgraph SILVER["silver (one table per entity)"]
        S["encounters<br/>union, typed, deduplicated"]
    end

    subgraph GOLD["gold (star schema)"]
        F["fact_encounter"]
        D["dim_patient (SCD2)"]
        A["aggregates"]
    end

    L1 -- "COPY INTO" --> B1
    L2 -- "COPY INTO (new files only)" --> B1
    L3 -- "Auto Loader" --> B3
    L4 -- "spark.read xml" --> B4
    B1 --> S
    B3 --> S
    B4 --> S
    S --> F
    S --> D
    F --> A
    D --> A
```

Why not a single Bronze table for all three formats:
- **Different loaders track progress differently.** COPY INTO remembers loaded files in the table; Auto Loader keeps a checkpoint; a plain `spark.read` remembers nothing. Mixing them in one table makes reruns and resets hard to reason about.
- **The shapes differ.** JSON leaves out null fields, XML infers its own structure, and both can add columns such as `_rescued_data`.
- **Debugging.** If a load goes wrong, you can inspect, reload or drop one source without touching the others.
- **Ownership.** If a source is later loaded by a declarative pipeline, the pipeline owns that table, and no other process may write to it.

Silver is where the formats meet: column names are aligned, types are cast, duplicates are removed, and a source column records where each row came from.

### Bronze tables per file

| File | Chunks 1–2 (CSV) | Chunk 3 (JSON) | Chunk 4 (XML) |
|---|---|---|---|
| every file | `bronze.<file>_csv` | `bronze.<file>_json` | `bronze.<file>_xml` |

For example, `encounters` ends up as `bronze.encounters_csv`, `bronze.encounters_json` and `bronze.encounters_xml`, feeding `silver.encounters`.

### One refresh, step by step

```mermaid
flowchart TD
    R["Release chunk N<br/>(12_release_chunk)"] --> B["Bronze loaders<br/>pick up only the new files"]
    B --> S["Silver<br/>process only new Bronze rows,<br/>MERGE on keys"]
    S --> G["Gold<br/>facts appended, dimensions SCD2,<br/>aggregates refreshed"]
    G --> V["Check row counts<br/>against section 4"]
```
