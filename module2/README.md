# Module 2: Workflow orchestration with Kestra

This is my work for Module 2 of the [DataTalksClub Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp).

In Module 1 I loaded taxi data by running `ingest.py` by hand. That's fine once, but real pipelines
need to run every month, for any month, with logs and retries, and without anyone typing commands.
That's the job of an **orchestrator**. In this module I use [Kestra](https://kestra.io) to run the
same kind of load as a flow: pick a year and a month, click Execute, and Kestra does the rest.

> **Status:** the local Postgres part is done. The GCP part (Cloud Storage + BigQuery) is next.

## The big picture

```mermaid
flowchart LR
    GH[("GitHub releases<br/>yellow_tripdata_YYYY-MM.csv.gz")]

    subgraph m2["module2 compose"]
        K["Kestra<br/>localhost:8090"]
        KDB[("kestra_postgres<br/>(Kestra's own metadata)")]
    end

    subgraph m1["module1 compose"]
        PG[("pgdatabase<br/>ny_taxi")]
        ADM["pgAdmin<br/>localhost:8080"]
    end

    GH -->|"download"| K
    K -->|"COPY + merge"| PG
    K --- KDB
    ADM --> PG
```

Kestra runs in its own Compose project, but it also joins Module 1's Docker network
(`module1_default`), so flows reach the taxi database as `pgdatabase:5432`, the same way pgAdmin does.

## What's in this folder

| File | Why it exists |
|---|---|
| `docker-compose.yaml` | Starts Kestra and the small Postgres that stores Kestra's own state |
| `flows/01_hello_world.yaml` | My first flow: inputs, tasks and passing outputs between tasks |
| `flows/02_postgres_taxi.yaml` | The real pipeline: one month of taxi data into Postgres, safe to re-run |
| `flows/03_postgres_taxi_scheduled.yaml` | Same pipeline, but the month comes from a monthly schedule, so it can run by itself and backfill history |
| `.env.example` | Kestra login and database password to fill in. The real `.env` stays on my machine |
| `images/` | Screenshots of runs |

## How to run it

```bash
# 1. Module 1's Postgres must be running first (Kestra joins its network)
cd module1 && docker compose up -d

# 2. Start Kestra
cd ../module2
cp .env.example .env      # set KESTRA_PASSWORD (8+ chars, 1 uppercase, 1 number) and KESTRA_DB_PASSWORD
docker compose up -d
```

Then open http://localhost:8090, log in, and:

1. **Namespaces → zoomcamp → KV Store**: add `POSTGRES_USER` and `POSTGRES_PASSWORD` (the values from `module1/.env`).
2. **Flows → Create**: paste a flow from `flows/`, then **Save** and **Execute**.

---

## The Postgres flow, task by task

```mermaid
flowchart LR
    D["download<br/>HTTP task"] --> E["extract<br/>gunzip"] --> C["create_tables<br/>IF NOT EXISTS"]
    C --> S["copy_to_staging<br/>COPY"] --> M["merge_into_final<br/>hash + ON CONFLICT"] --> P["purge_files"]
```

| Task | What it does |
|---|---|
| `download` | Kestra's built-in HTTP task fetches `yellow_tripdata_YYYY-MM.csv.gz` |
| `extract` | Unzips it to a plain CSV |
| `create_tables` | Creates the final table and a staging table if they don't exist, then empties staging |
| `copy_to_staging` | Bulk-loads the CSV with Postgres `COPY` (the same fast path I found in Module 1) |
| `merge_into_final` | Gives every row a fingerprint and inserts only rows the final table doesn't have yet |
| `purge_files` | Deletes the downloaded files from Kestra's storage so they don't pile up |

### The result

![Kestra Gantt view: all 6 tasks succeeded in 1m 37s](images/postgres_flow_gantt.png)

All 6 tasks green, 1 minute 37 seconds end to end. The CSV download and the `COPY` take about
30 seconds together. The merge step takes the most time, about a minute, because it hashes
1.37M rows and checks each one against the primary key.

| Check | Result |
|---|---|
| Rows in `yellow_tripdata` after the 1st run (2021-01) | **1,369,765** (matches the file) |
| Rows after running the same month a **2nd time** | **1,369,765** (no duplicates) |
| Distinct `unique_row_id` values | **1,369,765** |

---

## Schedules and backfills

Flow 03 has no inputs. The month comes from a schedule trigger instead:

```yaml
triggers:
  - id: monthly
    type: io.kestra.plugin.core.trigger.Schedule
    cron: "0 9 1 * *"        # 09:00 on the 1st of every month

variables:
  file: "yellow_tripdata_{{ (trigger.date ?? execution.startDate) | date('yyyy-MM') }}.csv"
```

A **backfill** tells Kestra "pretend this schedule was running since February 2021 and do the runs I
missed." I backfilled **Feb 1 → Apr 2, 2021**, and Kestra created one run per month on its own.

```mermaid
flowchart LR
    BF["Backfill<br/>2021-02-01 → 2021-04-02"] --> R1["run: 2021-02"] --> R2["run: 2021-03"] --> R3["run: 2021-04"]
    R1 & R2 & R3 --> PG[("yellow_tripdata")]
```

The flow has `concurrency: limit: 1`, so the runs go **one after another**. All of them share the same
staging table. Two runs at once would truncate each other's staging data halfway through the load.

| Month | Rows loaded |
|---|---|
| 2021-01 (from flow 02) | 1,369,765 |
| 2021-02 | 1,371,707 |
| 2021-03 | 1,925,152 |
| 2021-04 | 2,171,186 |
| **Total** | **6,837,810** (all `unique_row_id` values distinct) |

![One backfill run: all 6 tasks succeeded, merge step 4m 20s](images/backfill_run_gantt.png)

**Something I noticed:** the merge step took about 1 minute for January but **4m 20s** in this
backfill run. Each new month has more rows to hash, and `ON CONFLICT` checks every one against a
primary-key index that keeps growing (6.8M rows by the end). Download, unzip and `COPY` stayed fast
at about 20 seconds together. It's a good reminder that deduplication isn't free, and the reason
warehouses like BigQuery partition big tables by date.

---

## The ideas behind it

### 1. Script vs orchestrator

My Module 1 script knew *how* to load a file. Kestra adds everything around it: inputs instead of
hard-coded values, a log and a timeline for every run, retries, schedules, and a history of what
ran when. The flow is just YAML, so it lives in git like any other code.

### 2. Staging table + merge = safe re-runs

```mermaid
flowchart LR
    CSV["month CSV"] -->|"TRUNCATE + COPY"| STG[("staging<br/>this month only")]
    STG -->|"md5(row) as unique_row_id"| STG
    STG -->|"INSERT ... ON CONFLICT DO NOTHING"| FIN[("yellow_tripdata<br/>all months")]
```

In Module 1, I made re-runs safe by dropping and recreating the whole table. That breaks once the
table holds many months: reloading March would wipe January. So here every run loads into a
**staging** table first, then copies over only the rows that are new. Each row's ID is an md5 hash of
the columns that identify a trip (vendor, pickup/dropoff times and locations, fare, distance), and
`unique_row_id` is the primary key, so Postgres itself refuses duplicates.

> **Deeper:** this is an incremental, idempotent load. The same pattern (stage → dedupe → merge) is what I'll use for BigQuery later with `MERGE`.

### 3. Secrets live in Kestra, not in the flow

The flow reads `{{ kv('POSTGRES_USER') }}` and `{{ kv('POSTGRES_PASSWORD') }}` from Kestra's
KV Store. The YAML I commit has no passwords in it, the same idea as `.env` in Module 1.

---

## Problems I hit and how I fixed them

| Problem | Cause | Fix |
|---|---|---|
| `docker: command not found` in Ubuntu | Docker Desktop's WSL integration was off for my distro | Docker Desktop → Settings → Resources → WSL integration → enable Ubuntu |
| `Unable to find trigger` | I clicked **Execute** on the scheduled flow. Manual runs have no `trigger` | Fallback `trigger.date ?? execution.startDate`, and load history with **Backfill**, not Execute |
| Kestra login page kept looping | I changed `.env` while Kestra was running. Containers only read `.env` when they're created | `docker compose down -v && docker compose up -d` |
| `Unrecognized field "pluginDefaults"` | My Kestra version (2.0) doesn't accept that flow section | Put the connection settings on each Postgres task |
| `wget: not found` | The Kestra image doesn't ship `wget` | Use Kestra's built-in `http.Download` task, and only `gunzip` in the shell |
| `password authentication failed for user "root"`, with the right password | **A PostgreSQL installed on Windows also listens on port 5432.** `host.docker.internal:5432` reached that one, not my Docker database | Put Kestra on Module 1's Docker network and connect to `pgdatabase:5432` by service name |

The last one took the longest. The password was right the whole time; I was knocking on the wrong
door. Lesson: between containers, connect by **service name** on a shared network, not through the host.

## Next

- [x] Schedules and backfills
- [ ] GCP: KV Store settings, create the bucket and dataset from a flow
- [ ] CSV → Cloud Storage → BigQuery with `MERGE`
- [ ] Homework
