# Module 1: Docker + Postgres + loading real data

This is my work for Module 1 of the [DataTalksClub Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp).

The goal was simple on paper: take one month of New York yellow taxi trips (January 2021,
about 1.37 million rows) and get it into a Postgres database. The interesting part was doing it
the way it's done in real pipelines: everything in Docker, the data loaded in pieces, and a
script I can run as many times as I want without breaking anything.

## The big picture

```mermaid
flowchart LR
    CSV[("yellow_tripdata_2021-01.csv.gz<br/>1,369,765 trips")]

    subgraph net["Docker Compose network"]
        ING["ingest.py<br/>(taxi_ingest image)"]
        PG[("Postgres 17<br/>pgdatabase")]
        ADM["pgAdmin<br/>localhost:8080"]
    end

    VOL[("Docker volume<br/>ny_taxi_postgres_data")]

    CSV -->|"read 100k rows at a time"| ING
    ING -->|"INSERT"| PG
    ADM -->|"browse & query"| PG
    PG ---|"stores its files in"| VOL
```

Three containers, one network. The CSV comes in from my laptop, the script pushes it into
Postgres, and pgAdmin is just a nicer window into the database than the terminal. The volume at
the bottom is where Postgres actually keeps its data, so I can delete and recreate the containers
and the 1.37M rows are still there.

## What's in this folder

| File | Why it exists |
|---|---|
| `docker-compose.yaml` | Starts Postgres and pgAdmin together with one command |
| `ingest.py` | The actual pipeline: CSV in, Postgres table out |
| `Dockerfile` | Packs `ingest.py` and its libraries into an image so it runs anywhere |
| `explore.py` | My first look at the data: reads 100 rows and shows the table schema pandas would create |
| `requirements.txt` | Exact library versions, so the same code doesn't behave differently next month |
| `.env.example` | The settings you need to fill in. The real `.env` stays on my machine |

---

## The ideas behind it

These are the things that actually clicked for me while building this. Each one has a picture,
the simple version, and a line for people who want the details.

### 1. Image vs container

```mermaid
flowchart LR
    DF["Dockerfile<br/>(the recipe)"] -->|"docker build"| IMG["Image<br/>taxi_ingest:v001<br/>(read-only)"]
    IMG -->|"docker run"| C1["Container 1"]
    IMG -->|"docker run"| C2["Container 2"]
```

The Dockerfile is a recipe, the image is the cake mix in a sealed box, and a container is one cake
you baked from it. If I change `ingest.py`, the containers I already ran don't magically update. I
build a new image and run a new container.

> **Deeper:** an image is a stack of read-only layers; a container adds one thin writable layer on top. That's why containers are cheap to throw away (`--rm`).

### 2. Why the Dockerfile is in that order (layer caching)

```mermaid
flowchart TB
    L1["FROM python:3.14-slim"] --> L2["WORKDIR /app"]
    L2 --> L3["COPY requirements.txt"]
    L3 --> L4["RUN pip install ...  (slow, ~1 min)"]
    L4 --> L5["COPY ingest.py"]
    L5 --> L6["ENTRYPOINT"]

    style L1 fill:#d4edda,stroke:#28a745
    style L2 fill:#d4edda,stroke:#28a745
    style L3 fill:#d4edda,stroke:#28a745
    style L4 fill:#d4edda,stroke:#28a745
    style L5 fill:#fff3cd,stroke:#ffc107
    style L6 fill:#fff3cd,stroke:#ffc107
```

Green = reused from cache, yellow = rebuilt. When I edit `ingest.py`, only the last two steps run
again. If I'd copied `ingest.py` *before* installing pandas, every tiny code change would reinstall
everything.

> **Deeper:** Docker rebuilds the first layer whose inputs changed and every layer after it. So: put things that rarely change at the top.

### 3. `localhost` means different things in different places

```mermaid
flowchart TB
    subgraph laptop["My laptop"]
        PY["python ingest.py<br/>--host localhost"]
        subgraph net["Compose network"]
            PG[("pgdatabase<br/>port 5432")]
            ADM["pgAdmin<br/>--host pgdatabase"]
            ING["taxi_ingest container<br/>--host pgdatabase"]
        end
    end

    PY -->|"localhost:5432<br/>(port is published)"| PG
    ADM -->|"by service name"| PG
    ING -->|"by service name"| PG
```

This one got me. When I run the script on my laptop, `localhost:5432` works because Docker
forwards that port to the container. But *inside* a container, `localhost` is the container itself,
and there's no Postgres in there. Containers on the same Compose network find each other by
**service name**, so pgAdmin and the ingest container use `pgdatabase`.

> **Deeper:** Compose creates a user-defined bridge network (`module1_default`) with built-in DNS that resolves service names to container IPs.

### 4. Reading the file in chunks

```mermaid
flowchart LR
    F[("CSV<br/>1.37M rows")] --> C1["chunk 1<br/>100k"] --> DB[("Postgres")]
    F --> C2["chunk 2<br/>100k"] --> DB
    F --> C3["..."] --> DB
    F --> C14["chunk 14<br/>69,765"] --> DB
```

Loading the whole file at once would put all of it in RAM. Reading 100,000 rows at a time means
memory stays flat no matter how big the file gets. This month fits in memory anyway, but a full
year wouldn't.

> **Deeper:** `pd.read_csv(..., chunksize=N)` returns a lazy iterator. Nothing is read until the loop asks for the next chunk, and you can only loop over it once.

### 5. Fixing the column types myself

If pandas guesses types, it guesses **per chunk**. A column like `passenger_count` might have no
missing values in chunk 1 (so pandas says integer) and some missing in chunk 5 (so pandas says
float). The table gets created from chunk 1, and later chunks don't match.

So I wrote the types down once in a dict. I used `Int64` with a capital I, which is pandas'
integer that's allowed to be empty. That mattered: **98,352 trips have no passenger count.**

### 6. Running it twice must not double the data (idempotency)

```mermaid
flowchart LR
    subgraph bad["append only"]
        direction TB
        A1["run 1 → 1.37M rows"] --> A2["run 2 → 2.74M rows"] --> A3["run 3 → 4.11M rows"]
    end
    subgraph good["replace, then append (what I do)"]
        direction TB
        B1["run 1 → 1.37M rows"] --> B2["run 2 → 1.37M rows"] --> B3["run 3 → 1.37M rows"]
    end
```

Pipelines get re-run all the time: after a crash, after fixing a bug, when a scheduler retries. If
the script only appends, every re-run silently adds another copy and every average and total
downstream is wrong. My script drops and recreates the table at the start, so the end result is
the same no matter how many times it runs. I actually tested this: I loaded the table three
times and the count stayed at exactly 1,369,765.

> **Deeper:** this is idempotency at the table level. For incremental loads you'd use a unique key plus upserts (`INSERT ... ON CONFLICT`) instead of full replaces.

### 7. All or nothing (one transaction)

```mermaid
sequenceDiagram
    participant S as ingest.py
    participant P as Postgres
    S->>P: BEGIN
    S->>P: DROP + CREATE table
    S->>P: INSERT chunk 1 ... chunk 14
    alt everything worked
        S->>P: COMMIT  ✅ new data visible
    else crash at chunk 9
        P-->>P: ROLLBACK  ↩️ old table untouched
    end
```

The whole load happens inside one transaction. If it dies at chunk 9, Postgres undoes everything
and the old table is still there. Without this you get a half-loaded table that *looks* fine and
is quietly missing 500k rows, which is worse than a crash.

One thing I learned the hard way: while that transaction is open, the table is **locked**. I once
had two loads running at the same time and my `SELECT COUNT(*)` just sat there waiting. Safe to
re-run is not the same as safe to run twice at once.

### 8. Checking my own work

At the end, the script counts the rows in the table and compares them with the rows it read from
the file. If they don't match, it exits with an error instead of printing "done". A script that
says "success" when it isn't is the worst kind of bug.

### 9. No passwords in git

```mermaid
flowchart LR
    ENV[".env<br/>(real values, git-ignored)"] --> DC["docker-compose.yaml"]
    ENV --> PY["explore.py via os.environ"]
    EX[".env.example<br/>(empty template, in git)"] -.->|"cp .env.example .env"| ENV
```

The real passwords live in `.env`, which `.gitignore` keeps out of the repo. `.env.example` is
the template so anyone cloning this knows what to fill in. Compose reads `.env` automatically;
Python doesn't, so I load it into the shell first.

---

## Running it yourself

**1. Settings**
```bash
cp .env.example .env     # fill in the values
```

**2. The data**

The CSV isn't in the repo (data doesn't belong in git). Download
`yellow_tripdata_2021-01.csv.gz` into this folder. The course repo has the current link.

**3. Start the database and pgAdmin**
```bash
docker volume create ny_taxi_postgres_data   # only the first time
docker compose up -d
```
Open http://localhost:8080 and add a server with host `pgdatabase`, port `5432`.

**4. Build and run the ingestion**
```bash
docker build -t taxi_ingest:v001 .

docker run --rm --network module1_default \
  -v "$(pwd)":/data \
  taxi_ingest:v001 \
    --user root --password root \
    --host pgdatabase --port 5432 \
    --db ny_taxi --table yellow_taxi_data \
    --file /data/yellow_tripdata_2021-01.csv.gz
```
It takes about 10 minutes. The last line should be:
```
Verified: table yellow_taxi_data has 1369765 rows (matches the file).
```

**5. Look at it**
```bash
docker compose exec pgdatabase psql -U root -d ny_taxi
```
```sql
SELECT COUNT(*) FROM yellow_taxi_data;   -- 1369765
```

## Things I found in the data

- 24 trips have pickup dates outside January 2021. The earliest one says 31 Dec 2008, which is
  obviously wrong. I'd filter these out before any analysis.
- 98,352 trips (about 7%) have no passenger count.

## What I'd improve

- The load is slow, around 10 minutes, because `to_sql` sends regular INSERTs. Postgres has a
  `COPY` command built for bulk loading that should bring this down to seconds.
- `ingest.py` still takes the password as a command-line argument, so it ends up in shell history.
  Reading it from an environment variable would be cleaner.

## Mistakes I made along the way

- My first connection failed with `No module named 'psycopg'`. SQLAlchemy 2.x looks for the newer
  psycopg 3 driver by default, and I had psycopg2 installed. The fix was writing
  `postgresql+psycopg2://` in the connection URL.
- I typed `ny_taxi~` instead of `ny_taxi` and spent a minute wondering why the database "didn't exist".
- I ran two loads at once and locked myself out of my own table (see section 7).
