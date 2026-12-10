# Data Engineering Zoomcamp: my work

My hands-on work for the [DataTalksClub Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp),
a free course on building data pipelines end to end. Everything runs on real data: New York City taxi trips.

Each module has its own folder and README with diagrams, results and the problems I hit along the way.

| Module | What I built | Tools | Key result |
|---|---|---|---|
| [1. Docker + Postgres](module1/) | Containerized ingestion of 1.37M taxi trips into Postgres, safe to re-run | Docker, Docker Compose, Postgres, pgAdmin, Python, pandas | Switched to Postgres `COPY`: load time **~600s → ~22s** |
| [2. Workflow orchestration](module2/) | Kestra flows that download, stage and merge taxi data monthly; backfilled 4 months automatically *(GCP part in progress)* | Kestra, Docker networks, Postgres | **6.8M rows**, re-runs add **0 duplicates** (hash key + `ON CONFLICT`) |

## Running anything here

Every module runs locally with Docker. Each folder has a `.env.example`: copy it to `.env`, fill it in,
then `docker compose up -d`. Secrets are never committed.
