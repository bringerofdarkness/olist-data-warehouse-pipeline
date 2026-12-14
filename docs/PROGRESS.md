# Progress Log

## 2026-12-15 — v3 Phase 0 completed

### Completed

- Preserved the unfinished pre-v3 work as commit `fb6ed25` on local branch
  `wip/pre-v3-refactor`.
- Created `feature/v3-data-platform` from `main` / `v2.0.0` (`7b5dd3a`) and
  pushed the branch.
- Added `config.py` for project-root paths and `.env` database settings.
- Moved Bronze loading for 7 core CSVs into Python using client-side
  `copy_expert`; `sql/01_bronze_load.sql` is now DDL-only.
- Added `psycopg2-binary` and `python-dotenv` to `requirements.txt`.
- Replaced `run_pipeline.py` with `--step {all|schemas|bronze|silver|gold|quality|views}`.
- Each step is committed in its own transaction.
- Removed in-run `pipeline_runs` / `pipeline_steps` tracking; Airflow will own it.
- Verified a full local run: Bronze loads, Silver/Gold rebuild, all five quality
  checks pass, and the three Gold BI views are created.
- Commits: `99d5adb` (hard-coded path fix) and `07c5538` (step CLI).
- User pushed both commits to `origin/feature/v3-data-platform`.

### Failed / blocked (exact errors)

- Assistant branch creation was blocked by file permissions:
  - `fatal: cannot lock ref 'refs/heads/wip/pre-v3-refactor': unable to create directory for .git/refs/heads/wip/pre-v3-refactor`
  - `fatal: Unable to create 'F:/Self Project/Olist Data engineering/.git/index.lock': Permission denied`
  - Resolution: user ran the git branch/commit commands manually.
- First local pipeline run from the sandbox could not create its log:
  - `PermissionError: [Errno 13] Permission denied: 'F:\\Self Project\\Olist Data engineering\\logs\\pipeline_20261215_024949.log'`
  - Resolution: reran with approved write access; pipeline succeeded.
- Assistant GitHub access failed:
  - `fatal: unable to access 'https://github.com/bringerofdarkness/olist-data-warehouse-pipeline.git/': schannel: AcquireCredentialsHandle failed: SEC_E_NO_CREDENTIALS (0x8009030e) - No credentials are available in the security package`
  - Resolution: user pushes manually from their terminal.
- Docker Desktop engine was not running at the last check:
  - `failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine; check if the path is correct and if the daemon is running: open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified.`
- Setup process note: staged changes were temporarily carried onto `main`
  before the WIP commit was made; no work was lost and the WIP commit was
  then created on `wip/pre-v3-refactor`.

### Not done yet

- Airflow stack/DAG.
- PySpark/Parquet job.
- Kafka producer/consumer demo.
- README/CV updates.
