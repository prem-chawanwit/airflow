# AGENTS.md

## Cursor Cloud specific instructions

### What this repo is
A Dockerized **Apache Airflow 2.10.5** ingestion-pipeline demo (LocalExecutor) with a
separate **Postgres 16** container. It ships two DAGs (`ingestion_pipeline`,
`evaluation_pipeline`), tag/`access_control`-based RBAC, and optional Azure AD SSO.
Full setup/run docs (including the Azure SQL / SSO paths) live in `README.md`.

> Note: the actual project files live on the `cursor/airflow-ingestion-pipeline-72d4`
> branch. The `main` branch is currently an empty placeholder (only `README.md`),
> so there is nothing to run when checked out on `main`.

### Environment (already handled by the snapshot + update script)
- Docker Engine + Compose plugin are installed in the VM snapshot. There is **no systemd**;
  the Docker daemon is started by the startup update script (`dockerd` via `nohup`), not `systemctl`.
- The daemon uses the `fuse-overlayfs` storage driver and has the containerd snapshotter
  **disabled** (`/etc/docker/daemon.json`) — required for Docker 29 + fuse-overlayfs in this VM.
  `iptables`/`ip6tables` are switched to the legacy backend.
- If `docker` commands ever report the daemon is unreachable, re-run the update-script line:
  `docker info >/dev/null 2>&1 || sudo bash -c 'nohup dockerd >/var/log/dockerd.log 2>&1 & disown'`,
  then `sudo chmod 666 /var/run/docker.sock`.

### Running the stack (dev)
Standard flow is in `README.md`. In short, from the repo root:
`cp .env.example .env`, set `AIRFLOW_UID=$(id -u)` and generate the Fernet/webserver keys,
then `docker compose build` and `docker compose up -d`. UI: http://localhost:8080
(demo users in `db` auth mode: `admin/admin`, `user1/user1`, `user2/user2`).
Built images persist in the snapshot, so a rebuild is only needed after dependency changes.

### IMPORTANT non-obvious gotcha: scheduler log-dir permissions
On a **fresh** `docker compose up` (empty `airflow-logs` volume, e.g. after `docker compose down -v`,
or on a new calendar date), the `airflow-init` container runs as root and can leave
`/opt/airflow/logs/scheduler/<date>` owned by `root:root`. The scheduler runs as
`${AIRFLOW_UID}:0` and then crashes with `PermissionError` while writing DAG-processor logs,
so **DAGs never get serialized**. Symptom: `airflow dags list` (parses files directly) shows the
DAGs, but the web UI and the `serialized_dag`/`dag` tables show **0 DAGs**.

Fix (idempotent) — chown the logs volume and restart the scheduler:
```bash
docker compose exec -u 0 airflow-scheduler bash -c \
  'chown -R ${AIRFLOW_UID:-50000}:0 /opt/airflow/logs && chmod -R g+w /opt/airflow/logs'
docker compose restart airflow-scheduler
```
After this, DAGs serialize within a few seconds and appear in the UI.

### Quick verification / smoke test
- Health: `curl -s http://localhost:8080/health` (metadatabase + scheduler should be `healthy`).
- Run a DAG end-to-end without the UI:
  `docker compose exec -T airflow-scheduler airflow dags test ingestion_pipeline 2024-01-01`
- Confirm data landed:
  `docker compose exec -T postgres psql -U airflow -d appdb -c "SELECT count(*) FROM ingestion_records;"`
