# Troubleshooting

Each problem below says what you see, why it happens, and the fix. Every fix was
tried on Windows 11 with Docker Desktop (WSL 2) and Apache Airflow 3.4.0.

## Windows: "running scripts is disabled on this system"

**What you see:** `.\tasks.ps1 up` stops with `tasks.ps1 cannot be loaded because
running scripts is disabled on this system`.

**Why:** Windows PowerShell's default execution policy, `Restricted`, runs no script
files at all.

**Fix:** allow scripts you created or cloned yourself, for your user only, once:

```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
```

`RemoteSigned` still refuses unsigned scripts downloaded from the internet. If you
downloaded this repository as a ZIP file instead of cloning it, Windows marks every file
as downloaded; unblock them from the repository folder with
`Get-ChildItem -Recurse | Unblock-File`, or clone it with git instead.

## "Cannot connect to the Docker daemon" or "docker: command not found"

**Why:** Docker Desktop is not running (or not installed).

**Fix:** start Docker Desktop and wait until it says the engine is running, then run
`up` again. On Windows, Docker Desktop needs the WSL 2 backend (Settings, General,
"Use WSL 2 based engine").

## Not enough memory

**What you see:** the `airflow-init` container prints `WARNING!!!: Not enough memory
available for Docker`, or containers restart again and again.

**Why:** Airflow's compose file asks for at least 4 GB of memory for Docker, and 8 GB
works better. On the author's laptop the eight containers used about 1.8 GiB just after
starting and about 2.1 GiB after one DAG run; the Celery worker is the largest (about
0.7-0.85 GiB).

**Fix:** give Docker more memory. On macOS and on Windows with Hyper-V: Docker Desktop,
Settings, Resources. On Windows with WSL 2, Docker uses the memory WSL is allowed: set
`memory=8GB` under `[wsl2]` in `%UserProfile%\.wslconfig`, then run `wsl --shutdown`
and start Docker Desktop again.

## Port 8080 (or 5433) is already in use

**What you see:** `up` fails with `Bind for 127.0.0.1:8080 failed: port is already
allocated`.

**Why:** another program (often another Airflow, Jenkins or a web server) uses the port.

**Fix:** pick another port in `.env`, for example `AIRFLOW_PORT=8081` (or
`WAREHOUSE_PORT=5434` for the warehouse), then run `up` again and open
`http://localhost:8081`.

## A new DAG file does not appear in the UI

**Why:** the DAG processor looks for **new** files in `dags/` every 300 seconds (5
minutes). A file it already knows is re-read every 30 seconds.

**Fix:** wait five minutes, or restart the DAG processor to scan at once:
`docker compose restart airflow-dag-processor`. If the DAG still does not appear, the
file may not import: `tasks airflow dags list-import-errors` shows the error.

## Linux: "Permission denied" on logs/ or data/

**Why:** the containers write files as the user in `AIRFLOW_UID`. If that is not your
user id, you cannot change or delete what they wrote.

**Fix:** `tasks.sh up` sets `AIRFLOW_UID` to your id (`id -u`) in `.env`. If you
created `.env` by hand, set it yourself, then `./tasks.sh reset` and `./tasks.sh up`.

## "/usr/bin/env: 'bash\r': No such file or directory"

**Why:** `tasks.sh` was saved with Windows line endings (for example by an editor, or by
git with `core.autocrlf=true` on a copy that skipped this repository's `.gitattributes`).

**Fix:** convert it back to LF line endings (`sed -i 's/\r$//' tasks.sh`), or clone the
repository again.

## Start again from nothing

`tasks reset` deletes the containers, Airflow's metadata database, the warehouse,
`logs/` and `data/`. It keeps `.env`. The next `up` makes the data again and starts
fresh.
