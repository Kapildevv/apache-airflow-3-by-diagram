# Apache Airflow 3 by Diagram: companion code

The runnable DAGs for the book *Apache Airflow 3 by Diagram*, by Kapil Dev V. Every
DAG in the book is here, runs on Apache Airflow 3.4.0 in Docker, and passes `tests/`.
The running case is **Oatmeadow Bakehouse**, a fictional bakery with three shops
whose tills export one sales file each night.

## Start in four commands

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) (on Windows,
with the WSL 2 backend) with at least 4 GB of memory for Docker, and git.

macOS and Linux:

```bash
git clone https://github.com/Kapildevv/apache-airflow-3-by-diagram.git
cd apache-airflow-3-by-diagram
./tasks.sh up
# open http://localhost:8080 and log in as airflow / airflow
```

Windows (PowerShell):

```powershell
git clone https://github.com/Kapildevv/apache-airflow-3-by-diagram.git
cd apache-airflow-3-by-diagram
.\tasks.ps1 up
# open http://localhost:8080 and log in as airflow / airflow
```

The first `up` downloads about 1 GB of images (about 4 GB on disk), writes a `.env`
file with three random secrets, and makes the bakery data in `data/`. The user name
and password `airflow` / `airflow` are the defaults of Airflow's own compose file: fine
on your laptop, never on a server. The UI listens on this computer only.

If PowerShell says running scripts is disabled, or anything else goes wrong, see
[docs/troubleshooting.md](docs/troubleshooting.md).

## The verbs

| Verb | What it does |
|---|---|
| `up` | start Airflow; the first run creates `.env` and `data/` |
| `down` | stop it; your DAG runs and the warehouse are kept |
| `reset` | stop it and delete both databases, `logs/` and `data/`, to start again |
| `ps` | list the containers and their health |
| `logs [service]` | follow the logs, e.g. `logs airflow-worker` |
| `airflow ...` | run an Airflow command, e.g. `airflow dags list` |
| `data` | make the bakery data again |
| `test` | run `tests/` inside the containers (run `up` first) |
| `lint` | check the code with ruff, including Airflow's `AIR` rules |

`./tasks.sh <verb>` on macOS and Linux, `.\tasks.ps1 <verb>` on Windows.

## What is in here

| Path | What |
|---|---|
| `compose.yaml` | Airflow's official compose file for 3.4.0, unmodified |
| `compose.override.yaml` | everything this repository adds: no example DAGs, the bakery warehouse, the `include/` and `data/` mounts, the ports |
| `.env.example` | the settings `.env` starts from (`.env` itself is never committed) |
| `dags/` | one file per lesson, `chNN_<slug>.py`; the `dag_id` is the file name |
| `dags/capstone/` | the chapter 20 capstone pipeline |
| `include/bakery/`, `include/sql/` | helper code and SQL the DAGs import |
| `scripts/make_data.py` | makes the bakery's till files and reference tables in `data/` |
| `practice/`, `solutions/` | a starter and a worked solution for each Practice build exercise that needs a file |
| `tests/` | DAG integrity tests and one smoke test per chapter |
| `pyproject.toml`, `uv.lock` | Airflow 3.4.0 for your editor's autocomplete (`uv sync`), pytest, ruff. On Windows this is for the editor only: Airflow itself runs in the containers, and importing it on Windows prints a warning that it needs Linux or macOS |
| `.github/workflows/ci.yml` | ruff and pytest on every push |

## Chapters, files and figures

| Chapter | Files | Figures |
|---|---|---|
| 2 Why not just a script and cron? | `scripts/ch02_nightly_script.py`, `scripts/ch02_crontab.txt` | 3-4 |
| 5 Installing Airflow with Docker Compose | `dags/ch05_check_setup.py` | 12-13 |
| 6 Your first DAG with the Task SDK | `dags/ch06_count_lines.py`, `include/bakery/tills.py`, `tests/test_ch06_count_lines.py`, `practice/ch06_my_count_lines.py`, `solutions/ch06_my_count_lines.py` | 14-15, Plate 3 |
| 7 Operators and providers | `dags/ch07_prepare_warehouse.py`, `include/sql/create_tables.sql`, `include/bakery/warehouse.py`, `include/bakery/tills.py`, `tests/test_ch07_prepare_warehouse.py`, `practice/ch07_my_prepare_warehouse.py`, `solutions/ch07_my_prepare_warehouse.py` | 16-17 |
| 8 Passing data between tasks: XComs | `dags/ch08_shop_revenue.py`, `include/bakery/tills.py`, `tests/test_ch08_shop_revenue.py`, `practice/ch08_my_shop_revenue.py`, `solutions/ch08_my_shop_revenue.py` | 18-19 |
| 9 Parallel tasks, task groups and branching | `dags/ch09_monday_summary.py`, `include/bakery/tills.py`, `tests/test_ch09_monday_summary.py`, `practice/ch09_my_monday_summary.py`, `solutions/ch09_my_monday_summary.py`, `practice/ch09_my_shop_loads.py`, `solutions/ch09_my_shop_loads.py` | 20-22 |
| 10 Dynamic task mapping | `dags/ch10_map_shop_files.py`, `include/bakery/tills.py`, `tests/test_ch10_map_shop_files.py`, `practice/ch10_my_map_shop_files.py`, `solutions/ch10_my_map_shop_files.py` | 23 |
| 11 Scheduling | `dags/ch11_morning_count.py`, `include/bakery/clock.py`, `include/bakery/tills.py`, `tests/test_ch11_morning_count.py`, `practice/ch11_my_schedules.py`, `solutions/ch11_my_schedules.py`, `practice/ch11_my_morning_count.py`, `solutions/ch11_my_morning_count.py` | 24-27 |
| 12 Data intervals, templating and incremental loads | `dags/ch12_load_sales_daily.py`, `include/sql/load_sales_daily.sql`, `tests/test_ch12_load_sales_daily.py`, `practice/ch12_my_load_sales_daily.py`, `solutions/ch12_my_load_sales_daily.py` | 28-30, Plate 4 |
| 13 Special schedules: event dates and the cron timetables | `dags/ch13_holiday_prep.py`, `include/bakery/holidays.py`, `tests/test_ch13_holiday_dates.py`, `practice/ch13_my_holiday_prep.py`, `solutions/ch13_my_holiday_prep.py` | 31 |
| 14 Assets: run when the data is ready | `dags/ch14_load_and_publish.py`, `dags/ch14_weekly_report.py`, `dags/ch14_update_prices.py`, `dags/ch14_report_when_both.py`, `include/bakery/reports.py`, `tests/test_ch14_assets.py`, `practice/ch14_my_load_and_publish.py`, `solutions/ch14_my_load_and_publish.py`, `practice/ch14_my_report_when_both.py`, `solutions/ch14_my_report_when_both.py` | 32-33, Plate 5 |
| 15 One DAG starting another | `dags/ch15_rebuild_week.py`, `dags/ch15_load_day.py`, `dags/ch15_check_day.py`, `include/bakery/warehouse.py`, `tests/test_ch15_trigger.py`, `practice/ch15_my_check_day.py`, `solutions/ch15_my_check_day.py`, `practice/ch15_my_rebuild_week.py`, `solutions/ch15_my_rebuild_week.py` | 34-35 |
| 16 Connections, variables, hooks and secrets | `dags/ch16_report_settings.py`, `include/bakery/reports.py`, `tests/test_ch16_settings.py`, `practice/ch16_my_report_settings.py`, `solutions/ch16_my_report_settings.py`, `practice/ch16_my_connection_check.py`, `solutions/ch16_my_connection_check.py` | 36 |
| 17 Waiting well: sensors, deferrable operators, the triggerer, and a person | `dags/ch17_wait_for_old_mill.py`, `dags/ch17_approve_holiday_prices.py`, `include/bakery/holidays.py`, `tests/test_ch17_waiting.py`, `practice/ch17_my_wait_for_old_mill.py`, `solutions/ch17_my_wait_for_old_mill.py`, `practice/ch17_my_approve_prices.py`, `solutions/ch17_my_approve_prices.py` | 37-38, Plate 6 |
| 18 When tasks fail | `dags/ch18_load_with_retries.py`, `dags/ch18_report_deadline.py`, `plugins/ch18_alerts.py`, `include/bakery/prices.py`, `tests/test_ch18_failures.py`, `practice/ch18_my_load_with_retries.py`, `solutions/ch18_my_load_with_retries.py`, `practice/ch18_my_alerts.py`, `solutions/ch18_my_alerts.py` | 39-40, Plate 7 |
| 19 Testing DAGs before they run | `tests/test_dag_integrity.py`, `tests/test_ch19_smoke.py`, `practice/ch19_my_weekly_report.py`, `solutions/ch19_my_weekly_report.py`, `practice/ch19_my_checks.py`, `solutions/ch19_my_checks.py` | 41 |
| 20 Capstone project: the Oatmeadow Bakehouse pipeline, end to end | `dags/capstone/capstone_load_daily.py`, `dags/capstone/capstone_weekly_report.py`, `dags/capstone/capstone_late_file.py`, `dags/capstone/capstone_holiday_prices.py`, `include/bakery/capstone.py`, `plugins/capstone_alerts.py`, `tests/test_capstone.py`, `practice/ch20_my_defences.py`, `solutions/ch20_my_defences.py`, `practice/ch20_my_breakdown.py`, `solutions/ch20_my_breakdown.py` | 42-43, Plate 8 |

## The bakery's data

`data/incoming/<date>/<shop>.csv` holds one till file per shop per day, for four weeks
from Monday 7 September to Sunday 4 October 2026. `data/reference/` holds the shops,
products, holidays and proposed holiday prices. Three defects are planted on purpose for
the chapters on failures: one late file (in `data/late/`), three lines sent twice, and
one price written with a comma. `make_data.py` writes the same bytes every time.

## Licence and trademarks

The code is MIT-licensed (see `LICENSE`), except `compose.yaml`, which is Apache License 2.0,
copyright The Apache Software Foundation (its header names the licence and the licence's URL).
The book's text and figures are not in this repository. Apache®, Apache Airflow®, Airflow® and the Airflow logo are either registered
trademarks or trademarks of The Apache Software Foundation in the United States and/or
other countries. No endorsement by The Apache Software Foundation is implied by the use
of these marks. Docker is a trademark of Docker, Inc.
