#!/usr/bin/env bash
# The same verbs on every OS (Windows PowerShell: .\tasks.ps1 <verb>).
#
#   ./tasks.sh up            start Airflow (the first run creates .env and data/)
#   ./tasks.sh down          stop it; your runs and the warehouse are kept
#   ./tasks.sh reset         stop it and delete everything it made, to start again
#   ./tasks.sh ps            list the containers and their health
#   ./tasks.sh logs [svc]    follow the logs (all services, or one: airflow-worker)
#   ./tasks.sh airflow ...   run an airflow command, e.g. ./tasks.sh airflow dags list
#   ./tasks.sh data          make the bakery data again (data/)
#   ./tasks.sh test          run the tests in tests/ (needs `up` first)
#   ./tasks.sh lint          check the code with ruff, including Airflow's AIR rules
set -euo pipefail
cd "$(dirname "$0")"

port() { grep -E '^AIRFLOW_PORT=' .env | cut -d= -f2; }

set_env() {  # set_env KEY VALUE: write KEY=VALUE into .env
  if grep -qE "^$1=" .env; then
    sed "s|^$1=.*|$1=$2|" .env > .env.tmp && mv .env.tmp .env
  else
    echo "$1=$2" >> .env
  fi
}

fill() {  # fill KEY VALUE: set KEY only if it is still empty
  grep -qE "^$1=." .env || set_env "$1" "$2"
}

random_text() {  # 24 random letters and digits
  local raw
  raw=$(head -c 48 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
  echo "${raw:0:24}"
}

ensure_env() {
  if [ ! -f .env ]; then
    cp .env.example .env
    echo "Created .env with new random secrets."
  fi
  if [ "$(uname -s)" = "Linux" ]; then set_env AIRFLOW_UID "$(id -u)"; fi
  # A Fernet key is 32 random bytes in URL-safe base64.
  fill FERNET_KEY "$(head -c 32 /dev/urandom | base64 | tr '+/' '-_')"
  fill AIRFLOW__API_AUTH__JWT_SECRET "$(random_text)"
  fill WAREHOUSE_PASSWORD "$(random_text)"
}

make_data() {
  docker compose run --rm --no-deps airflow-cli \
    python /opt/oatmeadow/scripts/make_data.py --out /opt/oatmeadow/data
}

dev_tools='cd /opt/oatmeadow && pip install --quiet --disable-pip-version-check --group dev'

verb="${1:-help}"
[ $# -gt 0 ] && shift
case "$verb" in
  up)
    ensure_env
    mkdir -p dags logs plugins config data
    [ -d data/incoming ] || make_data
    docker compose up -d --wait --wait-timeout 600
    echo "Airflow is running: http://localhost:$(port)"
    echo "Log in as airflow / airflow (the compose defaults: fine on a laptop, never on a server)."
    ;;
  down)  docker compose down ;;
  reset)
    docker compose down --volumes --remove-orphans
    rm -rf logs data
    echo "Removed the containers, both databases, logs/ and data/. .env is kept."
    ;;
  ps)      docker compose ps ;;
  logs)    docker compose logs --follow --tail 100 "$@" ;;
  airflow) docker compose exec airflow-scheduler airflow "$@" ;;
  data)    ensure_env; make_data ;;
  test)    docker compose run --rm airflow-cli bash -c "$dev_tools && python -m pytest $*" ;;
  lint)    docker compose run --rm --no-deps airflow-cli bash -c "$dev_tools && ruff check $*" ;;
  *)       sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//' ;;
esac
