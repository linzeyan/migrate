#!/usr/bin/env bash
# Start throwaway database containers, export MIGRATE_TEST_*_URL for them,
# run the given command, then remove the containers.
#
#   scripts/with-dbs.sh go test ./...
#
# Needs docker. Already-set MIGRATE_TEST_*_URL variables are kept and no
# container is started for them. SQL Server images are amd64-only; on Apple
# silicon Docker runs them under Rosetta. The SingleStore image needs an
# x86-64 CPU with AVX2, so elsewhere SingleStore is skipped (MIGRATE_TEST_SKIP).
set -u

started=()
cleanup() { [ ${#started[@]} -gt 0 ] && docker rm -f "${started[@]}" >/dev/null 2>&1; }
trap cleanup EXIT

start() { # env-var name, then docker run arguments
  local var=$1 name="migrate-test-$2-$$"; shift 2
  [ -n "${!var:-}" ] && return 0
  docker run -d --rm --name "$name" "$@" >/dev/null || exit 1
  started+=("$name")
}

port() { docker port "migrate-test-$1-$$" "$2/tcp" | head -1 | sed 's/.*://'; }

wait_for() { # short name, readiness command run inside the container...
  local short=$1; shift
  wait_cmd "$short" docker exec "migrate-test-$short-$$" "$@"
}

wait_cmd() { # short name, readiness command run on the host...
  local name="migrate-test-$1-$$"; shift
  for _ in $(seq 1 240); do
    "$@" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "with-dbs: $name did not become ready" >&2
  docker logs "$name" 2>&1 | tail -20 >&2
  exit 1
}

MSSQL_PW='Migrate_Test1'

start MIGRATE_TEST_POSTGRES_URL pg -e POSTGRES_PASSWORD=pw -p 127.0.0.1::5432 postgres:17-alpine
start MIGRATE_TEST_MYSQL_URL mysql -e MYSQL_ROOT_PASSWORD=pw -p 127.0.0.1::3306 mysql:8.4
start MIGRATE_TEST_MARIADB_URL mariadb -e MARIADB_ROOT_PASSWORD=pw -p 127.0.0.1::3306 mariadb:11
start MIGRATE_TEST_SQLSERVER_URL mssql --platform linux/amd64 -e ACCEPT_EULA=Y -e "MSSQL_SA_PASSWORD=$MSSQL_PW" \
  -p 127.0.0.1::1433 mcr.microsoft.com/mssql/server:2022-latest
start MIGRATE_TEST_TIDB_URL tidb -p 127.0.0.1::4000 pingcap/tidb:latest
start MIGRATE_TEST_COCKROACH_URL crdb -p 127.0.0.1::26257 cockroachdb/cockroach:latest start-single-node --insecure
if [ "$(uname -m)" = x86_64 ] && [ -r /proc/cpuinfo ] && awk '/^flags/ && / avx2( |$)/{f=1} END{exit !f}' /proc/cpuinfo; then
  start MIGRATE_TEST_SINGLESTORE_URL s2 -e ROOT_PASSWORD=pw -p 127.0.0.1::3306 ghcr.io/singlestore-labs/singlestoredb-dev:latest
elif [ -z "${MIGRATE_TEST_SINGLESTORE_URL:-}" ]; then
  export MIGRATE_TEST_SKIP="${MIGRATE_TEST_SKIP:+$MIGRATE_TEST_SKIP,}singlestore=image needs an x86-64 CPU with AVX2"
fi

if [ -z "${MIGRATE_TEST_POSTGRES_URL:-}" ]; then
  wait_for pg pg_isready -U postgres -h 127.0.0.1
  export MIGRATE_TEST_POSTGRES_URL="postgres://postgres:pw@127.0.0.1:$(port pg 5432)/postgres?sslmode=disable"
fi
if [ -z "${MIGRATE_TEST_MYSQL_URL:-}" ]; then
  wait_for mysql mysql -h127.0.0.1 -uroot -ppw -e 'SELECT 1'
  export MIGRATE_TEST_MYSQL_URL="mysql://root:pw@127.0.0.1:$(port mysql 3306)/"
fi
if [ -z "${MIGRATE_TEST_MARIADB_URL:-}" ]; then
  wait_for mariadb mariadb -h127.0.0.1 -uroot -ppw -e 'SELECT 1'
  export MIGRATE_TEST_MARIADB_URL="mysql://root:pw@127.0.0.1:$(port mariadb 3306)/"
fi
if [ -z "${MIGRATE_TEST_SQLSERVER_URL:-}" ]; then
  wait_for mssql /opt/mssql-tools18/bin/sqlcmd -C -S 127.0.0.1 -U sa -P "$MSSQL_PW" -Q 'SELECT 1'
  export MIGRATE_TEST_SQLSERVER_URL="sqlserver://sa:${MSSQL_PW}@127.0.0.1:$(port mssql 1433)"
fi

if [ -z "${MIGRATE_TEST_TIDB_URL:-}" ]; then
  wait_cmd tidb docker run --rm --network "container:migrate-test-tidb-$$" mysql:8.4 mysql -h127.0.0.1 -P4000 -uroot -e 'SELECT 1'
  export MIGRATE_TEST_TIDB_URL="tidb://root@127.0.0.1:$(port tidb 4000)/"
fi
if [ -z "${MIGRATE_TEST_COCKROACH_URL:-}" ]; then
  wait_for crdb ./cockroach sql --insecure -e 'SELECT 1'
  export MIGRATE_TEST_COCKROACH_URL="cockroachdb://root@127.0.0.1:$(port crdb 26257)/defaultdb?sslmode=disable"
fi
if [ -z "${MIGRATE_TEST_SINGLESTORE_URL:-}" ] && [[ "${MIGRATE_TEST_SKIP:-}" != *singlestore=* ]]; then
  wait_for s2 singlestore -uroot -ppw -e 'SELECT 1'
  export MIGRATE_TEST_SINGLESTORE_URL="singlestore://root:pw@127.0.0.1:$(port s2 3306)/"
fi

export MIGRATE_TEST_REQUIRE_ALL=1
"$@"
