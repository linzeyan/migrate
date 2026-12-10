#!/usr/bin/env bash
# Start throwaway database containers (and Elasticsearch, OpenSearch and
# MongoDB, which sync copies into), export MIGRATE_TEST_*_URL for them
# and MIGRATE_TEST_*_CLI (a shell command that runs the engine's own client,
# reading SQL from stdin), run the given command, then remove the containers.
#
#   scripts/with-dbs.sh go test ./...
#
# Needs docker. Already-set MIGRATE_TEST_*_URL variables are kept and no
# container is started for them. SQL Server images are amd64-only; on Apple
# silicon Docker runs them under Rosetta.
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

start MIGRATE_TEST_POSTGRES_URL pg -e POSTGRES_PASSWORD=pw -p 127.0.0.1::5432 postgres:17-alpine -c wal_level=logical
start MIGRATE_TEST_MYSQL_URL mysql -e MYSQL_ROOT_PASSWORD=pw -p 127.0.0.1::3306 mysql:8.4
start MIGRATE_TEST_MARIADB_URL mariadb -e MARIADB_ROOT_PASSWORD=pw -p 127.0.0.1::3306 mariadb:11 --log-bin=mariadb-bin --binlog-format=ROW
start MIGRATE_TEST_SQLSERVER_URL mssql --platform linux/amd64 -e ACCEPT_EULA=Y -e "MSSQL_SA_PASSWORD=$MSSQL_PW" -e MSSQL_AGENT_ENABLED=true \
  -p 127.0.0.1::1433 mcr.microsoft.com/mssql/server:2022-latest
start MIGRATE_TEST_TIDB_URL tidb -p 127.0.0.1::4000 pingcap/tidb:latest
start MIGRATE_TEST_ELASTICSEARCH_URL es -e discovery.type=single-node -e xpack.security.enabled=false -e ES_JAVA_OPTS='-Xms512m -Xmx512m' \
  -p 127.0.0.1::9200 docker.elastic.co/elasticsearch/elasticsearch:8.19.4
start MIGRATE_TEST_OPENSEARCH_URL os -e discovery.type=single-node -e DISABLE_SECURITY_PLUGIN=true -e DISABLE_INSTALL_DEMO_CONFIG=true \
  -e OPENSEARCH_JAVA_OPTS='-Xms512m -Xmx512m' -p 127.0.0.1::9200 opensearchproject/opensearch:3
start MIGRATE_TEST_MONGODB_URL mongo -p 127.0.0.1::27017 mongo:8
start MIGRATE_TEST_COCKROACH_URL crdb -p 127.0.0.1::26257 cockroachdb/cockroach:latest start-single-node --insecure

if [ -z "${MIGRATE_TEST_POSTGRES_URL:-}" ]; then
  wait_for pg pg_isready -U postgres -h 127.0.0.1
  export MIGRATE_TEST_POSTGRES_URL="postgres://postgres:pw@127.0.0.1:$(port pg 5432)/postgres?sslmode=disable"
  export MIGRATE_TEST_POSTGRES_CLI="docker exec -i migrate-test-pg-$$ psql -q -v ON_ERROR_STOP=1 -U postgres -d postgres"
fi
if [ -z "${MIGRATE_TEST_MYSQL_URL:-}" ]; then
  wait_for mysql mysql -h127.0.0.1 -uroot -ppw -e 'SELECT 1'
  export MIGRATE_TEST_MYSQL_URL="mysql://root:pw@127.0.0.1:$(port mysql 3306)/"
  export MIGRATE_TEST_MYSQL_CLI="docker exec -i migrate-test-mysql-$$ mysql -h127.0.0.1 -uroot -ppw"
fi
if [ -z "${MIGRATE_TEST_MARIADB_URL:-}" ]; then
  wait_for mariadb mariadb -h127.0.0.1 -uroot -ppw -e 'SELECT 1'
  export MIGRATE_TEST_MARIADB_URL="mysql://root:pw@127.0.0.1:$(port mariadb 3306)/"
  export MIGRATE_TEST_MARIADB_CLI="docker exec -i migrate-test-mariadb-$$ mariadb -h127.0.0.1 -uroot -ppw"
fi
if [ -z "${MIGRATE_TEST_SQLSERVER_URL:-}" ]; then
  wait_for mssql /opt/mssql-tools18/bin/sqlcmd -C -S 127.0.0.1 -U sa -P "$MSSQL_PW" -Q 'SELECT 1'
  export MIGRATE_TEST_SQLSERVER_URL="sqlserver://sa:${MSSQL_PW}@127.0.0.1:$(port mssql 1433)"
  export MIGRATE_TEST_SQLSERVER_CLI="docker exec -i migrate-test-mssql-$$ /opt/mssql-tools18/bin/sqlcmd -C -b -S 127.0.0.1 -U sa -P $MSSQL_PW"
fi

if [ -z "${MIGRATE_TEST_TIDB_URL:-}" ]; then
  wait_cmd tidb docker run --rm --network "container:migrate-test-tidb-$$" mysql:8.4 mysql -h127.0.0.1 -P4000 -uroot -e 'SELECT 1'
  export MIGRATE_TEST_TIDB_URL="tidb://root@127.0.0.1:$(port tidb 4000)/"
  export MIGRATE_TEST_TIDB_CLI="docker run --rm -i --network container:migrate-test-tidb-$$ mysql:8.4 mysql -h127.0.0.1 -P4000 -uroot"
fi
if [ -z "${MIGRATE_TEST_COCKROACH_URL:-}" ]; then
  wait_for crdb ./cockroach sql --insecure -e 'SELECT 1'
  export MIGRATE_TEST_COCKROACH_URL="cockroachdb://root@127.0.0.1:$(port crdb 26257)/defaultdb?sslmode=disable"
  export MIGRATE_TEST_COCKROACH_CLI="docker exec -i migrate-test-crdb-$$ ./cockroach sql --insecure -d defaultdb"
fi

if [ -z "${MIGRATE_TEST_ELASTICSEARCH_URL:-}" ]; then
  wait_cmd es curl -sf "http://127.0.0.1:$(port es 9200)/_cluster/health?wait_for_status=yellow&timeout=1s"
  export MIGRATE_TEST_ELASTICSEARCH_URL="elasticsearch://127.0.0.1:$(port es 9200)"
fi
if [ -z "${MIGRATE_TEST_OPENSEARCH_URL:-}" ]; then
  wait_cmd os curl -sf "http://127.0.0.1:$(port os 9200)/_cluster/health?wait_for_status=yellow&timeout=1s"
  export MIGRATE_TEST_OPENSEARCH_URL="opensearch://127.0.0.1:$(port os 9200)"
fi
if [ -z "${MIGRATE_TEST_MONGODB_URL:-}" ]; then
  wait_for mongo mongosh --quiet --eval 'db.runCommand({ping: 1})'
  export MIGRATE_TEST_MONGODB_URL="mongodb://127.0.0.1:$(port mongo 27017)"
fi

export MIGRATE_TEST_REQUIRE_ALL=1
"$@"
