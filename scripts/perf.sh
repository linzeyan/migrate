#!/usr/bin/env bash
# Measure migrate sync throughput, memory and pprof profiles on a fixed spec.
#
#   scripts/perf.sh OUT_DIR [ROWS] [FOLLOW_SECONDS] [ENGINES...]
#   make perf PERF_ROWS=… PERF_FOLLOW=… PERF_ENGINES="…"
#
# Spec (4 cores / 8 GB): the migrate process runs in a container pinned to
# CPUs 0,1 with 2 GB; every database container is pinned to CPUs 2,3 with
# 3 GB (at most two run at once: the pair being measured). PostgreSQL is
# seeded with ROWS (default 1000000) wide rows (about 2.7 KB each: numbers,
# timestamps, a 2 KB text and a 0.5 KB JSON); then for each engine:
# postgres -> engine copy and verify; for SQL engines also check (with
# narrowing --type), a copy and verify with every rule (where, columns,
# rename, add, target-where, target-add, indexes), engine -> postgres copy,
# and engine -> postgres following changes for FOLLOW_SECONDS (default 300)
# while a writer changes rows. Last, the table split into three schemas is
# copied the way --schemas does, all at once. Each SQL engine (and SQLite)
# also runs diff over a 300-table schema (diff/perf_test.go). ENGINES defaults to postgres mysql mariadb sqlserver sqlite
# elasticsearch opensearch mongodb (the last three are targets only).
#
# Needs docker with at least 4 CPUs (CPU ids 0-3), rg, and the images that
# scripts/with-dbs.sh uses. Results, replacing those of an earlier run in
# OUT_DIR: OUT_DIR/results.jsonl (one PERF line per run), OUT_DIR/NN-*.log
# per step, *.cpu / *.mem profiles, and OUT_DIR/summary.txt. Run from the
# repo root.
set -u

OUT=${1:?usage: perf.sh OUT_DIR [ROWS] [FOLLOW_SECONDS] [ENGINES...]}
ROWS=${2:-1000000}
FOLLOW=${3:-300}
shift $(( $# < 3 ? $# : 3 ))
ENGINES=("$@")
[ ${#ENGINES[@]} -eq 0 ] && ENGINES=(postgres mysql mariadb sqlserver sqlite elasticsearch opensearch mongodb)
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
rm -f "$OUT"/*.db "$OUT/results.jsonl" "$OUT/summary.txt"
NET=migrate-perf
PW=Migrate_Perf1
DBCPU=(--cpuset-cpus 2,3 --memory 3g --memory-swap 3g)
step=0
FAILED=0
declare -a STATUS

log() { printf '%s %s\n' "$(date +%T)" "$*" | tee -a "$OUT/summary.txt"; }

run_step() { # name, command...
  local name=$1; shift
  step=$((step + 1))
  local f; f=$(printf '%s/%02d-%s.log' "$OUT" "$step" "$name")
  local t0=$SECONDS
  "$@" >"$f" 2>&1
  local code=$?
  STATUS+=("$(printf '%-40s exit=%d %4ds' "$name" "$code" $((SECONDS - t0)))")
  [ "$code" -ne 0 ] && FAILED=1
  log "$name: exit=$code $((SECONDS - t0))s"
  command rg --color=never --no-filename '^PERF ' "$f" | sed 's/^PERF //' >>"$OUT/results.jsonl"
  return $code
}

stop() { docker rm -f "$@" >/dev/null 2>&1; }
cleanup() { stop perf-pg perf-mysql perf-mariadb perf-mssql perf-es perf-os perf-mongo; docker network rm "$NET" >/dev/null 2>&1; }
trap cleanup EXIT

ready() { # container, command...
  local c=$1; shift
  for _ in $(seq 1 300); do
    docker exec "$c" "$@" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "perf: $c did not become ready" >&2
  docker logs "$c" 2>&1 | tail -20 >&2
  return 1
}

start_db() { # engine
  case $1 in
    postgres)
      docker run -d --name perf-pg --network "$NET" "${DBCPU[@]}" -e POSTGRES_PASSWORD=pw postgres:17-alpine \
        -c wal_level=logical -c shared_buffers=768MB -c max_wal_size=4GB >/dev/null &&
        ready perf-pg pg_isready -U postgres -h 127.0.0.1 && sleep 2 && ready perf-pg psql -U postgres -c 'SELECT 1' ;;
    mysql)
      docker run -d --name perf-mysql --network "$NET" "${DBCPU[@]}" -e MYSQL_ROOT_PASSWORD=pw mysql:8.4 \
        --innodb-buffer-pool-size=1G >/dev/null &&
        ready perf-mysql mysql -h127.0.0.1 -uroot -ppw -e 'CREATE DATABASE IF NOT EXISTS perf' ;;
    mariadb)
      docker run -d --name perf-mariadb --network "$NET" "${DBCPU[@]}" -e MARIADB_ROOT_PASSWORD=pw mariadb:11 \
        --log-bin=mariadb-bin --binlog-format=ROW --innodb-buffer-pool-size=1G >/dev/null &&
        ready perf-mariadb mariadb -h127.0.0.1 -uroot -ppw -e 'CREATE DATABASE IF NOT EXISTS perf' ;;
    sqlserver)
      docker run -d --name perf-mssql --network "$NET" "${DBCPU[@]}" --platform linux/amd64 -e ACCEPT_EULA=Y \
        -e "MSSQL_SA_PASSWORD=$PW" -e MSSQL_AGENT_ENABLED=true mcr.microsoft.com/mssql/server:2022-latest >/dev/null &&
        ready perf-mssql /opt/mssql-tools18/bin/sqlcmd -C -b -S 127.0.0.1 -U sa -P "$PW" -Q \
          "IF DB_ID('perf') IS NULL CREATE DATABASE perf" &&
        ready perf-mssql /opt/mssql-tools18/bin/sqlcmd -C -b -S 127.0.0.1 -U sa -P "$PW" -d perf -Q \
          "EXEC sp_configure 'max text repl size', -1; RECONFIGURE;
           IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = 'perf') = 0 EXEC sys.sp_cdc_enable_db;
           IF NOT EXISTS (SELECT 1 FROM msdb.dbo.sysjobs WHERE name = N'cdc.perf_capture')
             EXEC sys.sp_cdc_add_job @job_type = N'capture', @pollinginterval = 1" ;;
    elasticsearch)
      docker run -d --name perf-es --network "$NET" "${DBCPU[@]}" -e discovery.type=single-node -e xpack.security.enabled=false \
        -e ES_JAVA_OPTS='-Xms1536m -Xmx1536m' docker.elastic.co/elasticsearch/elasticsearch:8.19.4 >/dev/null &&
        ready perf-es curl -sf 'http://127.0.0.1:9200/_cluster/health?wait_for_status=yellow&timeout=1s' ;;
    opensearch)
      docker run -d --name perf-os --network "$NET" "${DBCPU[@]}" -e discovery.type=single-node -e DISABLE_SECURITY_PLUGIN=true \
        -e DISABLE_INSTALL_DEMO_CONFIG=true -e OPENSEARCH_JAVA_OPTS='-Xms1536m -Xmx1536m' opensearchproject/opensearch:3 >/dev/null &&
        ready perf-os curl -sf 'http://127.0.0.1:9200/_cluster/health?wait_for_status=yellow&timeout=1s' ;;
    mongodb)
      docker run -d --name perf-mongo --network "$NET" "${DBCPU[@]}" mongo:8 --wiredTigerCacheSizeGB 1 >/dev/null &&
        ready perf-mongo mongosh --quiet --eval 'db.runCommand({ping: 1})' ;;
    sqlite) ;;
  esac
}

stop_db() {
  case $1 in
    mysql) stop perf-mysql ;; mariadb) stop perf-mariadb ;; sqlserver) stop perf-mssql ;;
    elasticsearch) stop perf-es ;; opensearch) stop perf-os ;; mongodb) stop perf-mongo ;;
  esac
}

url() { # engine, database
  case $1 in
    postgres) echo "postgres://postgres:pw@perf-pg:5432/$2?sslmode=disable" ;;
    mysql) echo "mysql://root:pw@perf-mysql:3306/$2" ;;
    mariadb) echo "mysql://root:pw@perf-mariadb:3306/$2" ;;
    sqlserver) echo "sqlserver://sa:$PW@perf-mssql:1433?database=$2" ;;
    sqlite) echo "sqlite:///out/$2.db" ;;
    elasticsearch) echo "elasticsearch://perf-es:9200" ;;
    opensearch) echo "opensearch://perf-os:9200" ;;
    mongodb) echo "mongodb://perf-mongo:27017/$2" ;;
  esac
}

pgdb() { docker exec perf-pg psql -q -U postgres -c "DROP DATABASE IF EXISTS $1" -c "CREATE DATABASE $1"; }

perf() { # profile name, test, env assignments...
  local prof=$1 test=$2; shift 2
  local envs=() kv bin=perf.test
  [ "$test" = TestPerfDiff ] && bin=perf-diff.test
  for kv in "$@"; do envs+=(-e "$kv"); done
  docker run --rm --network "$NET" --cpuset-cpus 0,1 --memory 2g --memory-swap 2g \
    -v "$PWD/build:/bin/perf:ro" -v "$OUT:/out" "${envs[@]}" alpine:latest \
    "/bin/perf/$bin" -test.run "^$test\$" -test.v -test.timeout 6h -test.count 1 \
    -test.cpuprofile "/out/$prof.cpu" -test.memprofile "/out/$prof.mem"
}

run_step build env GOOS=linux GOARCH="$(go env GOARCH)" CGO_ENABLED=0 go test -c -tags perf -o build/perf.test ./datasync || exit 1
run_step build-diff env GOOS=linux GOARCH="$(go env GOARCH)" CGO_ENABLED=0 go test -c -tags perf -o build/perf-diff.test ./diff || exit 1
docker network create "$NET" >/dev/null 2>&1
log "spec: migrate cpuset 0,1 2g; each database cpuset 2,3 3g; rows=$ROWS follow=${FOLLOW}s"
run_step start-postgres start_db postgres || exit 1
run_step seed perf seed TestPerfSeed "PERF_SEED_URL=$(url postgres postgres)" "PERF_ROWS=$ROWS" || exit 1

for e in "${ENGINES[@]}"; do
  if [ "$e" != postgres ] && [ "$e" != sqlite ]; then
    run_step "start-$e" start_db "$e" || continue
  fi
  case $e in
    postgres) dev="$(url postgres postgres)" ;;
    mysql|mariadb) dev="$(url "$e" "")" ;;
    sqlserver) dev="sqlserver://sa:$PW@perf-mssql:1433" ;;
    sqlite) dev="sqlite:///out/diff-dev.db" ;;
    *) dev= ;;
  esac
  [ -n "$dev" ] && run_step "diff-$e" perf "diff-$e" TestPerfDiff "PERF_DEV_URL=$dev"
  db=perf
  [ "$e" = postgres ] && { db=copy_pg; pgdb copy_pg >/dev/null; }
  [ "$e" = mongodb ] && db=perf
  to=("PERF_SRC_URL=$(url postgres postgres)" "PERF_DST_URL=$(url "$e" "$db")" "PERF_DST_NAME=$e" "PERF_JOB=to_$e")
  run_step "copy-postgres-to-$e" perf "pg-to-$e" TestPerfCopy "${to[@]}"
  run_step "verify-postgres-to-$e" perf "verify-pg-to-$e" TestPerfVerify "${to[@]}"
  case $e in
    elasticsearch|opensearch|mongodb) stop_db "$e"; continue ;;
  esac
  run_step "check-postgres-to-$e" perf "check-pg-to-$e" TestPerfCheck "${to[@]}" "PERF_JOB=check_$e" "PERF_PREFIX=check_"
  rules=("${to[@]}" "PERF_JOB=rules_$e" "PERF_PREFIX=rules_" "PERF_RULES=1")
  run_step "copy-rules-postgres-to-$e" perf "rules-pg-to-$e" TestPerfCopy "${rules[@]}"
  run_step "verify-rules-postgres-to-$e" perf "verify-rules-pg-to-$e" TestPerfVerify "${rules[@]}"
  if [ "$e" != postgres ]; then
    pgdb "from_$e" >/dev/null
    run_step "copy-$e-to-postgres" perf "$e-to-pg" TestPerfCopy "PERF_SRC_URL=$(url "$e" "$db")" \
      "PERF_DST_URL=$(url postgres "from_$e")" "PERF_DST_NAME=postgres" "PERF_JOB=from_$e"
  fi
  pgdb "follow_$e" >/dev/null
  run_step "follow-$e-to-postgres" perf "follow-$e" TestPerfFollow "PERF_SRC_URL=$(url "$e" "$db")" \
    "PERF_DST_URL=$(url postgres "follow_$e")" "PERF_DST_NAME=postgres" "PERF_JOB=follow_$e" "PERF_SECONDS=$FOLLOW"
  stop_db "$e"
done

SCHEMAS=s1,s2,s3
run_step seed-schemas perf seed-schemas TestPerfSeedSchemas "PERF_SEED_URL=$(url postgres postgres)" "PERF_SCHEMAS=$SCHEMAS"
pgdb schemas_pg >/dev/null
run_step copy-schemas-postgres-to-postgres perf schemas TestPerfSchemas "PERF_SRC_URL=$(url postgres postgres)" \
  "PERF_DST_URL=$(url postgres schemas_pg)" "PERF_SCHEMAS=$SCHEMAS"

for p in "$OUT"/*.cpu; do
  [ -e "$p" ] || continue
  go tool pprof -top -nodecount 12 build/perf.test "$p" >"${p%.cpu}.cpu.top" 2>&1
  go tool pprof -top -sample_index=alloc_space -nodecount 12 build/perf.test "${p%.cpu}.mem" >"${p%.cpu}.alloc.top" 2>&1
done
log "--- steps"
printf '%s\n' "${STATUS[@]}" | tee -a "$OUT/summary.txt"
exit "$FAILED"
