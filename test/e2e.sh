#!/usr/bin/env bash
# End-to-end tests for the mysql-ha images. Pure docker CLI, one host, no
# compose — same harness style as redis-ha/postgres-ha. Every resource is
# labeled mysql-ha-e2e=1 and cleaned up on exit.
#
# Usage: ./test/e2e.sh [t_name ...]      (default: all tests)
#   MYSQL_VERSION=8.4 ./test/e2e.sh      (default 8.4)
#   KEEP=1 ./test/e2e.sh t_group_forms   (skip cleanup for debugging)

set -u

cd "$(dirname "$0")/.."

MYSQL_VERSION="${MYSQL_VERSION:-8.4}"
IMAGE="mysql-ha-e2e:${MYSQL_VERSION}"
HAPROXY_IMAGE="mysql-ha-e2e-haproxy:3.2"
NET="mysql-ha-e2e-net"
LABEL="mysql-ha-e2e=1"
ROOT_PW="e2e-root-pw"
REPL_PW="e2e-repl-pw"
SEEDS="mysql-1:3306,mysql-2:3306,mysql-3:3306"

# PITR scenario: a minio container stands in for the S3-compatible bucket.
# MINIO_HOST_PORT is set by start_minio() itself (docker-assigned at random).
MINIO_ROOT_USER="e2e-minio-user"
MINIO_ROOT_PASSWORD="e2e-minio-password"
PITR_BUCKET="mysql-pitr-e2e"
MINIO_HOST_PORT=""

# The server and its mc client, from pgsty's community-maintained build of
# minio/minio and minio/mc. Upstream stopped publishing anonymously pullable
# images: Docker Hub's `minio/minio` and `minio/mc` stopped resolving on
# 2026-09-11, and quay.io's copies answer 401 for every tag by 2026-09-29,
# so every `docker run` against them died on the pull and took all the PITR
# scenarios with it, on every branch at once. The fork is a drop-in (same
# `minio server` entrypoint, same `mc`, `sh` in the client image). Pinned to a
# release rather than to `latest` so the next thing that moves upstream
# cannot change what the suite runs underneath it.
MINIO_IMAGE="pgsty/minio:RELEASE.2026-08-04T00-00-00Z"
MC_IMAGE="pgsty/mc:RELEASE.2026-09-16T00-00-00Z"

PASS=0
FAIL=0
FAILED_TESTS=()

log()  { printf '\033[1;34m[e2e]\033[0m %s\n' "$*"; }
ok()   { printf '\033[1;32m[ ok ]\033[0m %s\n' "$*"; PASS=$((PASS+1)); }
bad()  { printf '\033[1;31m[fail]\033[0m %s\n' "$*"; FAIL=$((FAIL+1)); FAILED_TESTS+=("$*"); }

cleanup() {
  [ "${KEEP:-0}" = "1" ] && { log "KEEP=1 — leaving resources up"; return; }
  docker ps -aq --filter "label=$LABEL" | xargs -r docker rm -f >/dev/null 2>&1
  docker volume ls -q --filter "label=$LABEL" | xargs -r docker volume rm >/dev/null 2>&1
  docker network rm "$NET" >/dev/null 2>&1
}
trap cleanup EXIT

ensure_image() {
  if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    log "building $IMAGE"
    docker build -t "$IMAGE" -f mysql-wrapper/Dockerfile \
      --build-arg MYSQL_VERSION="$MYSQL_VERSION" . || { echo "image build failed"; exit 1; }
  fi
}

# ensure_haproxy_image — the edge image, built on demand. CI pre-builds it
# with its own cache (see .github/workflows/e2e.yml); locally the first edge
# scenario pays the Rust build once.
ensure_haproxy_image() {
  if ! docker image inspect "$HAPROXY_IMAGE" >/dev/null 2>&1; then
    log "building $HAPROXY_IMAGE"
    docker build -t "$HAPROXY_IMAGE" -f haproxy/Dockerfile . || return 1
  fi
}

ensure_network() {
  docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
}

# start_node <n> [extra docker args...] — boots mysql-N with the same env
# shape the Railway template stamps. NODE_IMAGE overrides the image for this
# one call (patch-skew scenarios boot members on different patch levels, the
# way a redeploy re-pulling the moving :8.4 tag does in production).
# NODE_SUFFIX appends to every hostname/alias/container name — the deletion
# scenarios park their nodes under the reserved `.invalid` TLD so a removed
# container's name resolves as authoritative NXDOMAIN on any resolver (bare
# names get environment-dependent answers once the container is gone).
start_node() {
  local n="$1"; shift
  local image="${NODE_IMAGE:-$IMAGE}"
  local host="mysql-$n${NODE_SUFFIX:-}"
  docker volume create --label "$LABEL" "mysql-ha-e2e-vol-$n" >/dev/null
  # --restart unless-stopped mirrors Railway's restart policy — and the clone
  # provisioning path DEPENDS on a restart: the clone recipient replaces its
  # datadir and shuts down, expecting the platform to boot it back up.
  docker run -d --label "$LABEL" --restart unless-stopped \
    --name "$host" --hostname "$host" \
    --network "$NET" --network-alias "$host" \
    -v "mysql-ha-e2e-vol-$n:/var/lib/mysql" \
    -e MYSQL_ROOT_PASSWORD="$ROOT_PW" \
    -e GR_REPLICATION_PASSWORD="$REPL_PW" \
    -e GR_SEEDS="$SEEDS" \
    -e RAILWAY_PRIVATE_DOMAIN="$host" \
    -e RAILWAY_ENVIRONMENT_ID="e2e-env" \
    -e RAILWAY_SERVICE_ID="svc-$host" \
    -e RAILWAY_VOLUME_MOUNT_PATH="/var/lib/mysql" \
    -e BOOTSTRAP_DWELL_SECONDS=5 \
    "$@" \
    "$image" >/dev/null
}

start_trio() { start_node 1; start_node 2; start_node 3; }

# Reaps the trio AND any node the scale-up chain added beside it. Every
# caller wants a clean slate, and t_scale_up_to_five starts mysql-4/mysql-5,
# which no scenario of its own removes — a node left behind holds ~650MiB of
# resident mysqld and a Group Replication retry loop for the ~37 minutes of
# suite that follow it, so the scenarios after the chain get five live mysqld
# to run against instead of three. Both spellings are swept because the
# scale-up nodes are started with no NODE_SUFFIX, and the suffixed scenarios
# have to clear them too.
teardown_trio() {
  local s="${NODE_SUFFIX:-}" n
  for n in 1 2 3 4 5; do
    docker rm -f "mysql-$n$s" "mysql-$n" >/dev/null 2>&1
    docker volume rm "mysql-ha-e2e-vol-$n" >/dev/null 2>&1
  done
}

# start_standalone <name> [extra docker args...] — boots a standalone
# (no GR_SEEDS) wrapper node under the given name/hostname. Used by the PITR
# scenario: archiving and restore are standalone-only in this version.
start_standalone() {
  local name="$1"; shift
  docker volume create --label "$LABEL" "mysql-ha-e2e-vol-$name" >/dev/null
  docker run -d --label "$LABEL" --restart unless-stopped \
    --name "$name" --hostname "$name" \
    --network "$NET" --network-alias "$name" \
    -v "mysql-ha-e2e-vol-$name:/var/lib/mysql" \
    -e MYSQL_ROOT_PASSWORD="$ROOT_PW" \
    -e RAILWAY_PRIVATE_DOMAIN="$name" \
    -e RAILWAY_ENVIRONMENT_ID="e2e-env" \
    -e RAILWAY_SERVICE_ID="svc-$name" \
    -e RAILWAY_VOLUME_MOUNT_PATH="/var/lib/mysql" \
    "$@" \
    "$IMAGE" >/dev/null
}

# start_edge <name> [extra docker args...] — an HAProxy edge pointed at the
# trio's hostnames, with the wiring the template stamps on it. Whether the
# data nodes are up does not matter to the stats page.
start_edge() {
  local name="$1"; shift
  docker run -d --label "$LABEL" --name "$name" --hostname "$name" \
    --network "$NET" --network-alias "$name" \
    -e MYSQL_NODES="$SEEDS" -e HEALTH_CHECK_PORT=8080 \
    "$@" \
    "$HAPROXY_IMAGE" >/dev/null
}

# edge_http_code <url> [wget args...] — the HTTP status a throwaway client on
# the e2e network gets for a URL, or 000 when nothing answered. busybox wget
# prints the status line with -S and repeats it in its "server returned
# error" line on a non-2xx answer; either form carries the code. Extra args
# are spliced into the wget command line as written, so quote a header value
# inside them.
edge_http_code() {
  local url="$1"; shift
  local code
  code="$(docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$HAPROXY_IMAGE" -c \
    "wget -S -T 5 -O /dev/null $* '$url' 2>&1 | sed -nE 's#.*HTTP/[0-9.]+ ([0-9]{3}).*#\1#p' | tail -1")"
  echo "${code:-000}"
}

# start_reverted_node <n> [extra docker args...] — boots mysql-N on its
# EXISTING volume the way the platform's HA -> standalone revert leaves it:
# same image, GR_ENABLED and GR_SEEDS stripped (GR_REPLICATION_PASSWORD goes
# with them), so the wrapper takes its standalone passthrough path over a
# datadir that was a group member.
start_reverted_node() {
  local n="$1"; shift
  local host="mysql-$n"
  docker run -d --label "$LABEL" --restart unless-stopped \
    --name "$host" --hostname "$host" \
    --network "$NET" --network-alias "$host" \
    -v "mysql-ha-e2e-vol-$n:/var/lib/mysql" \
    -e MYSQL_ROOT_PASSWORD="$ROOT_PW" \
    -e RAILWAY_PRIVATE_DOMAIN="$host" \
    -e RAILWAY_ENVIRONMENT_ID="e2e-env" \
    -e RAILWAY_VOLUME_MOUNT_PATH="/var/lib/mysql" \
    "$@" \
    "$IMAGE" >/dev/null
}

# ensure_minio_images — pull the two minio images once, up front, saying what
# the registry said when a pull fails. Every other `docker run` against them
# in this file discards stdout and stderr, so a pull that cannot succeed
# surfaces there as whatever the scenario could not do NEXT — a host port
# that cannot be read, a bucket listing that comes back empty — which is the
# same "I could not look" read as "nothing is there" that mc_count below
# exists to avoid. One pull, one honest error, before any of that.
ensure_minio_images() {
  local img err
  for img in "$MINIO_IMAGE" "$MC_IMAGE"; do
    docker image inspect "$img" >/dev/null 2>&1 && continue
    if ! err="$(docker pull -q "$img" 2>&1 >/dev/null)"; then
      log "could not pull $img: $err"
      return 1
    fi
  done
}

# start_minio — a minio container standing in for the S3-compatible bucket
# the PITR env contract points at, on the shared e2e network, with
# PITR_BUCKET pre-created via the mc client. The wrapper containers reach it
# over the network alias (never the host port); the host port is ONLY for
# this function's own readiness probe, and is docker-assigned at random
# (`-p 9000` with no host part) rather than a fixed guess, which collided
# with an unrelated local listener in practice.
start_minio() {
  ensure_minio_images || return 1
  docker volume create --label "$LABEL" mysql-ha-e2e-minio-data >/dev/null
  local err
  if ! err="$(docker run -d --label "$LABEL" --name mysql-ha-e2e-minio --hostname mysql-ha-e2e-minio \
    --network "$NET" --network-alias mysql-ha-e2e-minio \
    -p 9000 \
    -v mysql-ha-e2e-minio-data:/data \
    -e MINIO_ROOT_USER="$MINIO_ROOT_USER" -e MINIO_ROOT_PASSWORD="$MINIO_ROOT_PASSWORD" \
    "$MINIO_IMAGE" server /data 2>&1 >/dev/null)"; then
    log "minio container did not start: $err"
    return 1
  fi

  MINIO_HOST_PORT="$(docker port mysql-ha-e2e-minio 9000/tcp | head -1 | awk -F: '{print $NF}')"
  [ -n "$MINIO_HOST_PORT" ] || { log "could not determine minio's assigned host port"; return 1; }

  wait_until 60 "minio up" \
    bash -c "curl -sf http://localhost:$MINIO_HOST_PORT/minio/health/live >/dev/null 2>&1" \
    || return 1

  # the mc image's entrypoint is `mc` itself, not a shell — override it to chain
  # the alias-set and bucket-create in one container.
  docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc mb --ignore-existing e2e/$PITR_BUCKET >/dev/null" \
    >/dev/null 2>&1
}

# mc_rm_key <bucket-relative-key> — deletes exactly one object from the e2e
# minio bucket via a throwaway mc container (same alias-then-act pattern as
# start_minio's own bucket-create, since the alias config lives only inside
# that one throwaway container). Used by the PITR adversarial scenarios below
# to force a shipped binlog out of the archive after the fact — standing in
# for an object a bucket lifecycle rule expired, or one that was simply
# corrupted/dropped — which is a deterministic way to punch a hole in the
# archive without racing the archiver's own ~10s ship-poll timing.
mc_rm_key() {
  docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc rm e2e/$PITR_BUCKET/$1" \
    >/dev/null 2>&1
}


# mc_put_key <key> <content> — write an object straight into the archive
# bucket. Used by the retention scenario to forge archive objects with old
# timestamps, which is the only way to exercise a horizon measured in days
# inside a test run.
mc_put_key() {
  docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && printf '%s' '$2' | mc pipe e2e/$PITR_BUCKET/$1" \
    >/dev/null 2>&1
}

# mc_count <prefix> — print how many objects live under a prefix.
#
# Returns non-zero, printing nothing, when the listing itself could not be
# performed. That distinction is the whole point: an earlier version of this
# harness compared raw command output against "" and so read "I could not
# look" as "nothing is there" — which silently turned a retention sweep that
# never ran into a passing test, in both directions. `mc find` answers rc=0
# with the keys when the prefix has objects, and rc=1 with "does not exist"
# when it genuinely holds none; anything else is a broken listing, not zero.
mc_count() {
  local out rc
  out="$(docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc find e2e/$PITR_BUCKET/$1" 2>&1)"
  rc=$?
  if [ "$rc" -eq 0 ]; then
    printf '%s\n' "$out" | grep -c "^e2e/" || true
    return 0
  fi
  case "$out" in
    *"does not exist"*) echo 0; return 0 ;;
  esac
  log "mc listing FAILED for prefix '$1' (rc=$rc): $out"
  return 1
}

# mc_exists <exact-key> — true/false on whether exactly this object exists.
# `mc find` walks a path's CHILDREN, so a leaf key with nothing "inside" it
# reports zero matches regardless of whether the leaf itself exists — every
# object this suite checks by exact key (the shared-history marker, one per
# archive) needs `mc stat` instead, which resolves the key directly.
mc_exists() {
  docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc stat e2e/$PITR_BUCKET/$1 >/dev/null 2>&1"
}

# mc_cat <key> — the object's bytes on stdout; the caller decompresses and
# greps. Used to read what a full backup's dump actually carries.
mc_cat() {
  docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc cat e2e/$PITR_BUCKET/$1" 2>/dev/null
}

# mc_count_matching <prefix> <substring> — objects under a prefix whose key
# contains a substring. Same fail-loud contract as mc_count.
mc_count_matching() {
  local out rc
  out="$(docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc find e2e/$PITR_BUCKET/$1" 2>&1)"
  rc=$?
  if [ "$rc" -eq 0 ]; then
    printf '%s\n' "$out" | grep -c "$2" || true
    return 0
  fi
  case "$out" in
    *"does not exist"*) echo 0; return 0 ;;
  esac
  log "mc listing FAILED for prefix '$1' (rc=$rc): $out"
  return 1
}

# prefix_is_empty <prefix> — wait_until predicate. Fails (so the wait keeps
# going and ultimately times out loudly) when the listing itself broke, rather
# than reporting a phantom success.
prefix_is_empty() {
  local n
  n="$(mc_count "$1")" || return 1
  [ "$n" = "0" ]
}

# mc_find_keys <prefix> — print every object key under a prefix, relative to
# the bucket (what the platform's own listing sees). Same fail-loud contract
# as mc_count: a listing that could not be performed returns non-zero and
# prints nothing, so a caller never reads "I could not look" as "nothing is
# there".
mc_find_keys() {
  local out rc
  out="$(docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc find e2e/$PITR_BUCKET/$1" 2>&1)"
  rc=$?
  if [ "$rc" -eq 0 ]; then
    printf '%s\n' "$out" | grep "^e2e/" | sed "s#^e2e/$PITR_BUCKET/##"
    return 0
  fi
  case "$out" in
    *"does not exist"*) return 0 ;;
  esac
  log "mc listing FAILED for prefix '$1' (rc=$rc): $out"
  return 1
}

# mc_cat_key <exact-key> — print an object's content; non-zero when it could
# not be read.
mc_cat_key() {
  docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc cat e2e/$PITR_BUCKET/$1" 2>/dev/null
}

# mc_put_key <key> <content> — write an object straight into the archive
# bucket. Used by the retention scenario to forge archive objects with old
# timestamps, which is the only way to exercise a horizon measured in days
# inside a test run.
mc_put_key() {
  docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && printf '%s' '$2' | mc pipe e2e/$PITR_BUCKET/$1" \
    >/dev/null 2>&1
}

# sql <node> <statement> — root SQL over the node's local socket.
sql() {
  local node="$1"; shift
  docker exec "$node" mysql -uroot -p"$ROOT_PW" --batch --skip-column-names -e "$1" 2>/dev/null
}

# wait_standalone_sql_ready <node> <timeout-seconds> — a fresh standalone is
# ready once root authenticates on the serving mysqld. Standalone /health
# follows mysqladmin ping (Access denied counts as alive), so it answers 200
# while docker-entrypoint's init-phase server is still loading time zones,
# before the root password is applied, and that server is restarted once
# setup finishes (@@skip_networking=1 until then).
wait_standalone_sql_ready() {
  local node="$1" timeout="$2"
  wait_until "$timeout" "$node serves authenticated SQL" bash -c \
    '[ "$(docker exec '"$node"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT @@skip_networking" 2>/dev/null)" = 0 ]'
}

# role_code <from-node> <target-node> — HTTP status class of /role (200|503).
role_code() {
  if docker exec "$1" wget -q -O /dev/null "http://$2:8080/role" 2>/dev/null; then
    echo 200
  else
    echo 503
  fi
}

# role_codes <via> <node>... — the /role answers of several nodes joined with
# "/", for a message.
role_codes() {
  local via="$1"; shift
  local out="" node
  for node in "$@"; do out="${out:+$out/}$(role_code "$via" "$node")"; done
  printf '%s' "$out"
}

# exactly_one_primary <via> <node>... — wait_until predicate: exactly one of
# the nodes answers /role 200. The wrapper's role view trails Group
# Replication's ONLINE by a poll, so right after a re-form every member can
# still answer 503 for a moment — a one-shot read there is a coin flip
# (2026-09-10: 503/503/503 the instant the fresh first seed had caught up, in
# an otherwise green run).
exactly_one_primary() {
  local via="$1"; shift
  local n200=0 node
  for node in "$@"; do
    [ "$(role_code "$via" "$node")" = "200" ] && n200=$((n200+1))
  done
  [ "$n200" = "1" ]
}

online_members() {
  sql "$1" "SELECT COUNT(*) FROM performance_schema.replication_group_members WHERE MEMBER_STATE='ONLINE'" || echo 0
}

has_n_online() { [ "$(online_members "$1" | tr -d '[:space:]')" = "$2" ]; }

# group_online_excluding <probe-node> <n> <excluded-host> — exactly <n>
# members ONLINE and <excluded-host> is not one of them. Plain "N online"
# can't tell a bad 2-node group (the fresh pair, without the adopted node)
# from a GOOD partial convergence (the adopted node plus one fresh node,
# the other still mid-clone) — both report the same count.
group_online_excluding() {
  local probe="$1" n="$2" excluded="$3"
  [ "$(online_members "$probe" | tr -d '[:space:]')" = "$n" ] || return 1
  ! sql "$probe" \
    "SELECT MEMBER_HOST FROM performance_schema.replication_group_members WHERE MEMBER_STATE='ONLINE'" \
    | grep -qx "$excluded"
}

# wait_until <timeout-s> <description> <command...>
#
# The predicate runs in THIS shell, so a harness function is a valid predicate
# (`wait_until 60 "..." group_is_fully_online mysql-1`). A predicate wrapped in
# `bash -c` is a fresh process that inherits no shell functions: a harness
# function called inside one is "command not found", the predicate is false on
# every poll, and the wait burns its whole budget before reporting a timeout
# that names the symptom instead of the cause (PR #74, run 34569526769: forty
# `current_primary: command not found` lines, then "mysql-2 never became the
# primary" on a switchover that had in fact completed). Resolve the predicate
# once up front so that mistake fails immediately, and says what it is.
wait_until() {
  local timeout="$1" desc="$2"; shift 2
  if ! command -v "$1" >/dev/null 2>&1; then
    log "BUG: wait_until predicate '$1' is not a command in this shell (waiting for: $desc)"
    return 1
  fi
  local waited=0
  until "$@"; do
    sleep 3
    waited=$((waited+3))
    if [ "$waited" -ge "$timeout" ]; then
      log "TIMEOUT ($timeout s) waiting for: $desc"
      return 1
    fi
  done
}

# resources — host memory and live-container count. The suite runs
# unbounded mysqld processes (no --memory, so each sizes its buffer pool from
# the 512MB no-cgroup fallback and settles around 660MiB resident) next to a
# full Rust image build, and when the runner runs out of RAM the kernel kills
# the harness mid-statement: run 33450193087 died to SIGKILL 48 minutes in
# with nothing in the log to say how much memory was in use, and the
# `if: always()` log upload never got to run either. Printed per scenario so
# the next one is diagnosable from the job log alone. Linux-only; a no-op on
# a developer's machine, where /proc/meminfo does not exist.
resources() {
  [ -r /proc/meminfo ] || return 0
  local avail total live
  avail="$(awk '/^MemAvailable:/{print int($2/1024)}' /proc/meminfo)"
  total="$(awk '/^MemTotal:/{print int($2/1024)}' /proc/meminfo)"
  live="$(docker ps -q --filter "label=$LABEL" | wc -l | tr -d ' ')"
  log "resources: ${avail}/${total} MiB available, $live container(s) up"
}

group_is_fully_online() { has_n_online "$1" 3; }

# any_role_200 <probe> <nodes...> — exit 0 when any listed node's /role
# answers 200. The view can report the group fully ONLINE one classify
# round (3s poll) before the wrapper lifts the membership write fence, so
# /role legitimately answers 503 for those seconds right after a
# re-formation; callers poll this instead of probing the instant ONLINE
# is observed.
any_role_200() {
  local probe="$1"; shift
  local n
  for n in "$@"; do
    docker exec "$probe" wget -q -O /dev/null "http://$n:8080/role" 2>/dev/null && return 0
  done
  return 1
}

# current_primary — prints the node name (mysql-N) whose /role answers 200,
# probing from mysql-2 (any live node works as probe origin).
current_primary() {
  local probe="$1"; shift
  local n
  for n in "$@"; do
    if [ "$(role_code "$probe" "$n")" = "200" ]; then
      echo "$n"
      return 0
    fi
  done
  return 1
}

# ---------------------------------------------------------------------------

t_group_forms_and_replicates() {
  log "t_group_forms_and_replicates"
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  ok "group formed with 3 ONLINE members"

  # Exactly the bootstrap candidate answers /role 200.
  local codes
  codes="$(role_code mysql-2 mysql-1)/$(role_code mysql-2 mysql-2)/$(role_code mysql-2 mysql-3)"
  if [ "$codes" = "200/503/503" ]; then
    ok "/role fence: only the primary answers 200 ($codes)"
  else
    bad "/role fence wrong: $codes (want 200/503/503)"
  fi

  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'from-primary') ON DUPLICATE KEY UPDATE v='from-primary';"
  wait_until 60 "row replicated to a secondary" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=1" 2>/dev/null)" = "from-primary" ]' \
    || { bad "write did not replicate to mysql-3"; return; }
  ok "write on primary visible on secondary"

  if sql mysql-2 "INSERT INTO t.kv VALUES (99,'rogue')" >/dev/null 2>&1; then
    bad "secondary accepted a direct write (super_read_only fence broken)"
  else
    ok "secondary refuses direct writes"
  fi
}

t_failover_on_primary_pause() {
  log "t_failover_on_primary_pause (reuses the running trio)"
  group_is_fully_online mysql-1 || { start_trio; wait_until 300 "3 ONLINE" group_is_fully_online mysql-1 || { bad "no group to fail over"; return; }; }

  docker pause mysql-1 >/dev/null
  log "primary paused; waiting for election"

  wait_until 120 "a new primary among mysql-2/3" \
    bash -c '[ "$(docker exec mysql-2 wget -q -O /dev/null http://mysql-2:8080/role 2>/dev/null && echo 200 || echo 503)" = "200" ] || [ "$(docker exec mysql-2 wget -q -O /dev/null http://mysql-3:8080/role 2>/dev/null && echo 200 || echo 503)" = "200" ]' \
    || { bad "no new primary elected after pause"; docker unpause mysql-1 >/dev/null; return; }

  local new_primary
  new_primary="$(current_primary mysql-2 mysql-2 mysql-3)"
  ok "new primary elected: $new_primary"

  sql "$new_primary" "INSERT INTO t.kv VALUES (2,'post-failover') ON DUPLICATE KEY UPDATE v='post-failover';" \
    && ok "write accepted by new primary" \
    || bad "new primary refused a write"

  # Bring the old primary back the way Railway would: the container restarts
  # and the boot orchestration joins the existing group.
  docker unpause mysql-1 >/dev/null
  docker restart mysql-1 >/dev/null
  wait_until 300 "old primary rejoined (3 ONLINE)" group_is_fully_online mysql-2 \
    || { bad "old primary did not rejoin"; return; }
  ok "old primary rejoined the group"

  wait_until 60 "post-failover row visible on rejoined node" \
    bash -c '[ "$(docker exec mysql-1 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=2" 2>/dev/null)" = "post-failover" ]' \
    || { bad "rejoined node missing post-failover write"; return; }
  ok "rejoined node caught up"

  if [ "$(role_code mysql-2 mysql-1)" = "503" ]; then
    ok "rejoined ex-primary is a secondary (/role 503)"
  else
    bad "rejoined ex-primary still answers /role 200"
  fi
}

t_cold_restart_preserves_group() {
  log "t_cold_restart_preserves_group (reuses the running trio)"
  group_is_fully_online mysql-2 || { bad "no group to cold-restart"; return; }

  # Stop secondaries first so the candidate (mysql-1) holds every transaction.
  docker stop mysql-2 mysql-3 >/dev/null
  docker stop mysql-1 >/dev/null
  log "all nodes stopped; starting them back up"
  docker start mysql-1 mysql-2 mysql-3 >/dev/null

  wait_until 300 "group reformed after cold restart" group_is_fully_online mysql-1 \
    || { bad "group did not reform after cold restart"; return; }
  ok "group reformed after full outage"

  local v
  v="$(sql mysql-1 "SELECT v FROM t.kv WHERE k=2")"
  if [ "$v" = "post-failover" ]; then
    ok "data survived the cold restart"
  else
    bad "data lost after cold restart (got: '$v')"
  fi

  # The view can report the group fully ONLINE one classify round (3s poll)
  # before the wrapper lifts the membership write fence, so /role legitimately
  # answers 503 for a few seconds right after a re-formation. Poll briefly
  # for exactly one 200 instead of probing the instant ONLINE is observed.
  local codes n200 waited=0
  codes="$(role_code mysql-2 mysql-1)/$(role_code mysql-2 mysql-2)/$(role_code mysql-2 mysql-3)"
  n200="$(printf '%s\n' "$codes" | tr '/' '\n' | grep -c 200)"
  while [ "$n200" != "1" ] && [ "$waited" -lt 30 ]; do
    # Zero 200s is the fence still lifting, which is what this poll waits
    # out. Two 200s is two nodes serving as writable primary at once — a
    # safety violation, never something to wait out. Fail on it immediately
    # so the poll cannot turn a dual-primary flicker into a pass.
    if [ "$n200" -gt 1 ]; then
      bad "expected exactly one 200 after cold restart, got $codes"
      return
    fi
    sleep 3; waited=$((waited+3))
    codes="$(role_code mysql-2 mysql-1)/$(role_code mysql-2 mysql-2)/$(role_code mysql-2 mysql-3)"
    n200="$(printf '%s\n' "$codes" | tr '/' '\n' | grep -c 200)"
  done
  if [ "$n200" = "1" ]; then
    ok "exactly one primary after cold restart ($codes)"
  else
    bad "expected exactly one 200 after cold restart, got $codes"
  fi
}

# seed_adopted_volume <n> — a standalone volume for mysql-<n> with one row of
# never-binlogged base data, the way a converted customer database arrives:
# Railway's standalone template runs with binlog off, so nothing about this
# data is visible to any GTID comparison.
seed_adopted_volume() {
  local n="$1"
  docker volume create --label "$LABEL" "mysql-ha-e2e-vol-$n" >/dev/null
  docker run -d --label "$LABEL" --name "seed-mysql-$n" --network "$NET" \
    -v "mysql-ha-e2e-vol-$n:/var/lib/mysql" \
    -e MYSQL_ROOT_PASSWORD="$ROOT_PW" -e MYSQL_DATABASE=railway \
    "mysql:${MYSQL_VERSION}" \
    mysqld --disable-log-bin --performance_schema=0 >/dev/null
  wait_until 240 "standalone seed mysqld up" \
    bash -c 'docker exec seed-mysql-'"$n"' mysql -uroot -p'"$ROOT_PW"' -e "SELECT 1" >/dev/null 2>&1' \
    || return 1
  docker exec "seed-mysql-$n" mysql -uroot -p"$ROOT_PW" -e \
    "CREATE TABLE railway.legacy (id INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO railway.legacy VALUES (1, 'pre-conversion');" 2>/dev/null
  docker stop "seed-mysql-$n" >/dev/null && docker rm "seed-mysql-$n" >/dev/null
}

# 2026-09-08, production: a standalone database was converted to HA; the
# root's own deploy failed (registry credentials), so its name never resolved.
# The two fresh replicas waited out the peer-gone dwell, WAIVED the root as a
# deleted peer and bootstrapped a fresh, EMPTY group — which the edge then
# served for two days while the customer's data sat on the root's volume. The
# waiver exists for peers the platform deleted; a node that has never been a
# group member cannot tell a deleted peer from one that never came up, and it
# has nothing to lose by waiting, so it must not waive. Fresh members wait for
# every declared seed, and the group forms around the adopted data once the
# root arrives.
t_fresh_members_wait_for_a_seed_they_never_met() {
  local t=t_fresh_members_wait_for_a_seed_they_never_met
  log "$t"
  # Same discipline as t_deleted_peer_unfences_bootstrap: clear whatever trio
  # is live under its REAL identity before switching NODE_SUFFIX, or the
  # teardown below targets the wrong names and leaves that trio running.
  teardown_trio
  # The gate under test only engages once a peer's name is PROVABLY gone: the
  # probe answers Gone on an authoritative NXDOMAIN and on nothing else
  # (dns_probe.rs — RCODE 3 is Gone, every other rcode, NODATA, SERVFAIL and
  # timeout are ExistsOrUnknown, which keeps the fence up for a reason that
  # has nothing to do with waiving). A bare docker name that was never
  # registered is forwarded upstream and comes back as one of those, so the
  # fresh pair would hold for the trivial reason and the scenario would prove
  # nothing. Names under the reserved .invalid TLD (RFC 2606) are guaranteed
  # NXDOMAIN, so the live pair still resolves through its docker alias while
  # the root that never starts is deletion-proven — the exact state a node
  # that MAY waive acts on, which is what makes a fresh node's refusal to
  # waive meaningful. Same device as the two waiver scenarios below.
  local NODE_SUFFIX=".fs.e2e.invalid"
  local SEEDS="mysql-1$NODE_SUFFIX:3306,mysql-2$NODE_SUFFIX:3306,mysql-3$NODE_SUFFIX:3306"
  local n1="mysql-1$NODE_SUFFIX" n2="mysql-2$NODE_SUFFIX" n3="mysql-3$NODE_SUFFIX"

  seed_adopted_volume 1 || { bad "$t" "standalone seed never came up"; teardown_trio; return; }
  ok "adopted volume seeded for $n1 (binlog off, 1 row of base data)"

  # The root never starts; the fresh pair sees its name authoritatively gone.
  start_node 2 -e PEER_GONE_DWELL_SECONDS=20
  start_node 3 -e PEER_GONE_DWELL_SECONDS=20
  # A fresh node initialises its datadir before it probes anyone; CI takes
  # minutes for that, so the budget is the same as the other fresh-node waits.
  wait_until 300 "fresh pair sees the root's name gone" \
    node_logged "$n2" "is no longer on the private network. Giving up on it if that persists" \
    || { bad "$t" "$n2 never noticed the root's name was gone"; dump_node_log "$n2"; teardown_trio; return; }
  # Past the dwell (20 s) with a wide margin: no waiver, no bootstrap.
  sleep 75
  if any_role_200 "$n2" "$n2" "$n3"; then
    bad "$t" "the fresh pair bootstrapped a group WITHOUT the adopted root — the empty group the customer saw on 2026-09-08"
  else
    ok "fresh pair holds: no primary without the adopted root, well past the dwell"
  fi
  node_logged "$n2" "This node has no data of its own yet, so it won't start a cluster without them" \
    && ok "$n2 said why it is not waiving the gone peer" \
    || bad "$t" "$n2 did not log the never-a-member reason for holding"
  node_logged "$n2" "bootstrapping a new group" \
    && bad "$t" "$n2 bootstrapped a group while the adopted root was absent" \
    || ok "$n2 never bootstrapped"

  # The root arrives: the group forms around ITS data.
  start_node 1
  wait_until 500 "group fully ONLINE around the adopted root" group_is_fully_online "$n1" \
    || { bad "$t" "group never formed once the adopted root arrived"; dump_node_log "$n1"; teardown_trio; return; }
  local v
  v="$(sql "$n3" "SELECT v FROM railway.legacy WHERE id=1")"
  [ "$v" = "pre-conversion" ] \
    && ok "the adopted base data reached a fresh member (cloned, not skipped)" \
    || bad "$t" "fresh member is missing the adopted base data (got: '$v')"
  local primary
  primary="$(current_primary "$n2" "$n1" "$n2" "$n3")"
  [ -n "$primary" ] && ok "one primary after the root arrived ($primary)" || bad "$t" "no primary after the root arrived"
  teardown_trio
}

# The second layer, for a group that formed without the adopted root anyway
# (an older build's waiver, a foreign group at the same seeds): the root
# holds base data that predates any GTID history and the live group carries
# no trace of it. Joining would hide that data behind an empty primary, and a
# recovery conflict would reclone this datadir off the empty group. The root
# refuses to join, says so, keeps its data and stays fenced — the operator
# decides which history wins.
t_adopted_root_refuses_a_group_that_formed_without_its_data() {
  local t=t_adopted_root_refuses_a_group_that_formed_without_its_data
  log "$t"
  teardown_trio
  seed_adopted_volume 1 || { bad "$t" "standalone seed never came up"; return; }

  # A legitimate two-member group that never knew mysql-1.
  local SEEDS="mysql-2:3306,mysql-3:3306"
  start_node 2
  start_node 3
  wait_until 300 "fresh pair forms its own group" has_n_online mysql-2 2 \
    || { bad "$t" "the two-member group never formed"; return; }
  ok "a group formed without the adopted root (2 ONLINE)"

  # The adopted root arrives declaring all three seeds.
  SEEDS="mysql-1:3306,mysql-2:3306,mysql-3:3306"
  start_node 1
  wait_until 180 "the adopted root refuses the group" \
    bash -c 'docker logs mysql-1 2>&1 | grep -q "refusing to join"' \
    || { bad "$t" "the adopted root never refused a group that carries no trace of its data"; docker logs mysql-1 2>&1 | tail -40; return; }
  ok "the adopted root refused to join, and said why"
  sleep 20
  [ "$(has_n_online mysql-2 2; echo $?)" = "0" ] \
    && ok "the group stayed at its two members" \
    || bad "$t" "the group's membership changed after the refusal ($(online_members mysql-2 | tr -d '[:space:]') ONLINE)"
  local mine
  mine="$(sql mysql-1 "SELECT MEMBER_STATE FROM performance_schema.replication_group_members WHERE MEMBER_HOST LIKE 'mysql-1%'")"
  [ -z "$mine" ] && ok "the adopted root never became a member" || bad "$t" "the adopted root joined as $mine"
  node_logged mysql-1 "cloning instead of binlog recovery" \
    && bad "$t" "the adopted root cloned off the empty group — its data would be gone" \
    || ok "the adopted root never cloned off the empty group"
  node_logged mysql-1 "the writes it had that the primary never received are discarded" \
    && bad "$t" "the adopted root's data was treated as a stale fork" \
    || ok "the adopted root's data was not treated as a stale fork"
  [ "$(sql mysql-1 "SELECT v FROM railway.legacy WHERE id=1")" = "pre-conversion" ] \
    && ok "the adopted root still holds its data" \
    || bad "$t" "the adopted root lost its data"
  [ "$(role_code mysql-2 mysql-1)" = "503" ] \
    && ok "the refusing root answers /role 503 (fenced, not serving as a lone primary)" \
    || bad "$t" "the refusing root answers /role 200"
  teardown_trio
}

# ---------------------------------------------------------------------------
# Fresh-cluster start ordering. Every volume is empty, so no node holds data
# of its own: whatever order the platform happens to start them in, the trio
# must form exactly ONE group, the declared first seed (mysql-1, seed rank 0)
# must be the one that bootstraps it, and no node may come out of it carrying
# the adopted-volume marker — that marker means "this volume holds base data
# that predates any GTID history", and a fresh node never held any.

FRESH_RESET_LINE="fresh instance: local init GTID history reset"
BOOTSTRAP_LINE="bootstrapping a new group"
ADOPTED_LINE="adopted volume detected (data present, no GTID history)"
REFUSE_LINE="refusing to join"
PRE_GTID_MARKER="/var/lib/mysql/.railway_pre_gtid_data"

# log_count <node> <needle> — how many log lines of the container (every
# boot of it) hold <needle>.
log_count() { docker logs "$1" 2>&1 | grep -cF -- "$2"; }

# boots_answering <node> <n> — wait_until predicate: the wrapper has seen
# mysqld answer at least <n> times, i.e. the n-th boot reached orchestration.
boots_answering() { [ "$(log_count "$1" "mysqld is answering")" -ge "$2" ]; }

# has_pre_gtid_marker <node> — the adopted-volume marker is on the volume.
has_pre_gtid_marker() { docker exec "$1" test -e "$PRE_GTID_MARKER" 2>/dev/null; }

# bootstrapped_nodes <node>... — the nodes whose log says they bootstrapped a
# group, space-separated.
bootstrapped_nodes() {
  local out="" n
  for n in "$@"; do node_logged "$n" "$BOOTSTRAP_LINE" && out="${out:+$out }$n"; done
  printf '%s' "$out"
}

# group_fingerprint <node> — group name | ONLINE member uuids | this member's
# view id, as the node itself sees it. Identical on every node of one group.
group_fingerprint() {
  sql "$1" "SELECT CONCAT_WS('|', @@GLOBAL.group_replication_group_name,
      (SELECT GROUP_CONCAT(MEMBER_ID ORDER BY MEMBER_ID) FROM performance_schema.replication_group_members WHERE MEMBER_STATE='ONLINE'),
      (SELECT VIEW_ID FROM performance_schema.replication_group_member_stats WHERE MEMBER_ID=@@GLOBAL.server_uuid))"
}

# one_group_of_three <node>... — wait_until predicate: every node counts 3
# ONLINE members and all of them report the same group, membership and view.
one_group_of_three() {
  local first="" n fp
  for n in "$@"; do
    has_n_online "$n" 3 || return 1
    fp="$(group_fingerprint "$n")"
    [ -n "$fp" ] || return 1
    [ -z "$first" ] && first="$fp"
    [ "$fp" = "$first" ] || return 1
  done
}

# all_three_online — wait_until predicate: mysql-1, mysql-2 and mysql-3 each
# count 3 ONLINE members.
all_three_online() {
  local n
  for n in mysql-1 mysql-2 mysql-3; do has_n_online "$n" 3 || return 1; done
}

# row_on <node> <k> <v> — wait_until predicate: t.kv[k] = v on that node.
row_on() { [ "$(sql "$1" "SELECT v FROM t.kv WHERE k=$2")" = "$3" ]; }

# assert_fresh_trio_converges <t> <want-bootstrapper> — the shared end state
# of every fresh start-order scenario: one group, three ONLINE, one primary,
# exactly <want-bootstrapper> bootstrapped, a write reaches every node, and
# no node carries the adopted-volume marker. Returns 1 when the group never
# formed (the caller tears down).
assert_fresh_trio_converges() {
  local t="$1" want="$2" n
  wait_until 400 "3 ONLINE members on every node" all_three_online \
    || {
      bad "$t" "the trio never reached 3 ONLINE on every node ($(online_members mysql-1 | tr -d '[:space:]')/$(online_members mysql-2 | tr -d '[:space:]')/$(online_members mysql-3 | tr -d '[:space:]') ONLINE as seen by mysql-1/2/3)"
      for n in mysql-1 mysql-2 mysql-3; do
        log "--- $n (last lines)"; dump_node_log "$n" | tail -25
      done
      return 1
    }
  ok "3 ONLINE members as seen from every node"

  if wait_until 60 "every node reports the same group, membership and view" \
      one_group_of_three mysql-1 mysql-2 mysql-3; then
    ok "exactly one group: $(group_fingerprint mysql-1)"
  else
    bad "$t" "nodes disagree on the group: $(group_fingerprint mysql-1) / $(group_fingerprint mysql-2) / $(group_fingerprint mysql-3)"
  fi

  wait_until 30 "exactly one /role 200" exactly_one_primary mysql-2 mysql-1 mysql-2 mysql-3 \
    && ok "exactly one primary ($(current_primary mysql-2 mysql-1 mysql-2 mysql-3))" \
    || bad "$t" "expected exactly one /role 200, got $(role_codes mysql-2 mysql-1 mysql-2 mysql-3)"

  local booted
  booted="$(bootstrapped_nodes mysql-1 mysql-2 mysql-3)"
  if [ "$booted" = "$want" ]; then
    ok "$want bootstrapped the group, and nobody else did"
  else
    bad "$t" "bootstrapped by '$booted', want exactly '$want'"
  fi

  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)"
  if [ -n "$primary" ] && sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'fresh-start') ON DUPLICATE KEY UPDATE v='fresh-start';" >/dev/null; then
    local missing=""
    for n in mysql-1 mysql-2 mysql-3; do
      wait_until 60 "the write reached $n" row_on "$n" 1 fresh-start || missing="${missing:+$missing }$n"
    done
    [ -z "$missing" ] \
      && ok "a write on the primary ($primary) reached all three nodes" \
      || bad "$t" "the write on $primary never reached: $missing"
  else
    bad "$t" "could not write on the primary ('$primary')"
  fi

  for n in mysql-1 mysql-2 mysql-3; do
    if has_pre_gtid_marker "$n"; then
      bad "$t" "$n carries the adopted-volume marker $PRE_GTID_MARKER, but it started on an empty volume"
    fi
  done
  return 0
}

# fresh_node_restarted_before_join <t> <how> — boots mysql-3 alone on an
# empty volume, lets it finish its fresh init (the wrapper purges the init
# GTIDs) and sit polling for peers that are not there, then takes it down
# before it ever joined anything: <how> = restart (docker restart) or stop
# (left stopped; the caller starts it again). Records what the first boot
# looked like for the report.
fresh_node_restarted_before_join() {
  local t="$1" how="$2"
  start_node 3
  wait_until 300 "mysql-3 finished its fresh init" node_logged mysql-3 "$FRESH_RESET_LINE" \
    || { bad "$t" "mysql-3 never logged its fresh-instance GTID reset"; dump_node_log mysql-3 | tail -40; return 1; }
  sleep 10
  log "mysql-3 first boot: gtid_executed='$(sql mysql-3 "SELECT @@GLOBAL.gtid_executed")' mysql.gtid_executed rows=$(sql mysql-3 "SELECT COUNT(*) FROM mysql.gtid_executed")"
  has_pre_gtid_marker mysql-3 \
    && bad "$t" "mysql-3 carries the adopted-volume marker on its FIRST boot of an empty volume" \
    || ok "first boot of an empty volume: no adopted-volume marker"
  node_logged mysql-3 "$BOOTSTRAP_LINE" \
    && { bad "$t" "mysql-3 bootstrapped alone while its peers were absent"; return 1; }
  case "$how" in
    restart) docker restart mysql-3 >/dev/null ;;
    stop)    docker stop mysql-3 >/dev/null ;;
  esac
  log "mysql-3 taken down ($how) before it ever joined a group"
}

# second_boot_report <t> — once mysql-3's second boot is orchestrating, read
# what that boot sees: its GTID set and whether it marked itself adopted.
second_boot_report() {
  local t="$1"
  wait_until 240 "mysql-3's second boot reaches orchestration" boots_answering mysql-3 2 \
    || { bad "$t" "mysql-3's second boot never got mysqld answering"; dump_node_log mysql-3 | tail -40; return 1; }
  sleep 4
  log "mysql-3 second boot: gtid_executed='$(sql mysql-3 "SELECT @@GLOBAL.gtid_executed")' mysql.gtid_executed rows=$(sql mysql-3 "SELECT COUNT(*) FROM mysql.gtid_executed") fresh-reset lines=$(log_count mysql-3 "$FRESH_RESET_LINE")"
  if node_logged mysql-3 "$ADOPTED_LINE" || has_pre_gtid_marker mysql-3; then
    bad "$t" "mysql-3 marked its EMPTY volume as adopted on the second boot: $(docker logs mysql-3 2>&1 | grep -F "$ADOPTED_LINE" | tail -1)"
  else
    ok "mysql-3's second boot did not mistake its empty volume for adopted data"
  fi
}

# All volumes empty; mysql-2 and mysql-3 come up first and wait; the declared
# first seed arrives last. The waiting pair must not bootstrap without it,
# and once it arrives it is the one that does.
t_fresh_seed_starts_last() {
  local t=t_fresh_seed_starts_last
  log "$t"
  teardown_trio
  start_node 2
  start_node 3
  local n
  for n in mysql-2 mysql-3; do
    wait_until 300 "$n finished its fresh init" node_logged "$n" "$FRESH_RESET_LINE" \
      || { bad "$t" "$n never finished its fresh init"; dump_node_log "$n" | tail -40; teardown_trio; return; }
  done
  # Long past a few poll rounds (3 s) and the bootstrap dwell (5 s here).
  sleep 15
  if any_role_200 mysql-2 mysql-2 mysql-3; then
    bad "$t" "a primary exists while mysql-1 is absent ($(role_codes mysql-2 mysql-2 mysql-3))"
  else
    ok "mysql-2/mysql-3 serve no primary while mysql-1 is absent"
  fi
  local early
  early="$(bootstrapped_nodes mysql-2 mysql-3)"
  [ -z "$early" ] \
    && ok "neither mysql-2 nor mysql-3 bootstrapped while mysql-1 was absent" \
    || bad "$t" "$early bootstrapped while mysql-1 was absent"
  [ "$(online_members mysql-2 | tr -d '[:space:]')" = "0" ] \
    && ok "no group member ONLINE before mysql-1 arrives" \
    || bad "$t" "$(online_members mysql-2 | tr -d '[:space:]') member(s) ONLINE before mysql-1 arrived"

  start_node 1
  assert_fresh_trio_converges "$t" mysql-1
  teardown_trio
}

# All volumes empty, all three containers started at once.
t_fresh_simultaneous_start() {
  local t=t_fresh_simultaneous_start
  log "$t"
  teardown_trio
  start_node 1 &
  start_node 2 &
  start_node 3 &
  wait
  assert_fresh_trio_converges "$t" mysql-1
  teardown_trio
}

# A fresh, non-seed node restarted before it ever joined, while NO group
# exists yet: on its second boot the datadir is initialised but holds no
# GTIDs (the first boot purged the init ones), the same shape as an adopted
# standalone volume. The empty node must still lose the bootstrap tie-break
# to the declared first seed, and must not be treated as holding data.
t_fresh_restarted_node_does_not_win_bootstrap() {
  local t=t_fresh_restarted_node_does_not_win_bootstrap
  log "$t"
  teardown_trio
  fresh_node_restarted_before_join "$t" restart || { teardown_trio; return; }
  # mysql-3 alone: its peers are absent, so it cannot bootstrap — this read
  # sees the second boot's GTID set before any group exists.
  second_boot_report "$t" || { teardown_trio; return; }
  start_node 1
  start_node 2
  assert_fresh_trio_converges "$t" mysql-1
  teardown_trio
}

# A fresh node restarted before it joined, coming back to a group that formed
# while it was down — the scale-up shape: mysql-1/mysql-2 are the group (they
# declare each other only), mysql-3 is added with all three seeds. An empty
# node has nothing a group could lack, so it must join and catch up, not
# refuse the group as one that "formed without its data".
t_fresh_restarted_node_joins_formed_group() {
  local t=t_fresh_restarted_node_joins_formed_group
  log "$t"
  teardown_trio
  fresh_node_restarted_before_join "$t" stop || { teardown_trio; return; }
  (
    SEEDS="mysql-1:3306,mysql-2:3306"
    start_node 1
    start_node 2
  )
  wait_until 300 "mysql-1/mysql-2 form their group" has_n_online mysql-1 2 \
    || { bad "$t" "mysql-1/mysql-2 never formed a group"; dump_node_log mysql-1 | tail -40; teardown_trio; return; }
  ok "a group of mysql-1/mysql-2 formed while mysql-3 was down"
  docker start mysql-3 >/dev/null
  second_boot_report "$t" || { teardown_trio; return; }
  if wait_until 300 "mysql-3 joins the group (3 ONLINE)" has_n_online mysql-1 3; then
    ok "mysql-3 joined the group after its restart"
    wait_until 60 "every node reports the same group, membership and view" \
      one_group_of_three mysql-1 mysql-2 mysql-3 \
      && ok "exactly one group: $(group_fingerprint mysql-1)" \
      || bad "$t" "nodes disagree on the group: $(group_fingerprint mysql-1) / $(group_fingerprint mysql-2) / $(group_fingerprint mysql-3)"
    local primary
    primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)"
    sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'after-restart') ON DUPLICATE KEY UPDATE v='after-restart';" >/dev/null
    wait_until 60 "the write reached mysql-3" row_on mysql-3 1 after-restart \
      && ok "a write on the primary ($primary) reached mysql-3" \
      || bad "$t" "the write on $primary never reached mysql-3"
  else
    bad "$t" "mysql-3 never joined the group (state: '$(sql mysql-3 "SELECT MEMBER_STATE FROM performance_schema.replication_group_members WHERE MEMBER_ID=@@GLOBAL.server_uuid")')"
    docker logs mysql-3 2>&1 | grep -F "$REFUSE_LINE" | tail -2
    log "group as seen by mysql-1: $(group_fingerprint mysql-1) / by mysql-3: $(group_fingerprint mysql-3)"
    dump_node_log mysql-3 | tail -60
  fi
  node_logged mysql-3 "$REFUSE_LINE" \
    && bad "$t" "mysql-3 refused to join as if its empty volume held adopted data: $(docker logs mysql-3 2>&1 | grep -F "$REFUSE_LINE" | tail -1 | cut -c1-200)" \
    || ok "mysql-3 never refused the group"
  has_pre_gtid_marker mysql-3 \
    && bad "$t" "mysql-3 carries the adopted-volume marker $PRE_GTID_MARKER, but it started on an empty volume"
  teardown_trio
}

t_conversion_adopts_standalone_volume() {
  log "t_conversion_adopts_standalone_volume (fresh environment)"
  teardown_trio

  # Seed a volume the way Railway's standalone mysql template leaves it:
  # official image, binlog disabled, performance_schema off — so the data has
  # NO GTID history at all.
  docker volume create --label "$LABEL" mysql-ha-e2e-vol-1 >/dev/null
  docker run -d --label "$LABEL" --name seed-mysql --network "$NET" \
    -v mysql-ha-e2e-vol-1:/var/lib/mysql \
    -e MYSQL_ROOT_PASSWORD="$ROOT_PW" -e MYSQL_DATABASE=railway \
    "mysql:${MYSQL_VERSION}" \
    mysqld --disable-log-bin --performance_schema=0 >/dev/null

  wait_until 240 "standalone seed mysqld up" \
    bash -c 'docker exec seed-mysql mysql -uroot -p'"$ROOT_PW"' -e "SELECT 1" >/dev/null 2>&1' \
    || { bad "standalone seed never came up"; return; }

  docker exec seed-mysql mysql -uroot -p"$ROOT_PW" -e \
    "CREATE TABLE railway.legacy (id INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO railway.legacy VALUES (1, 'pre-conversion');" 2>/dev/null
  docker stop seed-mysql >/dev/null && docker rm seed-mysql >/dev/null
  ok "standalone volume seeded (binlog off, 1 row of base data)"

  # Convert: node 1 adopts the volume, nodes 2/3 are fresh. The fresh nodes
  # must CLONE (binlog recovery cannot reconstruct never-binlogged data) —
  # each clone shuts its server down and rides the restart policy back up.
  start_node 1
  start_node 2
  start_node 3

  wait_until 420 "converted group fully ONLINE" group_is_fully_online mysql-1 \
    || { bad "converted group never reached 3 ONLINE"; return; }
  ok "adopted volume bootstrapped a group; fresh nodes provisioned"

  for n in mysql-2 mysql-3; do
    local v
    v="$(sql "$n" "SELECT v FROM railway.legacy WHERE id=1")"
    if [ "$v" = "pre-conversion" ]; then
      ok "base (never-binlogged) data present on $n"
    else
      bad "base data MISSING on $n (got: '$v') — clone path failed"
    fi
  done

  sql mysql-1 "INSERT INTO railway.legacy VALUES (2, 'post-conversion');"
  wait_until 60 "post-conversion write replicated" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM railway.legacy WHERE id=2" 2>/dev/null)" = "post-conversion" ]' \
    || { bad "post-conversion write did not replicate"; return; }
  ok "post-conversion writes replicate"

  if [ "$(role_code mysql-2 mysql-1)" = "200" ]; then
    ok "adopting node is the primary (/role 200)"
  else
    bad "adopting node is not the primary"
  fi
}

# gr_state_field <from-node> <target-node> <json-field> — value of one field
# from the target's /gr/state, probed from another node's container (no host
# networking assumed). Empty string on any non-200/unreachable/unparseable
# answer.
gr_state_field() {
  local body
  body="$(docker exec "$1" wget -q -O - "http://$2:8080/gr/state" 2>/dev/null)" || return 0
  echo "$body" | grep -o "\"$3\":[a-zA-Z0-9]*" | head -1 | cut -d: -f2
}

# gr_state_code <from-node> <target-node> — like role_code, for /gr/state:
# "200" or "not-200" (connection-refused, not-yet-listening, and 503 are all
# indistinguishable via wget's exit code alone, and all equally count as
# "did not leak a premature answer" for this test's purposes).
gr_state_code() {
  if docker exec "$1" wget -q -O /dev/null "http://$2:8080/gr/state" 2>/dev/null; then
    echo 200
  else
    echo not-200
  fi
}

# t_adoption_survives_seed_disadvantaged_race — the adopted node is placed
# LAST in seed order (worst possible tie-break priority) and its adoption
# detection is artificially stalled well past the fresh pair's poll cadence
# and bootstrap dwell. Reproduces the exact race the pre-GTID-data tie-break
# exists to prevent: an about-to-be-adopted node's own /gr/state answering
# "empty dataset, no pre-GTID data" (true, until its one-time detection step
# runs) instead of "not ready" — which used to let the fresh nodes, seeing
# every peer "answer", form a group before ever comparing against the real
# data. The fix (adoption_checked gating /gr/state) refuses to answer AT ALL
# until detection completes, forcing the fresh pair through Undecidable
# instead. Assertion is against the PRIMARY specifically — that's the node
# every client actually talks to.
t_adoption_survives_seed_disadvantaged_race() {
  local t=t_adoption_survives_seed_disadvantaged_race
  teardown_trio
  # Adopted node (mysql-1) declared LAST — seed_rank 2, the worst priority.
  # A tie-break that (incorrectly) fell back to seed order alone would hand
  # bootstrap candidacy to mysql-2 (rank 0), never to the adopted node.
  local SEEDS="mysql-2:3306,mysql-3:3306,mysql-1:3306"

  docker volume create --label "$LABEL" mysql-ha-e2e-vol-1 >/dev/null
  docker run -d --label "$LABEL" --name seed-mysql --network "$NET" \
    -v mysql-ha-e2e-vol-1:/var/lib/mysql \
    -e MYSQL_ROOT_PASSWORD="$ROOT_PW" -e MYSQL_DATABASE=railway \
    "mysql:${MYSQL_VERSION}" \
    mysqld --disable-log-bin --performance_schema=0 >/dev/null
  wait_until 240 "standalone seed mysqld up" \
    bash -c 'docker exec seed-mysql mysql -uroot -p'"$ROOT_PW"' -e "SELECT 1" >/dev/null 2>&1' \
    || { bad "$t" "standalone seed never came up"; return; }
  docker exec seed-mysql mysql -uroot -p"$ROOT_PW" -e \
    "CREATE TABLE railway.legacy (id INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO railway.legacy VALUES (1, 'pre-conversion');" 2>/dev/null
  docker stop seed-mysql >/dev/null && docker rm seed-mysql >/dev/null
  ok "standalone volume seeded (binlog off, 1 row of base data)"

  # Stall mysql-1's adoption detection well past BOOTSTRAP_DWELL_SECONDS (5s)
  # and several POLL_INTERVAL (3s) cycles, so the fresh pair has every
  # opportunity to observe a stable (wrong, pre-fix) verdict and act on it.
  start_node 1 -e RAILWAY_TEST_ADOPTION_DETECTION_DELAY_MS=60000
  start_node 2
  start_node 3

  # Mechanism-level check, direct: mysql-1's own /gr/state must never answer
  # 200 for the whole stall — the gate this test exists to pin. Bounded to
  # 45s (comfortably inside the 60s stall, wide margin on both sides) so it
  # can only observe pre-gate behavior, not the legitimate 200 that follows
  # once the stall elapses.
  local leaked_early_answer=1 elapsed=0
  while [ "$elapsed" -lt 45 ]; do
    if [ "$(gr_state_code mysql-2 mysql-1)" = "200" ]; then
      leaked_early_answer=0
      break
    fi
    sleep 2
    elapsed=$((elapsed+2))
  done
  if [ "$leaked_early_answer" -eq 0 ]; then
    bad "$t" "mysql-1's /gr/state answered 200 during the stall — adoption_checked gate did not hold"
  else
    ok "mysql-1's /gr/state stayed non-200 for the whole probed stall window"
  fi

  # Wide margin on purpose: mysqld for the fresh pair is typically reachable
  # within ~10s of container start, leaving the rest of this 45s budget for
  # several full POLL_INTERVAL (3s) cycles to satisfy BOOTSTRAP_DWELL_SECONDS
  # (5s) well before the 60s stall lifts — no ambiguity between "the race
  # didn't have time to manifest" and "the fix actually holds".
  wait_until 45 "a 2-node group forms from the fresh pair, excluding mysql-1, while it is stalled" \
    group_online_excluding mysql-2 2 mysql-1
  local fresh_pair_bootstrapped=$?
  if [ "$fresh_pair_bootstrapped" -eq 0 ]; then
    bad "$t" "mysql-2/mysql-3 formed a 2-node group WITHOUT the adopted node while it was still stalled"
  fi

  # Generous on purpose: the stall alone is 60s, and if the fresh pair did
  # bootstrap early, correcting requires the adopted node to bootstrap ITS
  # OWN group after the stall and both fresh nodes to clone off it
  # sequentially (MySQL caps concurrent clones per donor at one) — full
  # datadir replace + container restart per node. The existing (unstalled,
  # single-clone-donor) conversion test already budgets 420s for one clone;
  # this one can need two, after a 60s head start.
  wait_until 500 "converged group fully ONLINE" group_is_fully_online mysql-2 \
    || { bad "$t" "group never reached 3 ONLINE after the stall elapsed"; return; }

  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)"
  [ -n "$primary" ] || { bad "$t" "no primary elected"; return; }

  local v
  v="$(sql "$primary" "SELECT v FROM railway.legacy WHERE id=1" 2>/dev/null)"
  if [ "$v" = "pre-conversion" ]; then
    ok "pre-conversion data present on the primary ($primary)"
  else
    bad "$t" "pre-conversion data MISSING on the primary ($primary) (got: '$v') — adopted data orphaned or lost"
  fi
}

t_scale_up_to_five() {
  log "t_scale_up_to_five (reuses the converted trio — new nodes must clone)"
  has_n_online mysql-1 3 || { bad "no 3-node group to scale"; return; }

  # New nodes get the SAME template-stamped seed list (the original trio) —
  # matching Railway's scale flow, where existing nodes are not re-stamped.
  start_node 4
  start_node 5

  wait_until 420 "5 ONLINE members" has_n_online mysql-1 5 \
    || { bad "scale-up never reached 5 ONLINE"; return; }
  ok "scaled 3 → 5 (fresh nodes provisioned by clone)"

  local v
  v="$(sql mysql-4 "SELECT v FROM railway.legacy WHERE id=1")"
  if [ "$v" = "pre-conversion" ]; then
    ok "never-binlogged base data present on scale-up node"
  else
    bad "scale-up node missing base data (got: '$v')"
  fi

  sql mysql-1 "INSERT INTO railway.legacy VALUES (3, 'post-scale') ON DUPLICATE KEY UPDATE v='post-scale';"
  wait_until 60 "write replicated to node 5" \
    bash -c '[ "$(docker exec mysql-5 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM railway.legacy WHERE id=3" 2>/dev/null)" = "post-scale" ]' \
    || { bad "write did not reach node 5"; return; }
  ok "writes replicate across all 5"
}

t_minority_partition_write_fence() {
  log "t_minority_partition_write_fence (reuses the 5-node group)"
  has_n_online mysql-1 5 || { bad "no 5-node group to partition"; return; }

  # Isolate the current primary: 1 vs 4 — the isolated side must fence.
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3 mysql-4 mysql-5)"
  [ -n "$primary" ] || { bad "no primary found pre-partition"; return; }
  log "partitioning primary $primary away from the group"
  docker network disconnect "$NET" "$primary"

  # The isolated ex-primary must fail its own /role (fence) — probed from
  # inside itself, since the network path to it is gone.
  wait_until 120 "isolated primary fences itself" \
    bash -c '! docker exec '"$primary"' wget -q -O /dev/null http://localhost:8080/role 2>/dev/null' \
    || { bad "isolated primary still answers /role 200 (split-brain window)"; docker network connect "$NET" "$primary"; return; }
  ok "isolated primary fenced (/role 503 on itself)"

  # The majority side must elect a replacement.
  local survivors=()
  for n in mysql-1 mysql-2 mysql-3 mysql-4 mysql-5; do
    [ "$n" = "$primary" ] || survivors+=("$n")
  done
  wait_until 120 "majority side elects a new primary" \
    bash -c 'for n in '"${survivors[*]}"'; do docker exec '"${survivors[0]}"' wget -q -O /dev/null "http://$n:8080/role" 2>/dev/null && exit 0; done; exit 1' \
    || { bad "majority side never elected a primary"; docker network connect "$NET" "$primary"; return; }
  local new_primary
  new_primary="$(current_primary "${survivors[0]}" "${survivors[@]}")"
  ok "majority elected new primary: $new_primary"

  sql "$new_primary" "INSERT INTO railway.legacy VALUES (4, 'during-partition') ON DUPLICATE KEY UPDATE v='during-partition';" \
    && ok "majority side accepts writes during the partition" \
    || bad "majority side refused a write during the partition"

  # Heal: reconnect + restart (Railway-style) — the ex-primary must come back
  # as a secondary with the partition-era write present.
  docker network connect "$NET" "$primary"
  docker restart "$primary" >/dev/null
  wait_until 420 "partitioned node rejoined (5 ONLINE)" has_n_online "$new_primary" 5 \
    || { bad "partitioned ex-primary did not rejoin"; return; }
  ok "partitioned ex-primary rejoined"

  wait_until 60 "partition-era write visible on rejoined node" \
    bash -c '[ "$(docker exec '"$primary"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM railway.legacy WHERE id=4" 2>/dev/null)" = "during-partition" ]' \
    || { bad "rejoined node missing partition-era write"; return; }
  ok "rejoined node caught up on partition-era writes"
}

# The LTS one step below the wrapper's series — the version a real customer's
# standalone is likely to be on when they convert. Seeding with THIS and
# booting the wrapper forces the cross-version InnoDB data-dictionary upgrade.
seed_prev_version() {
  case "$MYSQL_VERSION" in
    8.4) echo "8.0" ;;
    9.4) echo "8.4" ;;
    *)   echo "8.0" ;;
  esac
}

t_conversion_cross_version_upgrade() {
  local prev; prev="$(seed_prev_version)"
  log "t_conversion_cross_version_upgrade (seed mysql:$prev -> wrapper $MYSQL_VERSION)"
  teardown_trio

  # The failure mode this guards is the MySQL analogue of redis-ha's RDB
  # discovery: persistence formats change across versions, and a single-
  # version test never exercises the upgrade path. Railway's standalone
  # template floats forward, but a customer converting from an OLDER series
  # boots the (newer) HA wrapper against an older datadir — the adopting node
  # must run the InnoDB data-dictionary upgrade on start, and the pre-upgrade
  # data must survive it and clone-propagate to the fresh members.
  docker volume create --label "$LABEL" mysql-ha-e2e-vol-1 >/dev/null
  docker run -d --label "$LABEL" --name seed-mysql --network "$NET" \
    -v mysql-ha-e2e-vol-1:/var/lib/mysql \
    -e MYSQL_ROOT_PASSWORD="$ROOT_PW" -e MYSQL_DATABASE=railway \
    "mysql:$prev" \
    mysqld --disable-log-bin --performance_schema=0 >/dev/null

  wait_until 240 "old-version seed mysqld up" \
    bash -c 'docker exec seed-mysql mysql -uroot -p'"$ROOT_PW"' -e "SELECT 1" >/dev/null 2>&1' \
    || { bad "old-version seed never came up"; return; }

  local seeded_ver
  seeded_ver="$(docker exec seed-mysql mysql -uroot -p"$ROOT_PW" --batch --skip-column-names -e "SELECT @@version" 2>/dev/null)"
  docker exec seed-mysql mysql -uroot -p"$ROOT_PW" -e \
    "CREATE TABLE railway.legacy (id INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO railway.legacy VALUES (1, 'pre-upgrade');" 2>/dev/null
  docker stop seed-mysql >/dev/null && docker rm seed-mysql >/dev/null
  ok "seeded a mysql:$prev standalone volume (server $seeded_ver)"

  start_node 1
  start_node 2
  start_node 3

  wait_until 480 "cross-version converted group fully ONLINE" group_is_fully_online mysql-1 \
    || { bad "cross-version conversion never reached 3 ONLINE (data-dictionary upgrade may have wedged the adopting node)"; return; }
  ok "old-version volume upgraded in place + bootstrapped a group"

  # The upgrade must have actually run — the adopting node now reports the
  # wrapper's series, not the seeded one.
  local now_ver
  now_ver="$(sql mysql-1 "SELECT @@version")"
  if printf '%s' "$now_ver" | grep -q "^$MYSQL_VERSION"; then
    ok "adopting node upgraded $seeded_ver -> $now_ver"
  else
    bad "adopting node did not upgrade (still $now_ver, expected $MYSQL_VERSION.x)"
  fi

  # The pre-upgrade row must survive the data-dictionary upgrade AND clone to
  # the fresh members.
  local v1
  v1="$(sql mysql-1 "SELECT v FROM railway.legacy WHERE id=1")"
  [ "$v1" = "pre-upgrade" ] \
    && ok "pre-upgrade data survived the in-place upgrade on the primary" \
    || bad "pre-upgrade data LOST on the primary (got: '$v1')"

  for n in mysql-2 mysql-3; do
    local v
    v="$(sql "$n" "SELECT v FROM railway.legacy WHERE id=1")"
    [ "$v" = "pre-upgrade" ] \
      && ok "pre-upgrade data cloned to $n across the version bump" \
      || bad "pre-upgrade data MISSING on $n (got: '$v')"
  done

  sql mysql-1 "INSERT INTO railway.legacy VALUES (2, 'post-upgrade');"
  wait_until 60 "post-upgrade write replicated" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM railway.legacy WHERE id=2" 2>/dev/null)" = "post-upgrade" ]' \
    && ok "writes replicate on the upgraded cluster" \
    || bad "post-upgrade write did not replicate"
}

t_patch_skew_on_redeploy() {
  local old_image="mysql-ha-e2e:8.4.0"
  log "t_patch_skew_on_redeploy (group on 8.4.0; one member redeploys onto $IMAGE)"
  # Tear the previous scenario's group down BEFORE the build, not after: this
  # is a full Rust release build of the workspace, the heaviest thing the
  # suite does, and it took 8m15s on the CI runner on 2026-08-31. Building it
  # while the last group is still up parks every one of those nodes' mysqld
  # next to a parallel cargo build for the whole of it, which is the memory
  # peak of the entire job. Nothing here needs that group — the scenario
  # boots its own trio on the old patch below.
  teardown_trio
  docker image inspect "$old_image" >/dev/null 2>&1 || {
    log "building $old_image"
    docker build -t "$old_image" -f mysql-wrapper/Dockerfile \
      --build-arg MYSQL_VERSION=8.4.0 . || { bad "old-patch image build failed"; return; }
  }

  # Production reality this reproduces: data nodes carry the moving :8.4 tag
  # with NO auto-update, but ANY redeploy re-pulls the tag — a user redeploy,
  # a scale-up node, or the fleet monitor's crashed-node deploy-latest
  # self-heal — so one member lands on the newest patch while its siblings
  # stay on whatever they pulled at deploy time.
  NODE_IMAGE="$old_image" start_node 1
  NODE_IMAGE="$old_image" start_node 2
  NODE_IMAGE="$old_image" start_node 3

  wait_until 300 "3 ONLINE on the old patch" group_is_fully_online mysql-1 \
    || { bad "old-patch group never formed"; return; }
  local before_ver
  before_ver="$(sql mysql-1 "SELECT @@version")"
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'pre-skew') ON DUPLICATE KEY UPDATE v='pre-skew';"
  ok "group formed on $before_ver with data"

  # "Redeploy" mysql-2: same volume, image = the current tag. The datadir
  # patch-upgrades in place, then the higher-patch member rejoins the group.
  docker rm -f mysql-2 >/dev/null 2>&1
  start_node 2

  wait_until 420 "skewed member rejoined (3 ONLINE)" group_is_fully_online mysql-1 \
    || { bad "higher-patch member did not rejoin a lower-patch group"; return; }
  # Membership is observed from mysql-1; mysql-2's own SQL port lags ONLINE by
  # a few seconds (clone/upgrade restart window), so poll it before asserting.
  wait_until 120 "skewed member answers SQL locally" \
    bash -c '[ -n "$(docker exec mysql-2 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT 1" 2>/dev/null)" ]' \
    || { bad "rejoined member never accepted local SQL"; return; }
  local v2_ver
  v2_ver="$(sql mysql-2 "SELECT @@version")"
  ok "mixed-patch group healthy: mysql-2 on $v2_ver, siblings on $before_ver"

  # Answering local SQL is not the same as having replayed the recovery
  # backlog: the member accepts connections while its applier is still
  # catching up, so the pre-skew row can legitimately read empty for a few
  # seconds. The 2026-08-26 run read '' here and then saw the k=2 write —
  # issued AFTER this read — replicate 24s later, and GR applies in order, so
  # k=1 had landed too. Poll the row like the k=2 check below does; a row
  # that is genuinely gone still fails, with the same message.
  local v
  wait_until 60 "pre-skew row applied on the patch-upgraded member" \
    bash -c '[ "$(docker exec mysql-2 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=1" 2>/dev/null)" = "pre-skew" ]'
  v="$(sql mysql-2 "SELECT v FROM t.kv WHERE k=1")"
  [ "$v" = "pre-skew" ] \
    && ok "data intact on the patch-upgraded member" \
    || bad "data missing on patch-upgraded member (got '$v')"

  sql mysql-1 "INSERT INTO t.kv VALUES (2,'during-skew') ON DUPLICATE KEY UPDATE v='during-skew';"
  # A just-rejoined higher-patch member finishes distributed recovery and
  # applies this write within seconds normally, but under the full suite's
  # CPU contention certification/apply can lag — a tight window here used to
  # time out and then cascade into the rollback probe below (which fails on a
  # still-stabilizing group). return on failure so one slow apply can't be
  # read as two separate regressions.
  wait_until 240 "write replicates across the patch skew" \
    bash -c '[ "$(docker exec mysql-2 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=2" 2>/dev/null)" = "during-skew" ]' \
    && ok "writes replicate in the mixed-patch group" \
    || { bad "replication broken across patch skew"; return; }

  # Rollback probe — a deployment ROLLBACK boots the older binary against
  # the now-upgraded datadir. Within an LTS series this is SUPPORTED: the
  # server performs an automatic in-place downgrade on boot ("[MY-014064]
  # Server downgrade from X to Y"), rejoins, and keeps its data — verified
  # 2026-08-10 for both clean-shutdown and kill (rm -f, crash-recovery)
  # paths. An earlier revision of this probe waited only 20s, read the
  # mid-downgrade member as a refusal, and "documented" a hazard that does
  # not exist in the LTS model — this locks the REAL behavior instead.
  # (Cross-SERIES moves remain one-way — dump/reload only — but the image
  # tags pin the series, so no redeploy ever crosses that boundary.)
  docker rm -f mysql-2 >/dev/null 2>&1
  NODE_IMAGE="$old_image" start_node 2
  # Order matters: check mysql-2's OWN socket first, not mysql-1's group
  # view. group_is_fully_online reads mysql-1's membership table, which can
  # read stale-ONLINE for an instant right after `docker rm -f` — GR's
  # failure detection on mysql-1 hasn't necessarily flagged the removed peer
  # UNREACHABLE yet, so `wait_until`'s un-slept first check can pass before
  # mysql-2 has even started booting, let alone reached the downgrade step.
  # Waiting on mysql-2 answering SQL directly is real: it can only happen
  # after mysqld finishes init (downgrade included).
  wait_until 120 "rolled-back member answers SQL locally" \
    bash -c '[ -n "$(docker exec mysql-2 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT 1" 2>/dev/null)" ]' \
    || { bad "rolled-back member never booted (automatic in-place downgrade may have failed)"; return; }
  if docker logs mysql-2 2>&1 | grep -q "Server downgrade from"; then
    ok "server performed the automatic in-place downgrade on boot"
  else
    bad "member booted but no 'Server downgrade' log line — behavior changed, investigate"
  fi
  wait_until 420 "rolled-back member rejoined the group (3 ONLINE)" group_is_fully_online mysql-1 \
    || { bad "rolled-back member did not rejoin the group"; return; }
  local back_ver
  back_ver="$(sql mysql-2 "SELECT @@version")"
  printf '%s' "$back_ver" | grep -q "^8.4.0" \
    && ok "member is back on the rolled-back patch ($back_ver)" \
    || bad "expected 8.4.0 after rollback, got '$back_ver'"
  local v
  v="$(sql mysql-2 "SELECT v FROM t.kv WHERE k=2")"
  [ "$v" = "during-skew" ] \
    && ok "data intact across upgrade + rollback" \
    || bad "data missing after rollback (got '$v')"

  # And rolling forward again onto the current tag must also work.
  docker rm -f mysql-2 >/dev/null 2>&1
  start_node 2
  wait_until 420 "member re-upgraded onto the current patch" group_is_fully_online mysql-1 \
    && ok "re-redeploy onto the current patch works after a rollback" \
    || bad "member did not recover after returning to the current patch"
}

t_total_outage_after_failover() {
  log "t_total_outage_after_failover (first seed is BEHIND at the outage; ex-primary must bootstrap)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'pre-failover') ON DUPLICATE KEY UPDATE v='pre-failover';"

  # Fail over away from the first seed, then write — mysql-1 is now STRICTLY
  # behind the surviving members.
  docker stop mysql-1 >/dev/null
  wait_until 120 "failover away from the first seed" \
    bash -c 'docker exec mysql-2 wget -q -O /dev/null http://mysql-2:8080/role 2>/dev/null || docker exec mysql-2 wget -q -O /dev/null http://mysql-3:8080/role 2>/dev/null' \
    || { bad "no failover after stopping the first seed"; return; }
  local new_primary
  new_primary="$(current_primary mysql-2 mysql-2 mysql-3)"
  sql "$new_primary" "INSERT INTO t.kv VALUES (2,'post-failover') ON DUPLICATE KEY UPDATE v='post-failover';"
  ok "failed over to $new_primary and wrote while the first seed was down"

  # Total outage with that skew in place. With a FIXED bootstrap candidate
  # this deadlocks on restart: only the first seed may bootstrap, but it
  # refuses (its peers are ahead) — dynamic candidacy must let the
  # most-advanced node bootstrap instead, with no operator action.
  docker stop mysql-2 mysql-3 >/dev/null
  docker start mysql-1 mysql-2 mysql-3 >/dev/null

  wait_until 300 "group reformed with the first seed behind" group_is_fully_online mysql-2 \
    || { bad "group did not re-form after a total outage with a behind first seed (bootstrap deadlock)"; return; }
  ok "group re-formed without operator action"

  wait_until 60 "post-failover write visible on the caught-up first seed" \
    bash -c '[ "$(docker exec mysql-1 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=2" 2>/dev/null)" = "post-failover" ]' \
    || { bad "first seed missing the post-failover write after recovery"; return; }
  ok "first seed caught up on the writes it missed"

  wait_until 60 "exactly one primary answers /role 200" exactly_one_primary mysql-2 mysql-1 mysql-2 mysql-3 \
    && ok "exactly one primary after recovery ($(role_codes mysql-2 mysql-1 mysql-2 mysql-3))" \
    || bad "expected exactly one primary after recovery, got $(role_codes mysql-2 mysql-1 mysql-2 mysql-3)"
}

t_first_seed_permanent_loss() {
  log "t_first_seed_permanent_loss (volume destroyed; survivors re-form once a fresh node answers)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'survives-loss') ON DUPLICATE KEY UPDATE v='survives-loss';"
  wait_until 60 "seed write replicated" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=1" 2>/dev/null)" = "survives-loss" ]' \
    || { bad "seed write never replicated"; return; }

  # Total outage during which the first seed's VOLUME is destroyed — the
  # permanent-loss worst case: the survivors hold quorum and all the data,
  # but with a fixed candidate nothing may ever bootstrap again.
  docker stop mysql-2 mysql-3 >/dev/null
  docker rm -f mysql-1 >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-1 >/dev/null 2>&1
  docker start mysql-2 mysql-3 >/dev/null

  # Fail-closed while the lost peer is unreachable: its dataset can't be
  # compared, so nobody may bootstrap yet.
  sleep 30
  local codes
  codes="$(role_code mysql-2 mysql-2)/$(role_code mysql-2 mysql-3)"
  [ "$codes" = "503/503" ] \
    && ok "survivors hold fail-closed while the lost peer is unreachable ($codes)" \
    || bad "a survivor bootstrapped past an unreachable peer ($codes)"

  # The platform (a redeploy, or the fleet monitor's crashed-node self-heal)
  # brings a FRESH first seed back. It answers "empty dataset, no group" —
  # now every peer is comparable and a data-holding survivor must bootstrap.
  start_node 1
  wait_until 420 "group re-formed around the surviving data" group_is_fully_online mysql-2 \
    || { bad "survivors never re-formed after the fresh node answered (bootstrap deadlock)"; return; }
  ok "survivors re-formed the group"

  wait_until 120 "data recovered onto the fresh first seed" \
    bash -c '[ "$(docker exec mysql-1 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=1" 2>/dev/null)" = "survives-loss" ]' \
    || { bad "fresh first seed did not recover the surviving data"; return; }
  ok "fresh first seed recovered the dataset"

  wait_until 60 "exactly one primary answers /role 200" exactly_one_primary mysql-2 mysql-1 mysql-2 mysql-3 \
    && ok "exactly one primary after the loss recovery ($(role_codes mysql-2 mysql-1 mysql-2 mysql-3))" \
    || bad "expected exactly one primary, got $(role_codes mysql-2 mysql-1 mysql-2 mysql-3)"
}

t_password_variable_edit_does_not_rotate() {
  log "t_password_variable_edit_does_not_rotate (env drift must not lock the wrapper out)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (10,'before-drift') ON DUPLICATE KEY UPDATE v='before-drift';"

  # A fresh cluster must have persisted the pin — that is what survives the
  # variable edit below.
  docker exec mysql-1 test -f /var/lib/mysql/.railway_active_root_password \
    && ok "active-password pin persisted on the volume" \
    || bad "pin file missing after a healthy boot"

  # "Edit the variable": every node redeploys with a NEW env password while
  # the datadir keeps enforcing the real one (docker-entrypoint only applies
  # MYSQL_ROOT_PASSWORD at first init). Pre-pin, this locked the wrapper out
  # of its own mysqld on all three nodes at once: /health and /role both
  # 503'd everywhere and HAProxy dropped the whole backend set.
  docker rm -f mysql-1 mysql-2 mysql-3 >/dev/null 2>&1
  local real_pw="$ROOT_PW"
  ROOT_PW="rotated-by-variable-edit"
  start_trio
  ROOT_PW="$real_pw"

  # The wait itself is the assertion: online_members authenticates with the
  # ORIGINAL password, and /role can only answer 200 if the wrapper's own
  # connection (pinned) works.
  wait_until 300 "group re-forms on the pinned password" group_is_fully_online mysql-1 \
    || { bad "group never re-formed after the variable edit (wrapper locked out?)"; return; }

  # Same classify-round lag as the cold restart: /role can answer 503 for a
  # few seconds after the group reports ONLINE while the write fence lifts.
  # The wait itself is the assertion — poll instead of probing once.
  local primary
  if wait_until 30 "a writable primary is being served" \
      any_role_200 mysql-2 mysql-1 mysql-2 mysql-3; then
    primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)"
    ok "a writable primary is being served ($primary)"
  else
    bad "no node answers /role 200 after the variable edit"
    return
  fi

  [ "$(sql mysql-1 "SELECT v FROM t.kv WHERE k=10")" = "before-drift" ] \
    && ok "original password still authenticates and the data is intact" \
    || bad "original password no longer reads the dataset"

  # The drifted value must NOT have become the live credential.
  if docker exec mysql-1 mysql -uroot -p"rotated-by-variable-edit" -e "SELECT 1" >/dev/null 2>&1; then
    bad "the drifted env password authenticates — the edit rotated the live credential"
  else
    ok "the drifted env password does not authenticate (edit was a no-op)"
  fi

  # Writes still flow and replicate on the pinned credential.
  sql "$primary" "INSERT INTO t.kv VALUES (11,'after-drift') ON DUPLICATE KEY UPDATE v='after-drift';"
  wait_until 60 "post-drift write replicated" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=11" 2>/dev/null)" = "after-drift" ]' \
    || { bad "post-drift write never replicated"; return; }
  ok "writes replicate after the drifted redeploy"

  docker logs mysql-1 2>&1 | grep -q "The current password in MYSQL_ROOT_PASSWORD doesn't match the database's" \
    && ok "wrapper warned about the drifted variable" \
    || bad "no drift warning in the wrapper log"
}

# The edge's stats page (8404) is read-only but it maps the whole cluster.
# It must stay open on loopback (the in-container monitor and the Dockerfile
# HEALTHCHECK carry no credential), ask every other client for the account the
# template stamps on the edge (MYSQLUSER / MYSQLPASSWORD), and deny remote
# access outright when no credential exists. Without the gate both remote
# requests below answer 200.
t_haproxy_stats_page_authenticates_remote_clients() {
  log "t_haproxy_stats_page_authenticates_remote_clients (8404: loopback open, Basic auth elsewhere, denied without a credential)"
  ensure_haproxy_image || { bad "haproxy image build failed"; return; }
  docker rm -f mysql-ha-e2e-edge mysql-ha-e2e-edge-nocred >/dev/null 2>&1

  # Template shape: the edge carries the Data UI account.
  start_edge mysql-ha-e2e-edge -e MYSQLUSER=root -e MYSQLPASSWORD="$ROOT_PW"
  wait_until 60 "edge serves its stats page on loopback" \
    bash -c 'docker exec mysql-ha-e2e-edge wget -q -O /dev/null http://127.0.0.1:8404/stats 2>/dev/null' \
    || { bad "edge never served /stats on loopback"; return; }
  ok "loopback reaches /stats without a credential (monitor and healthcheck path)"

  local token bad_token code
  token="$(printf 'root:%s' "$ROOT_PW" | base64 | tr -d '\n')"
  bad_token="$(printf 'root:not-the-password' | base64 | tr -d '\n')"
  code="$(edge_http_code http://mysql-ha-e2e-edge:8404/stats)"
  [ "$code" = "401" ] && ok "bare remote request is refused (401)" || bad "bare remote request got $code, want 401"
  code="$(edge_http_code http://mysql-ha-e2e-edge:8404/stats "--header=\"Authorization: Basic $bad_token\"")"
  [ "$code" = "401" ] && ok "wrong password is refused (401)" || bad "wrong password got $code, want 401"
  code="$(edge_http_code http://mysql-ha-e2e-edge:8404/stats "--header=\"Authorization: Basic $token\"")"
  [ "$code" = "200" ] && ok "root + MYSQLPASSWORD is accepted (200)" || bad "authenticated request got $code, want 200"

  wait_until 90 "edge HEALTHCHECK healthy" \
    bash -c '[ "$(docker inspect -f "{{.State.Health.Status}}" mysql-ha-e2e-edge)" = "healthy" ]' \
    && ok "container HEALTHCHECK (loopback wget) reports healthy" \
    || bad "container HEALTHCHECK did not reach healthy ($(docker inspect -f '{{.State.Health.Status}}' mysql-ha-e2e-edge))"

  if docker logs mysql-ha-e2e-edge 2>&1 | grep -qF "$ROOT_PW"; then
    bad "the stats password appears in the edge's log (rendered config)"
  else
    ok "the stats password never reaches the logged config"
  fi

  # No credential at all: remote access is denied outright, loopback stays open.
  start_edge mysql-ha-e2e-edge-nocred
  wait_until 60 "credential-less edge serves loopback stats" \
    bash -c 'docker exec mysql-ha-e2e-edge-nocred wget -q -O /dev/null http://127.0.0.1:8404/stats 2>/dev/null' \
    || { bad "credential-less edge never served /stats on loopback"; return; }
  code="$(edge_http_code http://mysql-ha-e2e-edge-nocred:8404/stats)"
  [ "$code" = "403" ] && ok "without a credential remote access is denied (403)" || bad "credential-less remote request got $code, want 403"
  code="$(edge_http_code http://mysql-ha-e2e-edge-nocred:8404/stats "--header=\"Authorization: Basic $token\"")"
  [ "$code" = "403" ] && ok "a credential-less edge accepts no password either (403)" || bad "credential-less edge answered $code to a Basic header, want 403"

  docker rm -f mysql-ha-e2e-edge mysql-ha-e2e-edge-nocred >/dev/null 2>&1
}

# A volume reverted from HA to standalone still carries gr_recovery@'%' — a
# second account holding the root password with replication/admin grants
# that nothing uses once the node is alone. The first standalone boot must
# retire it (unlogged, like its creation), leave the data and the members
# that were NOT reverted untouched, and do nothing on a second boot. Without
# the cleanup the account count stays 1 and the log line never appears.
t_revert_to_standalone_drops_recovery_user() {
  log "t_revert_to_standalone_drops_recovery_user (HA -> standalone revert must not leave gr_recovery behind)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (30,'before-revert') ON DUPLICATE KEY UPDATE v='before-revert';"
  wait_until 60 "seed write replicated" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=30" 2>/dev/null)" = "before-revert" ]' \
    || { bad "seed write never replicated"; return; }

  local count_sql="SELECT COUNT(*) FROM mysql.user WHERE User='gr_recovery' AND Host='%'"
  [ "$(sql mysql-3 "$count_sql")" = "1" ] \
    && ok "member carries gr_recovery while it is in the group" \
    || { bad "expected gr_recovery on a group member"; return; }

  # Revert ONE member: same volume, HA variables stripped. The platform strips
  # them on every member of a reverted cluster; one is enough to prove the
  # cleanup and keeps the other two as a control.
  docker rm -f mysql-3 >/dev/null 2>&1
  start_reverted_node 3
  wait_until 240 "reverted node up standalone" \
    bash -c 'docker exec mysql-3 wget -q -O /dev/null http://mysql-3:8080/role 2>/dev/null' \
    || { bad "reverted node never came up standalone"; return; }
  ok "reverted node boots standalone on the ex-member datadir"

  wait_until 90 "recovery account retired" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "'"$count_sql"'" 2>/dev/null)" = "0" ]' \
    && ok "gr_recovery dropped on the standalone boot" \
    || bad "gr_recovery survived the revert"
  node_logged mysql-3 "dropped the Group Replication recovery account" \
    && ok "wrapper logged the cleanup" \
    || bad "no cleanup line in the wrapper log"
  if docker exec mysql-3 mysql -ugr_recovery -p"$REPL_PW" -e "SELECT 1" >/dev/null 2>&1; then
    bad "the recovery password still authenticates on the reverted node"
  else
    ok "the recovery password no longer authenticates on the reverted node"
  fi

  [ "$(sql mysql-3 "SELECT v FROM t.kv WHERE k=30")" = "before-revert" ] \
    && ok "data intact on the reverted node" \
    || bad "data missing on the reverted node"
  sql mysql-3 "INSERT INTO t.kv VALUES (31,'standalone-write') ON DUPLICATE KEY UPDATE v='standalone-write';" \
    && ok "reverted node takes writes standalone" \
    || bad "reverted node refused a write"

  # The members that were not reverted are untouched.
  [ "$(sql mysql-1 "$count_sql")" = "1" ] \
    && ok "remaining group members keep their recovery account" \
    || bad "a group member lost gr_recovery"
  # Expulsion is not instantaneous: the group has to suspect the departed
  # member, wait out group_replication_member_expel_timeout and install the
  # new view. The reverted node also comes back on the SAME hostname, so
  # mysql-3:3306 answers again — as a standalone server with no group plugin —
  # which is the shape where suspicion takes longest to settle. An instant
  # count read "3 ONLINE" on the first CI run of this scenario while the
  # reverted node was already standalone and taking writes.
  wait_until 180 "departed member expelled from the group view (2 ONLINE)" has_n_online mysql-1 2 \
    && ok "remaining members still form a group (2 ONLINE)" \
    || {
      bad "expected 2 ONLINE members, got $(online_members mysql-1 | tr -d '[:space:]')"
      log "  group view on mysql-1:"
      sql mysql-1 "SELECT MEMBER_HOST, MEMBER_PORT, MEMBER_STATE, MEMBER_ROLE FROM performance_schema.replication_group_members" | sed 's/^/    /'
      log "  reverted node's own view (empty = plugin not running) and write fence:"
      sql mysql-3 "SELECT COUNT(*) FROM performance_schema.replication_group_members" | sed 's/^/    members: /'
      sql mysql-3 "SELECT @@super_read_only" | sed 's/^/    super_read_only: /'
    }

  # Idempotent: a second standalone boot finds nothing to do and stays healthy.
  docker restart mysql-3 >/dev/null
  wait_until 240 "reverted node back up" \
    bash -c 'docker exec mysql-3 wget -q -O /dev/null http://mysql-3:8080/role 2>/dev/null' \
    || { bad "reverted node did not come back after a restart"; return; }
  [ "$(sql mysql-3 "$count_sql")" = "0" ] \
    && [ "$(docker logs mysql-3 2>&1 | grep -c "dropped the Group Replication recovery account")" = "1" ] \
    && ok "second standalone boot is a no-op" \
    || bad "second standalone boot changed or re-logged the cleanup"
}

# The template stamps GR_REPLICATION_PASSWORD as a reference to
# MYSQL_ROOT_PASSWORD, so editing the root variable changes both — while the
# live root password stays pinned. ensure_recovery_user used to rewrite each
# restarted member's local gr_recovery with the NEW value; no peer held it, the
# member could never join, and self-heal recloned with the same credential
# until the attempt cap parked it. The recovery credential now follows the
# root pin: an edited member rejoins ONLINE on the password the group still
# enforces, its gr_recovery is left on that password, and the wrapper says so.
t_coupled_password_edit_keeps_the_member_in_the_group() {
  log "t_coupled_password_edit_keeps_the_member_in_the_group (template shape: GR_REPLICATION_PASSWORD follows MYSQL_ROOT_PASSWORD)"
  teardown_trio
  local real_root="$ROOT_PW" real_repl="$REPL_PW"
  REPL_PW="$ROOT_PW"
  start_trio
  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 \
    || { REPL_PW="$real_repl"; bad "coupled group never formed"; return; }
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (20,'before-edit') ON DUPLICATE KEY UPDATE v='before-edit';"

  local primary member other
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { REPL_PW="$real_repl"; bad "no primary"; return; }
  for member in mysql-1 mysql-2 mysql-3; do [ "$member" != "$primary" ] && break; done
  for other in mysql-1 mysql-2 mysql-3; do [ "$other" != "$primary" ] && [ "$other" != "$member" ] && break; done
  local n="${member#mysql-}"

  # Edit the variable on ONE secondary and redeploy it, the way the platform
  # does: same volume, new MYSQL_ROOT_PASSWORD, GR_REPLICATION_PASSWORD moving
  # with it because it is a reference.
  # The member must catch up through the recovery channel, so a write lands
  # while it is down: that row can only arrive via distributed recovery, which
  # authenticates with the credential this change decides.
  docker rm -f "$member" >/dev/null 2>&1
  sql "$primary" "INSERT INTO t.kv VALUES (22,'while-away') ON DUPLICATE KEY UPDATE v='while-away';"
  ROOT_PW="rotated-by-variable-edit"; REPL_PW="$ROOT_PW"
  start_node "$n"
  ROOT_PW="$real_root"; REPL_PW="$real_root"

  wait_until 300 "edited member rejoins (3 ONLINE)" group_is_fully_online "$other" \
    || { REPL_PW="$real_repl"; bad "edited member never rejoined the group — the recovery credential did not follow the pin"; docker logs "$member" 2>&1 | tail -30; return; }
  ok "edited member rejoined ONLINE without anyone reverting the variable"
  wait_until 60 "while-away write recovered onto the rejoined member" \
    bash -c '[ "$(docker exec '"$member"' mysql -uroot -p'"$real_root"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=22" 2>/dev/null)" = "while-away" ]' \
    && ok "the write made while the member was away arrived through distributed recovery" \
    || bad "the write made while the member was away never arrived — recovery did not run with a credential the donors accept"
  node_logged "$member" "the recovery credential follows the pinned active password" \
    && ok "wrapper logged that the recovery credential followed the pin" \
    || { bad "no log line explaining the coupled drift"; log "wrapper lines on $member about the credential:"; docker logs "$member" 2>&1 | grep -iE "recovery|root password|pin|drift" | tail -12; }
  # Probe the member's local gr_recovery the way a peer does — over TCP from
  # another member, encrypted as the group channel is — and keep the client's
  # own words when it refuses, so a failure names its reason.
  local peer_probe
  peer_probe="$(docker exec "$other" mysql -h "$member" --ssl-mode=REQUIRED --connect-timeout=5 -ugr_recovery -p"$real_root" --batch --skip-column-names -e "SELECT 1" 2>&1 | tail -1)"
  [ "$peer_probe" = "1" ] \
    && ok "edited member's gr_recovery still authenticates the password the group enforces" \
    || { bad "edited member's gr_recovery does not take the password the group enforces: ${peer_probe}"; sql "$member" "SELECT User, Host, plugin, account_locked, password_expired FROM mysql.user WHERE User='gr_recovery'" 2>&1 | head -5; }
  peer_probe="$(docker exec "$other" mysql -h "$member" --ssl-mode=REQUIRED --connect-timeout=5 -ugr_recovery -p"rotated-by-variable-edit" --batch --skip-column-names -e "SELECT 1" 2>&1 | tail -1)"
  if [ "$peer_probe" = "1" ]; then
    bad "the edited (never-live) password authenticates gr_recovery on the rejoined member"
  else
    ok "the edited value never became a credential (${peer_probe})"
  fi

  sql "$primary" "INSERT INTO t.kv VALUES (21,'after-edit') ON DUPLICATE KEY UPDATE v='after-edit';"
  wait_until 60 "write replicated to the rejoined member" \
    bash -c '[ "$(docker exec '"$member"' mysql -uroot -p'"$real_root"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=21" 2>/dev/null)" = "after-edit" ]' \
    && ok "rejoined member replicates writes" \
    || bad "rejoined member is not receiving writes"
  [ "$(sql "$other" "SELECT COUNT(*) FROM mysql.user WHERE User='gr_recovery' AND Host='%'")" = "1" ] \
    && ok "untouched members are exactly as they were" \
    || bad "an untouched member's recovery account changed"
  REPL_PW="$real_repl"
}

# ----- a member that was away while the group rotated its password ----------
#
# The control plane rotates credentials on the members that are running:
# `POST /credentials/rotate` on each, in order (preflight and prepare on every
# member, the account change and later the finalize on the primary, the member
# step and the verification on every member). A member whose container was not
# running takes part in no step. Its datadir and pin still carry the previous
# password, and it comes back with MYSQL_ROOT_PASSWORD (and the coupled
# GR_REPLICATION_PASSWORD) already on the new one. It has to rejoin the group
# on its own, without anyone redeploying it again or reverting the variable.

# rotate_call <container> <operation> <new> <current> <request password>
# One rotation step on one member; echoes the HTTP status.
rotate_call() {
  docker exec "$1" wget -q -S -O /dev/null -T 60 \
    --header "Authorization: Basic $(printf 'railway:%s' "$5" | base64 | tr -d '\n')" \
    --header 'Content-Type: application/json' \
    --post-data "{\"operation\":\"$2\",\"newPassword\":\"$3\",\"currentPassword\":\"$4\"}" \
    http://127.0.0.1:8080/credentials/rotate 2>&1 | awk '/^  HTTP\//{code=$2} END{print code+0}'
}

# rotate_step <operation> <new> <current> <member>... — one step on every
# listed member, presenting the previous password and then the new one (a
# member's pin moves at its own `member` step). Each member is asked for two
# minutes: a member answers 503 while the group still lists the one that left.
rotate_step() {
  local op="$1" new="$2" current="$3"; shift 3
  local m code auth deadline
  for m in "$@"; do
    deadline=$(($(date +%s) + 120)); code=""
    while [ "$(date +%s)" -lt "$deadline" ]; do
      for auth in "$current" "$new"; do
        code="$(rotate_call "$m" "$op" "$new" "$current" "$auth")"
        [ "$code" = "200" ] && break 2
      done
      sleep 3
    done
    [ "$code" = "200" ] || { echo "$op on $m answered $code"; return 1; }
  done
}

# rotate_group_password <primary> <current> <new> <member>... — the control
# plane's order on the members it can reach.
rotate_group_password() {
  local primary="$1" current="$2" new="$3"; shift 3
  rotate_step preflight "$current" "$current" "$@" || return 1
  rotate_step prepare "$new" "$current" "$@" || return 1
  rotate_step database "$new" "$current" "$primary" || return 1
  rotate_step member "$new" "$current" "$@" || return 1
  rotate_step finalize "$new" "$current" "$primary" || return 1
  rotate_step verify "$new" "$current" "$@" || return 1
}

# root_login <probe> <target> <password> — a password-authenticated root
# login to <target>'s mysqld over TCP, from another member.
root_login() {
  [ "$(docker exec "$1" mysql -h "$2" --connect-timeout=5 -uroot -p"$3" --batch --skip-column-names -e "SELECT 1" 2>/dev/null)" = "1" ]
}

# run_returning_member_case <secondary|primary> — the member away during the
# rotation is a secondary, or the primary itself (it comes back to a group
# that elected another primary while it was gone).
run_returning_member_case() {
  local which="$1"
  teardown_trio
  local real_root="$ROOT_PW" real_repl="$REPL_PW" old="$ROOT_PW" new="rotated-while-away"
  REPL_PW="$ROOT_PW"
  start_trio
  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 \
    || { REPL_PW="$real_repl"; bad "group never formed"; return; }
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (30,'before') ON DUPLICATE KEY UPDATE v='before';"

  local primary away stay node
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { REPL_PW="$real_repl"; bad "no primary"; return; }
  if [ "$which" = "primary" ]; then
    away="$primary"
  else
    for away in mysql-1 mysql-2 mysql-3; do [ "$away" != "$primary" ] && break; done
  fi
  local reachable=()
  for node in mysql-1 mysql-2 mysql-3; do [ "$node" != "$away" ] && reachable+=("$node"); done
  stay="${reachable[0]}"

  log "removing $away's container (its volume stays); rotating on ${reachable[*]}"
  docker rm -f "$away" >/dev/null 2>&1
  wait_until 120 "the group runs on the two members left" has_n_online "$stay" 2 \
    || { REPL_PW="$real_repl"; bad "the group did not settle on two members"; return; }
  if [ "$which" = "primary" ]; then
    wait_until 60 "a new primary" exactly_one_primary "$stay" "${reachable[@]}" \
      || { REPL_PW="$real_repl"; bad "no new primary after $away left"; return; }
  fi
  primary="$(current_primary "$stay" "${reachable[@]}")" || { REPL_PW="$real_repl"; bad "no primary among ${reachable[*]}"; return; }

  local refusal
  if ! refusal="$(rotate_group_password "$primary" "$old" "$new" "${reachable[@]}")"; then
    REPL_PW="$real_repl"; bad "the rotation on the running members did not complete: $refusal"; return
  fi
  if root_login "$stay" "$primary" "$old" || ! root_login "$stay" "$primary" "$new"; then
    REPL_PW="$real_repl"; bad "after the rotation $primary does not accept exactly the new password"; return
  fi
  ok "rotated on ${reachable[*]} while $away was away"
  docker exec "$primary" mysql -uroot -p"$new" --batch -e "INSERT INTO t.kv VALUES (31,'while-away') ON DUPLICATE KEY UPDATE v='while-away';" 2>/dev/null

  log "starting $away with the new password variable"
  # From here on the harness's own logins (`sql`) use the password the group
  # runs with.
  ROOT_PW="$new"; REPL_PW="$new"
  start_node "${away#mysql-}"

  if ! wait_until 300 "$away rejoins (3 ONLINE)" group_is_fully_online "$stay"; then
    bad "$away never rejoined the group after missing the rotation"
    docker logs "$away" 2>&1 | grep -iE "join|recovery|password|denied|pin" | tail -20
    ROOT_PW="$real_root"; REPL_PW="$real_repl"
    return
  fi
  ok "$away rejoined ONLINE without a second redeploy"
  [ "$(docker inspect -f '{{.RestartCount}}' "$away")" = "0" ] \
    && ok "$away did not need a restart" \
    || bad "$away restarted $(docker inspect -f '{{.RestartCount}}' "$away") time(s) to rejoin"
  wait_until 60 "the write made while it was away reached $away" \
    bash -c '[ "$(docker exec '"$away"' mysql -uroot -p'"$new"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=31" 2>/dev/null)" = "while-away" ]' \
    && ok "the write made while $away was away arrived" \
    || bad "the write made while $away was away never arrived"
  wait_until 90 "$away's pin follows the new password" \
    bash -c '[ "$(docker exec '"$away"' cat /var/lib/mysql/.railway_active_root_password 2>/dev/null)" = "'"$new"'" ]' \
    && ok "$away pins the new password" \
    || bad "$away's pin is not the new password"
  if root_login "$stay" "$away" "$new" && ! root_login "$stay" "$away" "$old"; then
    ok "$away accepts exactly the new password"
  else
    bad "$away does not accept exactly the new password"
  fi
  local peer_probe
  peer_probe="$(docker exec "$stay" mysql -h "$away" --ssl-mode=REQUIRED --connect-timeout=5 -ugr_recovery -p"$new" --batch --skip-column-names -e "SELECT 1" 2>&1 | tail -1)"
  [ "$peer_probe" = "1" ] \
    && ok "$away's gr_recovery takes the password the group enforces" \
    || bad "$away's gr_recovery refuses the group's password: ${peer_probe}"
  [ "$(rotate_call "$away" preflight "$new" "$new" "$new")" = "200" ] \
    && ok "$away answers a later rotation's preflight" \
    || bad "$away refuses a later rotation's preflight"
  ROOT_PW="$real_root"; REPL_PW="$real_repl"
}

t_returning_secondary_adopts_rotated_password() {
  log "t_returning_secondary_adopts_rotated_password"
  run_returning_member_case secondary
}

t_returning_primary_adopts_rotated_password() {
  log "t_returning_primary_adopts_rotated_password"
  run_returning_member_case primary
}

t_sigterm_primary_demotes_before_exit() {
  log "t_sigterm_primary_demotes_before_exit (planned shutdown = switchover, not timeout failover)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local old_primary
  old_primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" \
    || { bad "no primary to stop"; return; }
  sql "$old_primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (30,'before-demote') ON DUPLICATE KEY UPDATE v='before-demote';"

  # Planned shutdown: SIGTERM with a stop budget above the demote deadline
  # (20s) plus mysqld's own exit (docker's default 10s would SIGKILL through
  # the handoff).
  docker stop -t 60 "$old_primary" >/dev/null

  docker logs "$old_primary" 2>&1 | grep -q "demoted before shutdown: primary handed off" \
    && ok "outgoing primary handed the role off before exiting" \
    || bad "no demote-on-shutdown log line — shutdown paid a timeout failover"

  # The handoff is synchronous inside the stop: a survivor must already be
  # (or within seconds become) the writable primary.
  local survivors=()
  local n
  for n in mysql-1 mysql-2 mysql-3; do
    [ "$n" != "$old_primary" ] && survivors+=("$n")
  done
  new_primary_is_serving() { current_primary "${survivors[0]}" "${survivors[@]}" >/dev/null; }
  wait_until 60 "a survivor serves as primary" new_primary_is_serving \
    || { bad "no survivor became primary after the planned shutdown"; return; }
  local new_primary
  new_primary="$(current_primary "${survivors[0]}" "${survivors[@]}")"
  ok "survivor $new_primary is the writable primary"

  sql "$new_primary" "INSERT INTO t.kv VALUES (31,'after-demote') ON DUPLICATE KEY UPDATE v='after-demote';"

  # The old primary rejoins as a SECONDARY — no failback, and the data
  # written while it was away reaches it.
  docker start "$old_primary" >/dev/null
  wait_until 300 "full group re-forms" group_is_fully_online "$new_primary" \
    || { bad "old primary never rejoined"; return; }
  [ "$(role_code "$new_primary" "$old_primary")" = "503" ] \
    && ok "old primary rejoined as a secondary (no failback)" \
    || bad "old primary reclaimed the primary role on rejoin"
  wait_until 60 "away-write replicated to the rejoined node" \
    bash -c '[ "$(docker exec '"$old_primary"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=31" 2>/dev/null)" = "after-demote" ]' \
    || { bad "write from the away window never reached the rejoined node"; return; }
  ok "rejoined node caught up with the away-window write"
}

# The platform's graceful double failure (issue #31): a secondary and then
# the primary stop the way removeDeployment stops them (SIGTERM). The
# survivor must fence every write while it stands alone — and once both
# members RETURN, the wrapper's majority-loss recovery must force the
# blocked view down and let them rejoin with no human step. Born RED on the
# pre-fix wrapper: the survivor waits forever for a majority that can never
# form, the joiners loop on failed joins, and only a manual
# group_replication_force_members unwedges it.
t_graceful_double_stop_reforms() {
  log "t_graceful_double_stop_reforms (survivor fences alone, group self-reforms on return)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" \
    || { bad "no primary to stop"; return; }
  local victim survivor
  case "$primary" in
    mysql-1) victim=mysql-2; survivor=mysql-3 ;;
    mysql-2) victim=mysql-1; survivor=mysql-3 ;;
    *)       victim=mysql-1; survivor=mysql-2 ;;
  esac
  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (40,'pre-double-stop') ON DUPLICATE KEY UPDATE v='pre-double-stop';"
  log "primary=$primary victim=$victim survivor=$survivor — stopping the victim, then the primary"

  # Stagger like the production flow: the secondary first (the live majority
  # expels it cleanly), the primary second. The primary goes down HARD
  # (SIGKILL): the platform's stop grace is short enough that the GR leave
  # handshake doesn't complete, so the survivor keeps the dead primary in
  # its view as UNREACHABLE and loses majority — the exact live-probed shape
  # of issue #31. (A stop with generous grace instead completes a clean
  # leave, the view shrinks to one, and the survivor becomes a legitimately
  # writable single-member group — a DIFFERENT contract gap, tracked
  # separately: the platform fence must hold there too.)
  docker stop -t 60 "$victim" >/dev/null
  wait_until 120 "victim's departure settles to a 2-member view" \
    bash -c '[ "$(docker exec '"$survivor"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT COUNT(*) FROM performance_schema.replication_group_members" 2>/dev/null | tr -d "[:space:]")" = "2" ]' \
    || { bad "double-stop: victim was never expelled from the view"; return; }
  docker kill "$primary" >/dev/null

  # Alone, the survivor must refuse primacy and writes for as long as the
  # peers stay gone (this is t_paused_peer_keeps_the_fence's property, held
  # here through a DEPARTURE instead of a pause).
  sleep 10
  local i
  for i in 1 2 3; do
    if [ "$(role_code "$survivor" "$survivor")" = "200" ]; then
      bad "double-stop: survivor answered /role 200 while standing alone"
      return
    fi
    sleep 5
  done
  if timeout 15 docker exec "$survivor" mysql -uroot -p"$ROOT_PW" \
      -e "INSERT INTO t.kv VALUES (41,'must-not-land')" >/dev/null 2>&1; then
    bad "double-stop: survivor ACCEPTED a write while standing alone"
    return
  fi
  ok "survivor stayed fenced while both peers were gone"

  # Both return. The survivor's majority_watch needs each returning wrapper
  # to answer /gr/state under this group's identity, dwells on the proof,
  # forces the view down, and the joiners then rejoin normally. Budget:
  # wrapper boot + proof dwell (30s) + join/recovery.
  docker start "$victim" "$primary" >/dev/null
  wait_until 420 "group self-reforms to 3 ONLINE with no manual step" group_is_fully_online "$survivor" \
    || { bad "double-stop: group never reformed after both members returned (issue #31 wedge)"; return; }
  docker logs "$survivor" 2>&1 | grep -q "re-forming the group from this lone survivor" \
    && ok "survivor's majority-loss recovery forced the blocked view down" \
    || bad "group reformed but not through majority_watch (no force log line) — the wedge fix was not what resolved it"

  # Data written before the double stop survives, and writes flow again.
  writable_primary_appears() { current_primary "$survivor" mysql-1 mysql-2 mysql-3 >/dev/null; }
  wait_until 90 "a writable primary after the fence lifts" writable_primary_appears \
    || { bad "double-stop: no writable primary after reform"; return; }
  local new_primary
  new_primary="$(current_primary "$survivor" mysql-1 mysql-2 mysql-3)"
  [ "$(sql "$new_primary" "SELECT v FROM t.kv WHERE k=40")" = "pre-double-stop" ] \
    || { bad "double-stop: pre-failure row lost across the reform"; return; }
  sql "$new_primary" "INSERT INTO t.kv VALUES (42,'post-reform') ON DUPLICATE KEY UPDATE v='post-reform';" \
    || { bad "double-stop: post-reform write failed on $new_primary"; return; }
  ok "graceful double stop: fence held alone, group self-reformed, data intact"
}

# The live shape of 2026-11-11 (e2e project, mysql-ha lane): the survivor
# is the PRIMARY when the majority falls (a redeploy's demote-on-shutdown
# handed primacy over, then the old primary went down hard), so its
# super_read_only is OFF and a client write does not get refused — it hangs
# in certification, quorum-blocked. The membership fence's SET
# super_read_only then blocks behind that transaction (90s, every round),
# and a dwell counted in rounds stretched from 30s to over twenty minutes
# while both peers returned and hammered a view nobody could join. The
# dwell is wall-clock now; the group must re-form within the same budget
# as the scenario above, hung writer or not.
t_double_stop_reforms_under_quorum_blocked_writes() {
  log "t_double_stop_reforms_under_quorum_blocked_writes (survivor is primary, a client write hangs, group still self-reforms)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" \
    || { bad "no primary to start from"; return; }
  local victim survivor
  case "$primary" in
    mysql-1) victim=mysql-2; survivor=mysql-3 ;;
    mysql-2) victim=mysql-1; survivor=mysql-3 ;;
    *)       victim=mysql-1; survivor=mysql-2 ;;
  esac
  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (50,'pre-double-stop') ON DUPLICATE KEY UPDATE v='pre-double-stop';" \
    || { bad "pre-double-stop write failed on $primary"; return; }

  # The secondary leaves cleanly first (2-member view), then primacy is handed
  # to the survivor the way a redeploy's demote-on-shutdown does, and the old
  # primary goes down hard: the survivor is a writable primary in a view
  # whose other member is UNREACHABLE.
  docker stop -t 60 "$victim" >/dev/null
  wait_until 120 "victim's departure settles to a 2-member view" \
    bash -c '[ "$(docker exec '"$survivor"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT COUNT(*) FROM performance_schema.replication_group_members" 2>/dev/null)" = 2 ]' \
    || { bad "quorum-blocked: victim was never expelled from the view"; return; }
  local survivor_uuid
  survivor_uuid="$(sql "$survivor" "SELECT @@server_uuid")"
  sql "$primary" "SELECT group_replication_set_as_primary('$survivor_uuid')" >/dev/null \
    || { bad "quorum-blocked: could not hand primacy to $survivor"; return; }
  wait_until 60 "$survivor is the primary" \
    bash -c 'docker exec '"$survivor"' wget -q -O /dev/null http://localhost:8080/role 2>/dev/null' \
    || { bad "quorum-blocked: $survivor never became primary after the handoff"; return; }
  docker kill "$primary" >/dev/null
  log "primary handed to $survivor, then $primary killed hard — a client write now hangs quorum-blocked"

  # The write that the live run's probes made: it must not land, and it must
  # not keep the fence from engaging or the group from re-forming.
  docker exec -d "$survivor" mysql -uroot -p"$ROOT_PW" -e "INSERT INTO t.kv VALUES (51,'must-not-land')"
  wait_until 120 "survivor fences itself (/role 503) with a quorum-blocked write in flight" \
    bash -c '! docker exec '"$survivor"' wget -q -O /dev/null http://localhost:8080/role 2>/dev/null' \
    || { bad "quorum-blocked: survivor kept answering /role 200 alone"; return; }
  ok "survivor fenced with a quorum-blocked write in flight"

  docker start "$victim" "$primary" >/dev/null
  wait_until 420 "group self-reforms to 3 ONLINE with a quorum-blocked write in flight" group_is_fully_online "$survivor" \
    || { bad "quorum-blocked: group never reformed after both members returned (the dwell stretched by the blocked fence SET)"; return; }
  docker logs "$survivor" 2>&1 | grep -q "re-forming the group from this lone survivor" \
    && ok "survivor's majority-loss recovery forced the blocked view down within budget" \
    || bad "group reformed but not through majority_watch (no force log line)"

  writable_primary_appears() { current_primary "$survivor" mysql-1 mysql-2 mysql-3 >/dev/null; }
  wait_until 90 "a writable primary after the fence lifts" writable_primary_appears \
    || { bad "quorum-blocked: no writable primary after reform"; return; }
  local new_primary
  new_primary="$(current_primary "$survivor" mysql-1 mysql-2 mysql-3)"
  [ "$(sql "$new_primary" "SELECT v FROM t.kv WHERE k=50")" = "pre-double-stop" ] \
    || { bad "quorum-blocked: pre-failure row lost across the reform"; return; }
  [ -z "$(sql "$new_primary" "SELECT v FROM t.kv WHERE k=51")" ] \
    && ok "the quorum-blocked write never landed" \
    || bad "quorum-blocked: the write that hung without a majority landed after the reform"
  sql "$new_primary" "INSERT INTO t.kv VALUES (52,'post-reform') ON DUPLICATE KEY UPDATE v='post-reform';" \
    || { bad "quorum-blocked: post-reform write failed on $new_primary"; return; }
  ok "double stop under a quorum-blocked write: fence held, group self-reformed, data intact"
}

# The clean-leave sibling of the scenario above (issue #33): both departures
# get a FULL stop grace, so mysqld completes each Group Replication leave
# handshake and the view legitimately shrinks 3 -> 2 -> 1. Without the
# membership fence the lone survivor is then a writable single-member group
# at 1 of 3 declared members — /role 200 and direct writes landing. The
# fence must hold writes however the peers left, and lift on its own once
# the group is back above a declared majority.
t_clean_double_stop_keeps_fence() {
  log "t_clean_double_stop_keeps_fence (clean leaves shrink the view; the membership fence must still hold)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" \
    || { bad "no primary to stop"; return; }
  local victim survivor
  case "$primary" in
    mysql-1) victim=mysql-2; survivor=mysql-3 ;;
    mysql-2) victim=mysql-1; survivor=mysql-3 ;;
    *)       victim=mysql-1; survivor=mysql-2 ;;
  esac
  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (50,'pre-clean-stop') ON DUPLICATE KEY UPDATE v='pre-clean-stop';"
  log "primary=$primary victim=$victim survivor=$survivor — stopping both with full grace"

  # Full grace on BOTH: each departure is a completed clean leave, the shape
  # that shrinks the survivor's view instead of blocking it.
  docker stop -t 60 "$victim" >/dev/null
  docker stop -t 60 "$primary" >/dev/null

  # The fence engages on the watch round after the survivor's election —
  # wait for it (the contract is engage-promptly-then-HOLD, same as the
  # production battery's fence poll), then require it to hold every sample.
  fence_engaged() { [ "$(role_code "$survivor" "$survivor")" != "200" ]; }
  wait_until 60 "membership fence engages on the lone survivor" fence_engaged \
    || { bad "clean-stop: survivor kept answering /role 200 alone (issue #33 gap)"; return; }
  local i
  for i in 1 2 3 4; do
    sleep 5
    if [ "$(role_code "$survivor" "$survivor")" = "200" ]; then
      bad "clean-stop: fence did not HOLD — /role went back to 200 while alone"
      return
    fi
  done
  if timeout 15 docker exec "$survivor" mysql -uroot -p"$ROOT_PW" \
      -e "INSERT INTO t.kv VALUES (51,'must-not-land')" >/dev/null 2>&1; then
    bad "clean-stop: survivor ACCEPTED a direct write while standing alone (issue #33 gap)"
    return
  fi
  docker logs "$survivor" 2>&1 | grep -q "engaging the membership write fence" \
    || { bad "clean-stop: fence held but not through the membership fence (no engage log line)"; return; }
  ok "membership fence held the lone survivor after clean leaves"

  # Both return and simply REJOIN the live (fenced) group — no recovery
  # needed here; the fence must lift on its own at declared majority.
  docker start "$victim" "$primary" >/dev/null
  wait_until 420 "group back to 3 ONLINE" group_is_fully_online "$survivor" \
    || { bad "clean-stop: group did not reform after both members returned"; return; }
  fence_lift_logged() { docker logs "$survivor" 2>&1 | grep -q "membership majority restored"; }
  wait_until 60 "the membership fence reports lifting" fence_lift_logged \
    || { bad "clean-stop: group reformed but the fence never lifted"; return; }

  clean_writable_primary() { current_primary "$survivor" mysql-1 mysql-2 mysql-3 >/dev/null; }
  wait_until 90 "a writable primary after the fence lifts" clean_writable_primary \
    || { bad "clean-stop: no writable primary after the fence lifted"; return; }
  local newp
  newp="$(current_primary "$survivor" mysql-1 mysql-2 mysql-3)"
  [ "$(sql "$newp" "SELECT v FROM t.kv WHERE k=50")" = "pre-clean-stop" ] \
    || { bad "clean-stop: pre-stop row lost"; return; }
  sql "$newp" "INSERT INTO t.kv VALUES (52,'post-lift') ON DUPLICATE KEY UPDATE v='post-lift';" \
    || { bad "clean-stop: write failed after the fence lifted"; return; }
  ok "clean double stop: fence held alone, lifted at majority, data intact"
}

# Both waiver scenarios run their trios under the reserved `.invalid` TLD
# (see start_node's NODE_SUFFIX comment) with a short PEER_GONE_DWELL so the
# dwell fits a test run. They restore the globals and tear down their
# suffixed containers on exit.

t_deleted_peer_unfences_bootstrap() {
  log "t_deleted_peer_unfences_bootstrap (scale-down must not wedge total-outage recovery)"
  # The previous scenario in the chain leaves its unsuffixed trio running
  # (several scenarios end without a teardown, by design, so the next one
  # can reuse a live group). Switching NODE_SUFFIX below would make
  # teardown_trio target the WRONG names and leave that trio running
  # alongside this one — six live mysqld processes fighting over CPU/RAM
  # instead of three, which is exactly what timed the group formation out
  # in CI. Tear it down under its real identity first.
  teardown_trio
  local old_suffix="${NODE_SUFFIX:-}" old_seeds="$SEEDS"
  NODE_SUFFIX=".wv.e2e.invalid"
  SEEDS="mysql-1$NODE_SUFFIX:3306,mysql-2$NODE_SUFFIX:3306,mysql-3$NODE_SUFFIX:3306"
  local n1="mysql-1$NODE_SUFFIX" n2="mysql-2$NODE_SUFFIX" n3="mysql-3$NODE_SUFFIX"

  teardown_trio
  start_node 1 -e PEER_GONE_DWELL_SECONDS=30
  start_node 2 -e PEER_GONE_DWELL_SECONDS=30
  start_node 3 -e PEER_GONE_DWELL_SECONDS=30

  if ! wait_until 300 "3 ONLINE members" group_is_fully_online "$n1"; then
    bad "group never formed"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return
  fi
  sql "$n1" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (20,'survives-scale-down') ON DUPLICATE KEY UPDATE v='survives-scale-down';"

  # Scale-down by deletion: the platform removes the service AND its volume;
  # GR_SEEDS on the survivors is never restamped.
  docker rm -f "$n3" >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-3 >/dev/null 2>&1
  wait_until 120 "group settles at 2 members" has_n_online "$n1" 2 \
    || { bad "group never expelled the deleted member"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return; }

  # Total outage of the survivors. On restart their bootstrap guard queries
  # the deleted peer forever — pre-waiver this deadlocked here for good.
  docker stop "$n1" "$n2" >/dev/null
  docker start "$n1" "$n2" >/dev/null

  # Fail-closed while the deletion proof accumulates (dwell 30s).
  sleep 15
  local codes
  codes="$(role_code "$n1" "$n1")/$(role_code "$n1" "$n2")"
  [ "$codes" = "503/503" ] \
    && ok "survivors hold fail-closed inside the deletion dwell ($codes)" \
    || bad "a survivor bootstrapped before the deletion was proven ($codes)"

  # Past the dwell the waiver drops the deleted peer from the round and the
  # data-holding survivor bootstraps.
  wait_until 240 "survivors re-form past the deleted peer" has_n_online "$n1" 2 \
    || { bad "survivors never re-formed (deleted-peer wedge)"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return; }
  ok "survivors re-formed the group without the deleted peer"

  wait_until 60 "exactly one primary answers /role 200" exactly_one_primary "$n1" "$n1" "$n2" \
    && ok "exactly one primary after the waiver recovery ($(role_codes "$n1" "$n1" "$n2"))" \
    || bad "expected exactly one primary, got $(role_codes "$n1" "$n1" "$n2")"

  [ "$(sql "$n1" "SELECT v FROM t.kv WHERE k=20")" = "survives-scale-down" ] \
    && ok "dataset survived the scale-down outage recovery" \
    || bad "dataset missing after the waiver recovery"

  docker logs "$n1" 2>&1 | grep -q "No longer waiting for them" \
    || docker logs "$n2" 2>&1 | grep -q "No longer waiting for them" \
    && ok "a survivor logged the deletion waiver" \
    || bad "no waiver log line on either survivor"

  teardown_trio
  NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"
}

t_paused_peer_keeps_the_fence() {
  log "t_paused_peer_keeps_the_fence (a partitioned peer must never read as deleted)"
  # Defensive, same reasoning as t_deleted_peer_unfences_bootstrap: never
  # switch NODE_SUFFIX before clearing out whatever identity is currently
  # live, or teardown_trio below targets the wrong names.
  teardown_trio
  local old_suffix="${NODE_SUFFIX:-}" old_seeds="$SEEDS"
  NODE_SUFFIX=".pf.e2e.invalid"
  SEEDS="mysql-1$NODE_SUFFIX:3306,mysql-2$NODE_SUFFIX:3306,mysql-3$NODE_SUFFIX:3306"
  local n1="mysql-1$NODE_SUFFIX" n2="mysql-2$NODE_SUFFIX" n3="mysql-3$NODE_SUFFIX"

  teardown_trio
  start_node 1 -e PEER_GONE_DWELL_SECONDS=30
  start_node 2 -e PEER_GONE_DWELL_SECONDS=30
  start_node 3 -e PEER_GONE_DWELL_SECONDS=30

  if ! wait_until 300 "3 ONLINE members" group_is_fully_online "$n1"; then
    bad "group never formed"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return
  fi
  sql "$n1" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (21,'survives-pause') ON DUPLICATE KEY UPDATE v='survives-pause';"

  # Pause = partition with the name still registered: the container stays on
  # the network, so its name resolves (ExistsOrUnknown) while every probe to
  # it times out. The waiver must never arm on this.
  docker pause "$n3" >/dev/null
  docker stop "$n1" "$n2" >/dev/null
  docker start "$n1" "$n2" >/dev/null

  # Well past the 30s dwell: the fence must still hold — the paused peer's
  # dataset can't be compared and its name never proves deletion.
  sleep 75
  local codes
  codes="$(role_code "$n1" "$n1")/$(role_code "$n1" "$n2")"
  [ "$codes" = "503/503" ] \
    && ok "fence held past the dwell for a paused (partitioned) peer ($codes)" \
    || bad "a survivor bootstrapped past a merely-partitioned peer ($codes)"

  # Unpausing alone does not heal this: node3's in-memory view is frozen at
  # "2 peers UNREACHABLE", and expelling them is itself a membership change
  # that requires a majority to commit — which a lone member can never
  # reach on its own. This is Group Replication's real, documented safety
  # property (losing majority needs explicit reconfiguration), not a bug in
  # the waiver this scenario exists to test. A restart is what actually
  # recovers it: node3 drops its stale view and goes through the same
  # dynamic-candidacy bootstrap guard as node1/node2 already did, discovers
  # no live group anywhere, and the group re-forms via the tie-break
  # already proven by t_group_forms_and_replicates.
  docker unpause "$n3" >/dev/null
  docker restart "$n3" >/dev/null
  wait_until 300 "full group re-forms after the partition heals" group_is_fully_online "$n1" \
    || { bad "group never re-formed after unpause"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return; }
  ok "full group re-formed once the partition healed"

  [ "$(sql "$n1" "SELECT v FROM t.kv WHERE k=21")" = "survives-pause" ] \
    && ok "dataset survived the partition round-trip" \
    || bad "dataset missing after the partition healed"

  teardown_trio
  NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"
}

# switchover_code <from-node> <target-node> — HTTP status class of POST
# /switchover (200|503). wget's --post-data with an empty body issues the
# POST the endpoint expects.
switchover_code() {
  if docker exec "$1" wget -q -O /dev/null --post-data="" "http://$2:8080/switchover" 2>/dev/null; then
    echo 200
  else
    echo 503
  fi
}

t_switchover_promotes_requested_node() {
  log "t_switchover_promotes_requested_node (the marquee button must move the primary where asked)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (40,'pre-switchover') ON DUPLICATE KEY UPDATE v='pre-switchover';"

  local old_primary
  old_primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  local target
  for target in mysql-1 mysql-2 mysql-3; do
    [ "$target" != "$old_primary" ] && break
  done

  # The REQUESTED node — not merely some node — must win.
  [ "$(switchover_code mysql-2 "$target")" = "200" ] \
    && ok "switchover to $target answered 200" \
    || { bad "switchover to $target refused"; return; }
  [ "$(role_code mysql-2 "$target")" = "200" ] \
    && ok "requested node $target is the writable primary" \
    || bad "requested node $target did not become primary"
  [ "$(role_code mysql-2 "$old_primary")" = "503" ] \
    && ok "outgoing primary $old_primary demoted" \
    || bad "outgoing primary $old_primary still answers as primary (split view)"

  # Idempotence: asking the current primary again is a 200 no-op.
  [ "$(switchover_code mysql-2 "$target")" = "200" ] \
    && ok "switchover to the current primary is a 200 no-op" \
    || bad "switchover to the current primary errored"

  # Writes land on the new primary and replicate; then a switchover back
  # proves no state leaked from the first one.
  sql "$target" "INSERT INTO t.kv VALUES (41,'post-switchover') ON DUPLICATE KEY UPDATE v='post-switchover';"
  wait_until 60 "post-switchover write replicated" \
    bash -c '[ "$(docker exec '"$old_primary"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=41" 2>/dev/null)" = "post-switchover" ]' \
    || { bad "post-switchover write never replicated"; return; }
  ok "writes flow on the promoted node"

  [ "$(switchover_code mysql-2 "$old_primary")" = "200" ] && [ "$(role_code mysql-2 "$old_primary")" = "200" ] \
    && ok "switchover back to $old_primary works (no leaked state)" \
    || bad "second switchover back to $old_primary failed"
}

# Password the health-API auth scenario stamps on every data node.
API_PW="e2e-health-api-pw"

# http_code <from-node> <url> [wget args...] — the exact HTTP status the
# server answered. wget -S prints the response headers, which is the only
# place the status is visible: the exit code folds every 4xx/5xx together.
http_code() {
  local from="$1" url="$2"; shift 2
  docker exec "$from" wget -S -O /dev/null --tries=1 -T 60 "$@" "$url" 2>&1 \
    | sed -n 's/^ *HTTP\/[0-9.]* \([0-9][0-9][0-9]\).*/\1/p' | tail -1
}

# basic_auth_header <user> <password> — the header value wget --header takes.
basic_auth_header() {
  printf 'Authorization: Basic %s' "$(printf '%s:%s' "$1" "$2" | base64 | tr -d '\n')"
}

t_health_api_auth_gates_switchover() {
  log "t_health_api_auth_gates_switchover (HEALTH_API_PASSWORD must gate the one route that can move the primary, and nothing else)"
  teardown_trio
  start_node 1 -e HEALTH_API_PASSWORD="$API_PW"
  start_node 2 -e HEALTH_API_PASSWORD="$API_PW"
  start_node 3 -e HEALTH_API_PASSWORD="$API_PW"

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local old_primary
  old_primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  local target
  for target in mysql-1 mysql-2 mysql-3; do
    [ "$target" != "$old_primary" ] && break
  done
  local url="http://$target:8080/switchover"

  # Reads stay open: HAProxy routes writes on /role and peers' bootstrap
  # guards read /gr/state, neither carrying a credential.
  local codes
  codes="$(http_code mysql-2 "http://$target:8080/health")/$(http_code mysql-2 "http://$target:8080/role")/$(http_code mysql-2 "http://$target:8080/gr/state")/$(http_code mysql-2 "http://$target:8080/pitr")"
  [ "$codes" = "200/503/200/200" ] \
    && ok "reads answer without a credential (health/role/gr-state/pitr = $codes)" \
    || bad "reads changed under HEALTH_API_PASSWORD (health/role/gr-state/pitr = $codes, expected 200/503/200/200)"

  [ "$(http_code mysql-2 "$url" --post-data="")" = "401" ] \
    && ok "POST /switchover without a credential answers 401" \
    || bad "POST /switchover without a credential was not refused with 401"
  [ "$(http_code mysql-2 "$url" --post-data="" --header="$(basic_auth_header railway wrong-password)")" = "401" ] \
    && ok "POST /switchover with the wrong password answers 401" \
    || bad "POST /switchover with the wrong password was not refused with 401"
  [ "$(http_code mysql-2 "$url" --post-data="" --header="$(basic_auth_header root "$API_PW")")" = "401" ] \
    && ok "POST /switchover with the wrong username answers 401" \
    || bad "POST /switchover with the wrong username was not refused with 401"
  [ "$(role_code mysql-2 "$target")" = "503" ] \
    && ok "the refused requests moved nothing ($target still a secondary)" \
    || bad "$target became primary after refused switchover requests"

  # The credential reaches the real handler, whose verdict is the group's:
  # the requested node becomes the primary.
  [ "$(http_code mysql-2 "$url" --post-data="" --header="$(basic_auth_header railway "$API_PW")")" = "200" ] \
    && ok "POST /switchover with the credential answers 200" \
    || { bad "POST /switchover with the credential was not accepted"; return; }
  [ "$(role_code mysql-2 "$target")" = "200" ] \
    && ok "requested node $target is the writable primary" \
    || bad "requested node $target did not become primary"
  [ "$(role_code mysql-2 "$old_primary")" = "503" ] \
    && ok "outgoing primary $old_primary demoted" \
    || bad "outgoing primary $old_primary still answers as primary"

  # Compat: a node booted WITHOUT the variable keeps the route open, exactly
  # as before — a standalone node is enough to prove the gate is absent.
  teardown_trio
  start_standalone mysql-open
  wait_until 180 "open standalone node answers /health" \
    docker exec mysql-open wget -q -O /dev/null http://127.0.0.1:8080/health \
    || { bad "standalone node never came up"; docker rm -f mysql-open >/dev/null 2>&1; return; }
  [ "$(http_code mysql-open http://127.0.0.1:8080/switchover --post-data="")" = "200" ] \
    && ok "without HEALTH_API_PASSWORD, POST /switchover stays open (200, standalone no-op)" \
    || bad "without HEALTH_API_PASSWORD, POST /switchover was not open"
  docker rm -f mysql-open >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-open >/dev/null 2>&1
}

t_wiped_primary_volume_rejoins_fresh() {
  log "t_wiped_primary_volume_rejoins_fresh (losing the primary's volume must not lose the cluster)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (50,'survives-wipe') ON DUPLICATE KEY UPDATE v='survives-wipe';"
  wait_until 60 "seed write replicated" \
    bash -c '[ "$(docker exec mysql-2 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=50" 2>/dev/null)" = "survives-wipe" ]' \
    || { bad "seed write never replicated"; return; }

  # The primary's container AND volume disappear while the group is live —
  # a dead-disk replacement. The survivors keep quorum (2 of 3).
  local n; n="${primary#mysql-}"
  docker rm -f "$primary" >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$n" >/dev/null 2>&1

  local probe
  probe=$([ "$primary" = "mysql-2" ] && echo mysql-3 || echo mysql-2)
  wait_until 120 "survivors elect a new primary" \
    bash -c 'docker exec '"$probe"' wget -q -O /dev/null http://mysql-1:8080/role 2>/dev/null || docker exec '"$probe"' wget -q -O /dev/null http://mysql-2:8080/role 2>/dev/null || docker exec '"$probe"' wget -q -O /dev/null http://mysql-3:8080/role 2>/dev/null' \
    || { bad "no survivor took over as primary"; return; }
  ok "survivors kept serving through the volume loss"

  # A fresh replacement boots at the same name with an empty volume and must
  # come back as a SECONDARY holding the data (recovery/clone), never as a
  # competing empty primary.
  start_node "$n"
  wait_until 420 "replacement rejoins the group" group_is_fully_online "$probe" \
    || { bad "fresh replacement never rejoined"; return; }
  wait_until 120 "data recovered onto the replacement" \
    bash -c '[ "$(docker exec '"$primary"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=50" 2>/dev/null)" = "survives-wipe" ]' \
    || { bad "replacement did not recover the dataset"; return; }
  ok "replacement recovered the dataset"

  wait_until 60 "exactly one primary answers /role 200" exactly_one_primary "$probe" mysql-1 mysql-2 mysql-3 \
    && ok "exactly one primary after the replacement ($(role_codes "$probe" mysql-1 mysql-2 mysql-3))" \
    || bad "expected exactly one primary, got $(role_codes "$probe" mysql-1 mysql-2 mysql-3)"
}

t_split_brain_fork_self_heals() {
  log "t_split_brain_fork_self_heals (a stale fork after a waiver bootstrap must self-heal, never merge silently)"
  # Runs under .invalid so a STOPPED node's name resolves NXDOMAIN exactly
  # like a deleted one — the condition under which the deletion waiver fires
  # on a merely-stopped (data-intact) peer. Short dwells so the waiver arms
  # within the test.
  local old_suffix="${NODE_SUFFIX:-}" old_seeds="$SEEDS"
  teardown_trio
  NODE_SUFFIX=".sb.e2e.invalid"
  SEEDS="mysql-1$NODE_SUFFIX:3306,mysql-2$NODE_SUFFIX:3306,mysql-3$NODE_SUFFIX:3306"
  local n1="mysql-1$NODE_SUFFIX" n2="mysql-2$NODE_SUFFIX" n3="mysql-3$NODE_SUFFIX"

  start_node 1 -e PEER_GONE_DWELL_SECONDS=30
  start_node 2 -e PEER_GONE_DWELL_SECONDS=30
  start_node 3 -e PEER_GONE_DWELL_SECONDS=30
  if ! wait_until 300 "3 ONLINE members" group_is_fully_online "$n1"; then
    bad "group never formed"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return
  fi

  # W1 (k=1) reaches all three.
  sql "$n1" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'w1');"
  wait_until 60 "W1 replicated to the future-behind node" \
    bash -c '[ "$(docker exec '"$n3"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=1" 2>/dev/null)" = "w1" ]' \
    || { bad "W1 never replicated"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return; }
  local derived_name
  derived_name="$(sql "$n1" "SELECT @@group_replication_group_name")"

  # Take the behind node out, then write W2 (k=2='w2-ahead') to the survivors
  # only. n1/n2 now hold {W1,W2}; n3 holds {W1}. W2 occupies the exact GTID
  # coordinate n3's post-bootstrap write will reuse.
  docker stop "$n3" >/dev/null
  wait_until 90 "group drops to 2 members" has_n_online "$n1" 2 \
    || { bad "group never expelled the stopped node"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return; }
  local ahead_primary
  ahead_primary="$(current_primary "$n1" "$n1" "$n2")" || { bad "no primary among survivors"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return; }
  sql "$ahead_primary" "INSERT INTO t.kv VALUES (2,'w2-ahead');"

  # Total outage: stop the survivors too (volumes intact — the bug's premise),
  # then bring back ONLY the behind node. Its stopped peers resolve NXDOMAIN,
  # so past the dwell it waiver-bootstraps — now under a FRESH identity.
  docker stop "$n1" "$n2" >/dev/null
  docker start "$n3" >/dev/null
  wait_until 240 "behind node waiver-bootstraps a fresh group" \
    bash -c '[ "$(docker exec '"$n3"' wget -q -O /dev/null http://'"$n3"':8080/role 2>/dev/null && echo 200 || echo 503)" = "200" ]' \
    || { bad "behind node never re-formed a group"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return; }

  local fresh_name
  fresh_name="$(sql "$n3" "SELECT @@group_replication_group_name")"
  [ -n "$fresh_name" ] && [ "$fresh_name" != "$derived_name" ] \
    && ok "waiver bootstrap minted a fresh group identity ($fresh_name != $derived_name)" \
    || bad "waiver bootstrap reused the derived identity ($fresh_name) — the fence did not arm"

  # W3 (k=2='w3-reformed') on the reformed primary — SAME key, different value,
  # SAME GTID coordinate W2 got. Under the old shared identity this is the
  # silent collision; under the fresh identity it is a distinct transaction.
  sql "$n3" "INSERT INTO t.kv VALUES (2,'w3-reformed') ON DUPLICATE KEY UPDATE v='w3-reformed';"

  # Bring the stale-ahead nodes back. They must self-heal — with NO human
  # action — by discarding their orphaned W2 and recloning from n3, never
  # silently readmitting their forked history.
  docker start "$n1" "$n2" >/dev/null
  wait_until 420 "full group re-forms after the fork heals" group_is_fully_online "$n3" \
    || { bad "group never re-formed 3/3 (stale nodes did not self-heal)"; teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"; return; }
  ok "all three nodes re-formed the group without intervention"

  # The decisive assertion: k=2 is IDENTICAL on every node (no split brain),
  # and it is the reformed primary's value — the stale W2 was discarded.
  local v1 v2 v3
  v1="$(sql "$n1" "SELECT v FROM t.kv WHERE k=2")"
  v2="$(sql "$n2" "SELECT v FROM t.kv WHERE k=2")"
  v3="$(sql "$n3" "SELECT v FROM t.kv WHERE k=2")"
  [ "$v1" = "w3-reformed" ] && [ "$v2" = "w3-reformed" ] && [ "$v3" = "w3-reformed" ] \
    && ok "k=2 converged to the reformed primary's value on all nodes (no fork: $v1/$v2/$v3)" \
    || bad "SPLIT BRAIN: k=2 differs across nodes or kept the stale value ($v1/$v2/$v3)"

  # The pre-fork data survived everywhere.
  [ "$(sql "$n1" "SELECT v FROM t.kv WHERE k=1")" = "w1" ] \
    && ok "pre-fork data (k=1) intact on the healed nodes" \
    || bad "pre-fork data lost on a healed node"

  # And it was a genuine self-heal, logged as a discard — not a silent merge.
  docker logs "$n1" 2>&1 | grep -q "the writes it had that the primary never received are discarded" \
    || docker logs "$n2" 2>&1 | grep -q "the writes it had that the primary never received are discarded" \
    && ok "a stale node logged the divergence self-heal (orphaned tail discarded, not merged)" \
    || bad "no divergence self-heal log line — convergence may have been a silent merge"

  teardown_trio; NODE_SUFFIX="$old_suffix"; SEEDS="$old_seeds"
}

# ---------------------------------------------------------------------------

t_restore_identical_datadirs() {
  log "t_restore_identical_datadirs (a volume backup of one node restored onto every node must reform)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (60,'survives-restore') ON DUPLICATE KEY UPDATE v='survives-restore';"
  wait_until 60 "seed write replicated" \
    bash -c '[ "$(docker exec mysql-2 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=60" 2>/dev/null)" = "survives-restore" ]' \
    || { bad "seed write never replicated"; return; }

  # Simulate a platform volume-backup restore onto the whole cluster: stop
  # the trio and replace every node's datadir with a byte copy of node 1's —
  # auto.cnf included, which is exactly what leaves every node with the SAME
  # server_uuid. Without the identity-regeneration path the first node up
  # bootstraps and the other two are refused forever ("There is already a
  # member with server_uuid ..."), a permanent 1-of-3 group.
  docker rm -f mysql-1 mysql-2 mysql-3 >/dev/null 2>&1
  local n
  for n in 2 3; do
    docker run --rm --label "$LABEL" \
      -v "mysql-ha-e2e-vol-1:/src:ro" -v "mysql-ha-e2e-vol-$n:/dst" \
      alpine sh -c 'find /dst -mindepth 1 -delete && cp -a /src/. /dst/' >/dev/null \
      || { bad "datadir copy onto node $n failed"; return; }
  done
  start_trio

  wait_until 600 "group reforms with 3 ONLINE members" group_is_fully_online mysql-1 \
    || { bad "group never reformed from identical datadirs"; return; }
  ok "group reformed from identical datadirs (3/3 ONLINE)"

  # The uuids must have diverged again — three distinct identities.
  local uuids
  uuids="$( { sql mysql-1 "SELECT @@server_uuid"; sql mysql-2 "SELECT @@server_uuid"; sql mysql-3 "SELECT @@server_uuid"; } | sort -u | wc -l | tr -d '[:space:]')"
  [ "$uuids" = "3" ] \
    && ok "every node minted a distinct server_uuid ($uuids unique)" \
    || bad "expected 3 distinct server_uuids, got $uuids unique"

  # The restored dataset is served, and the reformed group takes writes.
  local v
  v="$(sql mysql-2 "SELECT v FROM t.kv WHERE k=60")"
  [ "$v" = "survives-restore" ] \
    && ok "restored dataset intact on a replica" \
    || bad "restored dataset missing on a replica (got '$v')"
  wait_until 30 "a primary serves /role after the restore" \
    any_role_200 mysql-2 mysql-1 mysql-2 mysql-3 \
    || { bad "no primary after restore"; return; }
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)"
  sql "$primary" "INSERT INTO t.kv VALUES (61,'post-restore') ON DUPLICATE KEY UPDATE v='post-restore';"
  wait_until 60 "post-restore write replicated" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=61" 2>/dev/null)" = "post-restore" ]' \
    && ok "post-restore write replicated group-wide" \
    || bad "post-restore write never replicated"
}

# ---------------------------------------------------------------------------

# corrupt_datadir <n> — garbage over node N's InnoDB system tablespace header
# and redo logs while its container is gone, so mysqld aborts crash recovery
# on every start. This is the unrecoverable-datadir failure mode (a crash
# mid-write, bad blocks) — nothing short of reprovisioning fixes it.
corrupt_datadir() {
  docker run --rm --label "$LABEL" -v "mysql-ha-e2e-vol-$1:/d" alpine sh -c \
    'dd if=/dev/urandom of=/d/ibdata1 bs=4096 count=4 conv=notrunc 2>/dev/null;
     for f in /d/#innodb_redo/*; do dd if=/dev/urandom of="$f" bs=4096 count=4 conv=notrunc 2>/dev/null; done;
     true'
}

t_boot_wedged_member_self_heals() {
  log "t_boot_wedged_member_self_heals (a datadir mysqld cannot recover must reprovision from the group on its own)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (80,'pre-corruption') ON DUPLICATE KEY UPDATE v='pre-corruption';"
  wait_until 60 "seed write replicated" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=80" 2>/dev/null)" = "pre-corruption" ]' \
    || { bad "seed write never replicated"; return; }

  # Corrupt mysql-3's datadir while its container is gone, then bring it back
  # with the self-heal thresholds shrunk to test scale (the container is
  # recreated because env vars are fixed at create time). The survivors keep
  # quorum, so a /role-200 donor exists the whole time.
  docker rm -f mysql-3 >/dev/null 2>&1
  corrupt_datadir 3 || { bad "could not corrupt the datadir"; return; }
  start_node 3 -e BOOT_LOOP_THRESHOLD=2 -e SELF_HEAL_BACKOFF_BASE_SECONDS=1

  # Wait for the DROP before waiting for the rejoin: right after `docker
  # rm -f`, mysql-1's membership view can read stale-3-ONLINE for a moment
  # (failure detection hasn't expelled the removed member yet), so an
  # immediate 3-ONLINE wait passes spuriously before the heal even starts —
  # the same stale-view race the patch-skew rollback probe documents. The
  # drop to 2 can only reflect the real expulsion.
  wait_until 120 "group drops to 2 while the wedged member crash-loops" has_n_online mysql-1 2 \
    || { bad "group never expelled the wedged member"; return; }

  # Everything from here is the node's own doing: failed boots accumulate on
  # the volume marker, the donor gate confirms a quorum-backed primary, the
  # wedged datadir is discarded, and the fresh boot provisions from the group.
  wait_until 600 "wedged member healed itself back to 3 ONLINE" group_is_fully_online mysql-1 \
    || { bad "corrupted member never healed (still stranded)"; return; }
  ok "corrupted member wiped, reprovisioned, and rejoined with no external action"

  docker logs mysql-3 2>&1 | grep -q "discarding local state to reprovision from the group" \
    && ok "the heal logged its evidence before discarding" \
    || bad "no boot-loop self-heal log line on the healed member"

  wait_until 120 "healed member answers SQL locally" \
    bash -c '[ -n "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT 1" 2>/dev/null)" ]' \
    || { bad "healed member never accepted local SQL"; return; }
  # A member can show ONLINE in the view a moment before its applier has
  # replayed the clone backlog, so poll for the pre-corruption row like the
  # post-heal write below instead of SELECTing once.
  wait_until 60 "pre-corruption data recovered onto the healed member" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=80" 2>/dev/null)" = "pre-corruption" ]' \
    && ok "pre-corruption data recovered onto the healed member" \
    || bad "healed member is missing the dataset"

  sql mysql-1 "INSERT INTO t.kv VALUES (81,'post-heal') ON DUPLICATE KEY UPDATE v='post-heal';"
  wait_until 60 "post-heal write replicated" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=81" 2>/dev/null)" = "post-heal" ]' \
    && ok "post-heal writes replicate to the healed member" \
    || bad "post-heal write never reached the healed member"

  [ "$(role_code mysql-1 mysql-3)" = "503" ] \
    && ok "healed member rejoined as a secondary (/role 503)" \
    || bad "healed member answers /role 200"
}

t_stuck_error_member_self_heals() {
  log "t_stuck_error_member_self_heals (an applier-wedged ERROR member must reclone on its own)"
  teardown_trio
  # The stuck dwell is shrunk to test scale (production default is minutes);
  # all three nodes get it so the scenario doesn't depend on which node ends
  # up the victim.
  start_node 1 -e STUCK_MEMBER_DWELL_SECONDS=15 -e SELF_HEAL_BACKOFF_BASE_SECONDS=1
  start_node 2 -e STUCK_MEMBER_DWELL_SECONDS=15 -e SELF_HEAL_BACKOFF_BASE_SECONDS=1
  start_node 3 -e STUCK_MEMBER_DWELL_SECONDS=15 -e SELF_HEAL_BACKOFF_BASE_SECONDS=1

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  local victim
  for victim in mysql-3 mysql-2 mysql-1; do
    [ "$victim" != "$primary" ] && break
  done

  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (90,'pre-wedge') ON DUPLICATE KEY UPDATE v='pre-wedge';"
  wait_until 60 "seed write replicated" \
    bash -c '[ "$(docker exec '"$victim"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=90" 2>/dev/null)" = "pre-wedge" ]' \
    || { bad "seed write never replicated"; return; }

  # Wedge the victim's applier: plant an UNLOGGED local row (sql_log_bin=0 —
  # no GTID minted, so this is not divergence and the divergence self-heal
  # stays out of it), then write the same key on the primary. The replicated
  # INSERT hits a duplicate key on the victim, its applier errors, and the
  # member drops to ERROR — the state it would otherwise sit in forever
  # (auto-rejoin covers expulsion, not applier failures).
  sql "$victim" "SET GLOBAL super_read_only=OFF; SET SESSION sql_log_bin=0; INSERT INTO t.kv VALUES (91,'local-orphan'); SET SESSION sql_log_bin=1; SET GLOBAL super_read_only=ON;" \
    || { bad "could not plant the conflicting local row"; return; }
  sql "$primary" "INSERT INTO t.kv VALUES (91,'from-primary');"

  wait_until 120 "victim drops to ERROR" \
    bash -c '[ "$(docker exec '"$victim"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT MEMBER_STATE FROM performance_schema.replication_group_members WHERE MEMBER_ID=@@server_uuid" 2>/dev/null)" = "ERROR" ]' \
    || { bad "victim never hit ERROR (wedge did not take)"; return; }
  ok "victim wedged in ERROR"

  # Wait for the DROP before waiting for the rejoin: the primary's view can
  # still read stale-3-ONLINE for a moment after the victim's applier dies
  # (the errored member leaves the group via a view change that takes a few
  # seconds to land), so an immediate 3-ONLINE wait passes spuriously before
  # the heal even starts. The drop to 2 can only reflect the real leave.
  wait_until 120 "group drops to 2 while the victim sits in ERROR" has_n_online "$primary" 2 \
    || { bad "group never registered the errored member's leave"; return; }

  # Autonomous from here: dwell, donor gate, stop-plugin, clone, restart,
  # rejoin — no docker/exec intervention.
  wait_until 420 "wedged member recloned and rejoined (3 ONLINE)" group_is_fully_online "$primary" \
    || { bad "ERROR member never healed (still stranded)"; return; }
  ok "ERROR member healed back to 3 ONLINE with no external action"

  docker logs "$victim" 2>&1 | grep -q "provably stuck while the group is healthy" \
    && ok "the heal logged its evidence before discarding" \
    || bad "no stuck-member self-heal log line on the victim"

  wait_until 120 "healed member answers SQL locally" \
    bash -c '[ -n "$(docker exec '"$victim"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT 1" 2>/dev/null)" ]' \
    || { bad "healed member never accepted local SQL"; return; }
  [ "$(sql "$victim" "SELECT v FROM t.kv WHERE k=91")" = "from-primary" ] \
    && ok "conflicting local row was discarded; the group's value won" \
    || bad "victim still carries the wedging local row (or lost the group write)"
}

t_no_quorum_no_wipe() {
  log "t_no_quorum_no_wipe (with no quorum-confirmed donor anywhere, a wedged member must never discard its data)"
  teardown_trio
  start_trio

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  sql mysql-1 "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (95,'must-survive') ON DUPLICATE KEY UPDATE v='must-survive';"
  wait_until 60 "seed write replicated" \
    bash -c '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=95" 2>/dev/null)" = "must-survive" ]' \
    || { bad "seed write never replicated"; return; }

  # Whole-group outage, then the same corruption as the positive scenario —
  # but now NOTHING answers /role 200, so the wedged copy may be the best one
  # left and the heal must hold no matter how many boots fail. A sentinel
  # file marks the datadir so a wipe cannot be missed.
  docker rm -f mysql-3 >/dev/null 2>&1
  docker stop mysql-1 mysql-2 >/dev/null
  docker run --rm --label "$LABEL" -v mysql-ha-e2e-vol-3:/d alpine \
    touch /d/e2e-corruption-sentinel || { bad "could not plant the sentinel"; return; }
  corrupt_datadir 3 || { bad "could not corrupt the datadir"; return; }
  start_node 3 -e BOOT_LOOP_THRESHOLD=2 -e SELF_HEAL_BACKOFF_BASE_SECONDS=1

  # Let it crash-loop well past the threshold (RestartCount is the ground
  # truth for how many boots have failed; the threshold arms on the third).
  wait_until 300 "wedged member boot-looped past the threshold" \
    bash -c '[ "$(docker inspect --format "{{.RestartCount}}" mysql-3 2>/dev/null)" -ge 4 ]' \
    || { bad "member never accumulated enough failed boots"; return; }

  # The decisive assertion: the datadir is untouched — sentinel and the
  # table's tablespace still present — and the wrapper said why it held.
  docker run --rm --label "$LABEL" -v mysql-ha-e2e-vol-3:/d alpine sh -c \
    'test -f /d/e2e-corruption-sentinel && test -e /d/t/kv.ibd' \
    && ok "datadir survived the whole boot-loop window (fail closed, invariant held)" \
    || bad "datadir was discarded with no healthy donor anywhere (invariant broken)"

  docker logs mysql-3 2>&1 | grep -q "refusing to discard the local datadir" \
    && ok "the wrapper logged the fail-closed hold" \
    || bad "no fail-closed log line on the wedged member"

  # This scenario intentionally strands the trio (that is the point); clear
  # everything so the next scenario starts clean.
  teardown_trio
}

# The monitor's gap recovery needs a way to bypass the daily full cadence.
# Pin the endpoint contract against a real mysqld and S3 archive.
t_pitr_full_backup_endpoint_wakes_the_archiver() {
  log "t_pitr_full_backup_endpoint_wakes_the_archiver (authenticated POST queues a full outside the daily cadence)"
  local node=mysql-pitr-trigger
  docker rm -f "$node" mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$node" mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  start_standalone "$node" \
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET" \
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER" \
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD" \
    -e "BINLOG_ARCHIVE_REGION=us-east-1" \
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000" \
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-trigger" \
    -e "BINLOG_FULL_BACKUP_INTERVAL_SECONDS=86400" \
    -e "HEALTH_API_PASSWORD=$API_PW"

  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs '"$node"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs "$node" 2>&1 | tail -40; return; }
  [ "$(mc_count_matching e2e-pitr-trigger/ .meta.json)" = "1" ] \
    || { bad "expected exactly one full before the trigger"; return; }

  local url="http://localhost:8080/pitr/full-backup"
  [ "$(http_code "$node" "$url" --post-data="")" = "401" ] \
    && ok "full-backup trigger requires the health API credential" \
    || { bad "unauthenticated full-backup trigger was not refused"; return; }
  [ "$(http_code "$node" "$url" --post-data="" --header="$(basic_auth_header railway "$API_PW")")" = "202" ] \
    && ok "authenticated full-backup trigger answered 202" \
    || { bad "authenticated full-backup trigger was not accepted"; return; }

  two_trigger_fulls() {
    [ "$(mc_count_matching e2e-pitr-trigger/ .meta.json)" -ge 2 ]
  }
  wait_until 180 "triggered full backup lands" two_trigger_fulls \
    || { bad "triggered full backup never landed"; docker logs "$node" 2>&1 | tail -60; return; }
  docker logs "$node" 2>&1 | grep -q "triggered full backup completed" \
    && ok "the out-of-cadence full completed and was named as triggered" \
    || bad "the second full landed without the triggered completion log"
}

# One archive root, one owner. Two services archiving into the same bucket
# path interleave two databases' histories in one archive, and a restore picks
# the newest full across lineages — the other service's data, served as a
# success. Nothing upstream prevents the configuration (a duplicated service
# keeps its variables; a forked environment may keep its bucket), so the
# archiver claims the root on first use (<path>/owner.json: environment,
# history identity, services) and refuses a root claimed by another
# environment, or by another standalone service of the same environment
# whose history this server does not carry. The group scenarios above cover
# the members' shared root and the converted server; this one pins the two
# refusals and that the refused server is otherwise fine.
t_pitr_archive_root_belongs_to_one_service() {
  log "t_pitr_archive_root_belongs_to_one_service (a forked environment and a duplicated service are refused; the owner archives alone)"
  local owner=mysql-pitr-own-src fork=mysql-pitr-own-fork-env dup=mysql-pitr-own-dup
  docker rm -f "$owner" "$fork" "$dup" mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$owner" "mysql-ha-e2e-vol-$fork" "mysql-ha-e2e-vol-$dup" mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-own"
  )
  start_standalone "$owner" "${archive_env[@]}"
  wait_until 120 "initial full backup on the owner" \
    bash -c 'docker logs '"$owner"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "the owner never took its initial full backup"; docker logs "$owner" 2>&1 | tail -40; return; }
  mc_exists e2e-pitr-own/owner.json \
    && ok "the first archiver claimed the root (owner.json present)" \
    || bad "no owner.json at the root after the first archiver started"
  node_logged "$owner" "archive root recorded as this service's" \
    && ok "the owner logged its claim" || bad "the owner never logged a claim"

  # A forked environment that kept the bucket: the same variables, another
  # environment id.
  start_standalone "$fork" "${archive_env[@]}" -e RAILWAY_ENVIRONMENT_ID="e2e-env-fork"
  wait_until 120 "the foreign-environment service refused to archive" \
    bash -c 'docker logs '"$fork"' 2>&1 | grep -q "PITR archiving refused"' \
    || { bad "a service from another environment was not refused"; docker logs "$fork" 2>&1 | tail -40; return; }
  docker logs "$fork" 2>&1 | grep -q "belongs to environment e2e-env" \
    && ok "the refusal names the owning environment" || bad "the refusal does not name the owning environment"
  wait_until 60 "the refused service serves mysqld regardless" \
    bash -c 'docker exec '"$fork"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "the refused service never became healthy — a refusal must not take the database down"; return; }
  [ "$(pitr_field "$owner" "$fork" archiving)" = "false" ] \
    && ok "/pitr on the refused service reports not archiving" \
    || bad "/pitr on the refused service reports archiving=$(pitr_field "$owner" "$fork" archiving)"
  [ -n "$(pitr_field "$owner" "$fork" last_error)" ] \
    && ok "/pitr on the refused service carries the refusal as last_error" \
    || bad "/pitr on the refused service has no last_error"

  # A duplicated service in the same environment: fresh data, another
  # service id (start_standalone derives it from the name).
  start_standalone "$dup" "${archive_env[@]}"
  wait_until 120 "the duplicated service refused to archive" \
    bash -c 'docker logs '"$dup"' 2>&1 | grep -q "PITR archiving refused"' \
    || { bad "a duplicated service in the same environment was not refused"; docker logs "$dup" 2>&1 | tail -40; return; }
  docker logs "$dup" 2>&1 | grep -q "belongs to service svc-$owner" \
    && ok "the refusal names the owning service" || bad "the refusal does not name the owning service"

  # The owner keeps archiving, alone: its lineage is the only one in the root.
  sql "$owner" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'owner');"
  local f1
  f1="$(active_binlog "$owner")"
  sql "$owner" "FLUSH BINARY LOGS;"
  wait_uploaded "$owner" "$f1" || { bad "the owner's binlog never shipped after the refusals"; return; }
  local lineages
  lineages="$(mc_lineage_count e2e-pitr-own)" || { bad "could not count lineages"; return; }
  [ "$lineages" = "1" ] \
    && ok "the root holds exactly the owner's lineage" \
    || bad "the root holds $lineages lineages — a refused service wrote into it"

  docker rm -f "$owner" "$fork" "$dup" mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$owner" "mysql-ha-e2e-vol-$fork" "mysql-ha-e2e-vol-$dup" mysql-ha-e2e-minio-data >/dev/null 2>&1
}

# PITR: standalone-only in this version, so this scenario never touches the
# GR trio at all — a fresh pair of standalone (non-GR) nodes plus a minio
# container standing in for the S3-compatible bucket. Self-contained: no
# teardown_trio, no shared GR state, safe to run anywhere in the list.
# The platform's credential banner and the prod harness read a rejected
# archive credential off /pitr's last_error. Since the ownership check
# (owner.json) runs before the first upload, the first failure a bad secret
# produces is a HEAD — which carries no error body, so the SDK's account of it
# is a bare "unhandled error". The status must still say what happened: the
# HTTP status the service answered with, and the cause chain, not just the
# outermost "HEAD binlog/owner.json" (prod harness, 2026-09-11 02:04Z).
# A malformed archive variable never takes the database down. The archive
# contract's two failure modes that used to be boot-fatal — a missing sibling
# and a malformed shape (a bare host as the endpoint, the pgBackRest
# convention) — now leave mysqld serving exactly as without the contract,
# archiving off for the boot, and the reason where the platform already reads
# archive trouble: /pitr's last_error (the field the PITR monitor's credential
# banner reads), the log, telemetry. The restore side judges the recover-from
# shape where a restore runs: a fork with a bare-host recover endpoint ends
# its attempt with a refused/recover-config verdict naming the variable — not
# a boot that never reaches a verdict.
# proc_env <node> <user> <comm> <name> — the value of one environment variable
# of a running process with that command name, read as <user>: /proc/N/environ
# is readable only by the process's own user (root inside `docker exec` has
# no ptrace rights over a process another user owns). A defunct process of
# the same name (the entrypoint's init-phase server) has no environ and is
# skipped.
proc_env() {
  docker exec -u "$2" "$1" sh -c \
    'for d in /proc/[0-9]*; do [ "$(cat "$d/comm" 2>/dev/null)" = "'"$3"'" ] && { tr "\0" "\n" < "$d/environ"; } 2>/dev/null | sed -n "s/^'"$4"'=//p"; done | head -1'
}

# 2026-12-18, Station cluster "Railway MySQL memory grows unbounded": glibc
# malloc raises its trim and mmap thresholds after the first large free, and
# each connection thread's arena then keeps tens of megabytes of freed memory
# (measured on Railway: 3.8 GB against 0.57 GB after the same 64-connection
# load). The image pins both thresholds through GLIBC_TUNABLES; this asserts
# the serving mysqld starts with them, and that a service variable still
# replaces the image's value.
#
# glibc 2.34 parses the variable in place and ends the string at the first
# ":", so mysqld's own /proc environ shows only the first tunable. The whole
# value is read from the wrapper (static musl, never parses it), which is the
# environment mysqld inherits; mysqld's is checked for the first tunable.
t_mysqld_starts_with_the_malloc_thresholds() {
  local t="t_mysqld_starts_with_the_malloc_thresholds"
  log "$t"
  docker rm -f mysql-malloc mysql-malloc-own >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-malloc mysql-ha-e2e-vol-mysql-malloc-own >/dev/null 2>&1
  start_standalone mysql-malloc
  start_standalone mysql-malloc-own -e GLIBC_TUNABLES=glibc.malloc.arena_max=4
  wait_standalone_sql_ready mysql-malloc 240 && wait_standalone_sql_ready mysql-malloc-own 240 \
    || { bad "$t" "standalone never served SQL"; docker logs mysql-malloc 2>&1 | tail -30; return; }

  local trim="glibc.malloc.trim_threshold=131072" mmap="glibc.malloc.mmap_threshold=4194304"
  local got; got="$(proc_env mysql-malloc root mysql-wrapper GLIBC_TUNABLES)"
  [ "$got" = "$trim:$mmap" ] \
    && ok "the container environment carries both malloc thresholds" \
    || bad "$t" "the wrapper's GLIBC_TUNABLES is '$got', want '$trim:$mmap'"
  got="$(proc_env mysql-malloc mysql mysqld GLIBC_TUNABLES)"
  case "$got" in
    "$trim"*) ok "mysqld inherits the malloc thresholds" ;;
    *) bad "$t" "mysqld's GLIBC_TUNABLES is '$got', want it to start with '$trim'" ;;
  esac
  got="$(proc_env mysql-malloc-own mysql mysqld GLIBC_TUNABLES)"
  [ "$got" = "glibc.malloc.arena_max=4" ] \
    && ok "a GLIBC_TUNABLES service variable replaces the image's value" \
    || bad "$t" "the service's own GLIBC_TUNABLES did not reach mysqld: '$got'"
  docker rm -f mysql-malloc mysql-malloc-own >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-malloc mysql-ha-e2e-vol-mysql-malloc-own >/dev/null 2>&1
}

t_pitr_malformed_archive_config_refuses_archiving_not_the_database() {
  log "t_pitr_malformed_archive_config_refuses_archiving_not_the_database"
  docker rm -f mysql-pitr-badshape mysql-pitr-nosibling mysql-pitr-badshape-restore >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-badshape mysql-ha-e2e-vol-mysql-pitr-nosibling mysql-ha-e2e-vol-mysql-pitr-badshape-restore >/dev/null 2>&1

  # (a) malformed shape: a bare host as the endpoint.
  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-badshape"
  )
  start_standalone mysql-pitr-badshape "${archive_env[@]}"
  # (b) missing sibling: three of the four set, REGION absent — so the
  # assertion below can tell "named the missing one" from "named them all".
  start_standalone mysql-pitr-nosibling \
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET" \
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER" \
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD" \
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000" \
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-nosibling"

  wait_until 120 "node serves mysqld regardless of the malformed archive endpoint" \
    bash -c 'docker exec mysql-pitr-badshape wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a malformed archive endpoint must not take the database down"; docker logs mysql-pitr-badshape 2>&1 | tail -40; return; }
  sql mysql-pitr-badshape "CREATE DATABASE t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1, 'served');" \
    && [ "$(sql mysql-pitr-badshape "SELECT v FROM t.kv WHERE k=1")" = "served" ] \
    && ok "the database serves and accepts writes with a malformed archive endpoint" \
    || { bad "the database did not accept a write with a malformed archive endpoint"; docker logs mysql-pitr-badshape 2>&1 | tail -40; return; }

  local last_error
  last_error="$(pitr_field mysql-pitr-badshape mysql-pitr-badshape last_error)"
  log "last_error: $last_error"
  printf '%s' "$last_error" | grep -q 'BINLOG_ARCHIVE_ENDPOINT' \
    && printf '%s' "$last_error" | grep -q 'https://mysql-ha-e2e-minio:9000' \
    && ok "/pitr names the malformed variable and the fix in last_error (the field the monitor's banner reads)" \
    || bad "/pitr's last_error does not name BINLOG_ARCHIVE_ENDPOINT and the fix: '$last_error'"
  local configured archiving
  configured="$(pitr_field mysql-pitr-badshape mysql-pitr-badshape archive_configured)"
  archiving="$(pitr_field mysql-pitr-badshape mysql-pitr-badshape archiving)"
  [ "$configured" = "true" ] && [ "$archiving" = "false" ] \
    && ok "/pitr reports the contract present (archive_configured=true) and archiving off" \
    || bad "/pitr should report archive_configured=true archiving=false; got configured=$configured archiving=$archiving"
  docker logs mysql-pitr-badshape 2>&1 | grep -q '"message":"Fix the archive variable named in the reason and redeploy' \
    && ok "the refusal is logged" \
    || bad "no 'PITR archiving refused' log line on the malformed-endpoint node"
  docker logs mysql-pitr-badshape 2>&1 | grep -qE 'initial full backup|binlog uploaded|building the PITR' \
    && bad "the archiver ran against a malformed endpoint" \
    || ok "the archiver never started against the malformed endpoint"

  wait_until 120 "node serves mysqld with BINLOG_ARCHIVE_REGION missing" \
    bash -c 'docker exec mysql-pitr-nosibling wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a missing archive sibling must not take the database down"; docker logs mysql-pitr-nosibling 2>&1 | tail -40; return; }
  [ "$(sql mysql-pitr-nosibling "SELECT 1")" = "1" ] \
    && ok "the database answers queries with a missing archive sibling" \
    || bad "the database did not answer with a missing archive sibling"
  last_error="$(pitr_field mysql-pitr-nosibling mysql-pitr-nosibling last_error)"
  log "last_error: $last_error"
  printf '%s' "$last_error" | grep -q 'BINLOG_ARCHIVE_REGION' \
    && ok "/pitr names the missing sibling (BINLOG_ARCHIVE_REGION) in last_error" \
    || bad "/pitr's last_error does not name the missing sibling: '$last_error'"
  printf '%s' "$last_error" | grep -qE 'BINLOG_ARCHIVE_(KEY|SECRET|ENDPOINT)' \
    && bad "/pitr's last_error names a sibling that IS set: '$last_error'" \
    || ok "/pitr names only the missing sibling, not the three that are set"

  # Restore side: the recover-from shape is judged on the fork that restores,
  # as a verdict the platform reads (kind is free text, reason verbatim).
  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-badshape"
    -e "MYSQL_RECOVERY_TARGET_TIME=2026-01-01T00:00:00.000Z"
  )
  start_standalone mysql-pitr-badshape-restore "${recover_env[@]}"
  wait_until 120 "refused/recover-config verdict for a bare-host recover endpoint" \
    bash -c 'docker logs mysql-pitr-badshape-restore 2>&1 | grep "\"message\":\"point-in-time restore verdict\"" | grep "\"verdict\":\"refused\"" | grep -q "\"kind\":\"recover-config\""' \
    && ok "a bare-host BINLOG_RECOVER_FROM_ENDPOINT ends the attempt with a refused/recover-config verdict" \
    || { bad "no refused/recover-config verdict for a bare-host recover endpoint"; docker logs mysql-pitr-badshape-restore 2>&1 | tail -30; }
  docker logs mysql-pitr-badshape-restore 2>&1 | grep '"kind":"recover-config"' | grep -q 'BINLOG_RECOVER_FROM_ENDPOINT' \
    && ok "the recover-config verdict names BINLOG_RECOVER_FROM_ENDPOINT" \
    || bad "the recover-config verdict does not name the variable"

  docker rm -f mysql-pitr-badshape mysql-pitr-nosibling mysql-pitr-badshape-restore >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-badshape mysql-ha-e2e-vol-mysql-pitr-nosibling mysql-ha-e2e-vol-mysql-pitr-badshape-restore >/dev/null 2>&1
}

t_pitr_rejected_credentials_are_named_in_status() {
  log "t_pitr_rejected_credentials_are_named_in_status"
  docker rm -f mysql-pitr-badcred mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-badcred mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }

  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=not-the-secret"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-badcred"
  )
  start_standalone mysql-pitr-badcred "${archive_env[@]}"
  wait_until 120 "node serves mysqld regardless of the archive" \
    bash -c 'docker exec mysql-pitr-badcred wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a rejected archive credential must not take the database down"; docker logs mysql-pitr-badcred 2>&1 | tail -40; return; }

  wait_until 180 "/pitr carries a last_error" \
    bash -c '[ -n "$(docker exec mysql-pitr-badcred wget -q -O - http://localhost:8080/pitr 2>/dev/null | grep -o "\"last_error\":\"[^\"]*\"")" ]' \
    || { bad "/pitr never recorded an error for a rejected credential"; docker logs mysql-pitr-badcred 2>&1 | tail -40; return; }
  local last_error
  last_error="$(pitr_field mysql-pitr-badcred mysql-pitr-badcred last_error)"
  log "last_error: $last_error"
  printf '%s' "$last_error" | grep -qE 'AccessDenied|SignatureDoesNotMatch|InvalidAccessKeyId|Forbidden|(^|[^0-9])403([^0-9]|$)' \
    && ok "/pitr names the rejection (status or code), not just the operation" \
    || bad "/pitr's last_error does not name the credential rejection: $last_error"
  [ "$(mc_count e2e-pitr-badcred/ 2>/dev/null || echo x)" = "0" ] \
    && ok "nothing reached the archive root under the rejected credential" \
    || bad "objects landed under the archive root despite the rejected credential"
}

# A customer's migration runs while the daily full is being dumped. MySQL's
# manual: while a --single-transaction dump runs, no other connection may
# ALTER/CREATE/DROP/RENAME/TRUNCATE a table being dumped, or the dump reads
# wrong contents or fails — and a restore from such a full is wrong from its
# base. The archiver holds LOCK INSTANCE FOR BACKUP across the dump: DDL waits
# for it, and a scheduled full taken under a DDL storm neither fails nor lies
# — a restore to a target after the storm serves exactly the source's tables
# and rows. DML is timed separately: the only write stall a full may cost is
# the global read lock's own bounded wait plus the instant the dump takes to
# open its snapshot.
t_pitr_full_backup_holds_ddl_and_stays_consistent() {
  log "t_pitr_full_backup_holds_ddl_and_stays_consistent"
  docker rm -f mysql-pitr-ddl-src mysql-pitr-ddl-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-ddl-src mysql-ha-e2e-vol-mysql-pitr-ddl-restore mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-ddl"
    -e "BINLOG_FULL_BACKUP_INTERVAL_SECONDS=45"
  )
  start_standalone mysql-pitr-ddl-src "${archive_env[@]}"
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-ddl-src 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs mysql-pitr-ddl-src 2>&1 | tail -40; return; }
  node_logged mysql-pitr-ddl-src "holding the instance backup lock for the dump" \
    && ok "the initial full held the instance backup lock" \
    || bad "the initial full did not take the instance backup lock"
  sql mysql-pitr-ddl-src "CREATE DATABASE t; CREATE TABLE t.kv (k INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(64));"

  # The storm: DDL and DML interleaved for ~90 s, across the scheduled full
  # due ~45 s in. Every statement's failure is counted; DDL may WAIT for the
  # dump, none may fail. (Whether DML waited is measured by the probe below —
  # a batch that also carries DDL cannot tell.)
  local failures
  failures="$(mktemp)"
  (
    i=0
    end=$(( $(date +%s) + 90 ))
    while [ "$(date +%s)" -lt "$end" ]; do
      i=$((i+1))
      sql mysql-pitr-ddl-src "CREATE TABLE t.storm_$i (id INT PRIMARY KEY, note VARCHAR(32)); INSERT INTO t.storm_$i VALUES (1,'made'); ALTER TABLE t.storm_$i ADD COLUMN extra INT DEFAULT 0; INSERT INTO t.kv (v) VALUES ('during-storm-$i');" >/dev/null 2>&1 || echo "iteration $i failed" >> "$failures"
      [ $((i % 3)) -eq 0 ] && { sql mysql-pitr-ddl-src "DROP TABLE t.storm_$i;" >/dev/null 2>&1 || echo "drop $i failed" >> "$failures"; }
      # Close a binlog every few iterations so the shipping pass has files to
      # upload AND reclaim throughout the storm — some of those reclaims land
      # while the scheduled full holds the backup lock, which refuses PURGE.
      [ $((i % 3)) -eq 0 ] && sql mysql-pitr-ddl-src "FLUSH BINARY LOGS;" >/dev/null 2>&1
    done
    echo "$i" > "$failures.count"
  ) &
  local storm_pid=$!
  # The DML probe: a second client inserting single rows, one every 200 ms,
  # for the same 90 s, timing each statement. The full may cost a write at
  # most the global read lock's wait (GLOBAL_READ_LOCK_WAIT, 5 s) plus the
  # instant the dump takes to open its snapshot; docker exec adds its own
  # few hundred ms. Anything past that bound is the backup holding the
  # customer's writes — the defect under test. Each latency is one line; a
  # failed insert is the word `failed`.
  local dml_latencies
  dml_latencies="$(mktemp)"
  (
    j=0
    end=$(( $(date +%s) + 90 ))
    while [ "$(date +%s)" -lt "$end" ]; do
      j=$((j+1))
      t0=$(date +%s%N)
      if sql mysql-pitr-ddl-src "INSERT INTO t.kv (v) VALUES ('dml-probe-$j');" >/dev/null 2>&1; then
        echo $(( ($(date +%s%N) - t0) / 1000000 )) >> "$dml_latencies"
      else
        echo failed >> "$dml_latencies"
      fi
      sleep 0.2
    done
  ) &
  local dml_pid=$!
  wait_until 120 "scheduled full backup completed under the storm" \
    bash -c 'docker logs mysql-pitr-ddl-src 2>&1 | grep -q "scheduled full backup completed"' \
    || { bad "no scheduled full completed while DDL ran"; kill "$storm_pid" "$dml_pid" 2>/dev/null; docker logs mysql-pitr-ddl-src 2>&1 | tail -40; return; }
  wait "$storm_pid" 2>/dev/null
  wait "$dml_pid" 2>/dev/null
  local iterations
  iterations="$(cat "$failures.count" 2>/dev/null || echo 0)"
  log "storm ran $iterations iterations; failures: $(wc -l < "$failures" | tr -d ' ')"
  [ "$iterations" -ge 10 ] && ok "the storm ran $iterations DDL+DML iterations across the scheduled full" || bad "the storm barely ran ($iterations iterations)"
  [ ! -s "$failures" ] \
    && ok "no statement failed while the full was dumped (DDL waited for the dump)" \
    || bad "statements failed during the full: $(head -3 "$failures" | tr '\n' ';')"
  rm -f "$failures" "$failures.count"
  local dml_count dml_failed dml_max
  dml_count="$(grep -c '^[0-9]' "$dml_latencies")"
  dml_failed="$(grep -c '^failed' "$dml_latencies")"
  dml_max="$(grep '^[0-9]' "$dml_latencies" | sort -n | tail -1)"
  log "DML probe: $dml_count inserts, $dml_failed failed, slowest ${dml_max:-0} ms"
  [ "$dml_count" -ge 20 ] && [ "$dml_failed" -eq 0 ] \
    && ok "single-row inserts kept flowing across the scheduled full ($dml_count of them, none failed)" \
    || bad "the DML probe did not flow across the full: $dml_count inserts, $dml_failed failed"
  [ -n "$dml_max" ] && [ "$dml_max" -lt 8000 ] \
    && ok "no insert waited longer than the read lock's own bound during the full (slowest ${dml_max} ms)" \
    || bad "an insert waited ${dml_max:-?} ms during the full: the backup held the customer's writes"
  rm -f "$dml_latencies"
  node_logged mysql-pitr-ddl-src "full backup failed" \
    && bad "a full backup failed under the DDL storm (the dump saw a table change under it)" \
    || ok "no full backup failed under the storm"
  [ "$(docker logs mysql-pitr-ddl-src 2>&1 | grep -c "holding the instance backup lock for the dump")" -ge 2 ] \
    && ok "the scheduled full held the instance backup lock too" \
    || bad "the scheduled full did not take the instance backup lock"
  # The lock refuses PURGE BINARY LOGS outright (server error 4085). The
  # archiver's own reclaim must step aside for its own dump — never be
  # counted as a shipping failure that lands on /pitr and reaches the monitor.
  node_logged mysql-pitr-ddl-src "binlog reclaim deferred" \
    && log "a reclaim overlapped a dump and was deferred (the case under test occurred)" \
    || log "no reclaim overlapped a dump in this run (the case under test did not occur; the guards below still hold)"
  node_logged mysql-pitr-ddl-src "binlog shipping pass failed" \
    && bad "a shipping pass was reported failed while the fulls held the backup lock: $(docker logs mysql-pitr-ddl-src 2>&1 | grep 'binlog shipping pass failed' | head -1 | cut -c1-200)" \
    || ok "no shipping pass was reported failed across the storm's fulls"
  # pitr_field prints JSON null as the bare word `null`; an empty answer means
  # /pitr could not be read at all, which is not "no error" either.
  local storm_last_error
  storm_last_error="$(pitr_field mysql-pitr-ddl-src localhost last_error)"
  [ "$storm_last_error" = "null" ] \
    && ok "/pitr carries no last_error after the storm" \
    || bad "/pitr carries a last_error after the storm: '$storm_last_error'"
  node_logged mysql-pitr-ddl-src "reclaimed uploaded binlogs" \
    && ok "uploaded binlogs were reclaimed once the lock was released" \
    || bad "no reclaim ever ran across the storm"

  # The source's shape at T, then a restore to T must match it exactly.
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  local src_tables src_rows
  src_tables="$(sql mysql-pitr-ddl-src "SELECT GROUP_CONCAT(table_name ORDER BY table_name) FROM information_schema.tables WHERE table_schema='t'")"
  src_rows="$(sql mysql-pitr-ddl-src "SELECT COUNT(*) FROM t.kv")"
  sleep 2
  sql mysql-pitr-ddl-src "INSERT INTO t.kv (v) VALUES ('after-t');"
  sql mysql-pitr-ddl-src "FLUSH BINARY LOGS;"
  wait_until 60 "binlog shipped" \
    bash -c 'docker logs mysql-pitr-ddl-src 2>&1 | grep -q "binlog uploaded"' \
    || { bad "binlog was never shipped to the bucket"; return; }

  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-ddl"
    -e "MYSQL_RECOVERY_TARGET_TIME=$t"
  )
  start_standalone mysql-pitr-ddl-restore "${recover_env[@]}"
  wait_until 240 "restore after the storm completed and serving" \
    bash -c 'docker exec mysql-pitr-ddl-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a restore from the full taken under the storm did not complete"; docker logs mysql-pitr-ddl-restore 2>&1 | tail -60; return; }
  node_logged mysql-pitr-ddl-restore "selected full backup for restore" && ok "the restore started from the full taken under the storm" || bad "the restore selected no full"
  local fork_tables fork_rows
  fork_tables="$(sql mysql-pitr-ddl-restore "SELECT GROUP_CONCAT(table_name ORDER BY table_name) FROM information_schema.tables WHERE table_schema='t'")"
  fork_rows="$(sql mysql-pitr-ddl-restore "SELECT COUNT(*) FROM t.kv")"
  [ "$fork_tables" = "$src_tables" ] \
    && ok "the fork's tables match the source's at T" \
    || bad "table set differs: source [$src_tables] vs fork [$fork_tables]"
  [ "$fork_rows" = "$src_rows" ] \
    && ok "the fork's kv rows ($fork_rows) match the source's at T" \
    || bad "kv rows differ: source $src_rows vs fork $fork_rows"

  docker rm -f mysql-pitr-ddl-src mysql-pitr-ddl-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-ddl-src mysql-ha-e2e-vol-mysql-pitr-ddl-restore mysql-ha-e2e-minio-data >/dev/null 2>&1
}

# The dump carries every CREATE EVENT (`--events`) and MySQL's scheduler is ON
# by default, so a restore-phase server that loads the dump starts running the
# customer's scheduled events while the binlog is still being replayed: rows
# the source never had at the target, written with log_bin OFF so nothing
# records them. The restore-phase mysqld runs with the scheduler disabled; the
# serving mysqld that boots on the finished datadir runs it as configured.
#
# For the scenario to see the difference, the event must be DEFINED on the
# restore-phase server while a tick falls due — otherwise a scheduler-on
# server passes it too. So the event is created before a full is taken (its
# definition travels in the dump and is live from the moment the dump loads),
# and one 64 MiB statement written after that full makes the binlog replay
# that follows last seconds. Both premises are asserted: the selected dump
# carries the definition, and the replay spanned at least two whole seconds
# (the event ticks every second). The first form of this scenario
# (2026-09-14) created the event after the initial full, so it reached the
# fork as the last statement of a millisecond replay and the scheduler-on
# server shut down before its first tick was due — it passed without the fix.
t_pitr_restore_keeps_scheduled_events_quiet_during_replay() {
  log "t_pitr_restore_keeps_scheduled_events_quiet_during_replay (an event defined in the full stays quiet through a seconds-long replay)"
  docker rm -f mysql-pitr-ev-src mysql-pitr-ev-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-ev-src mysql-ha-e2e-vol-mysql-pitr-ev-restore mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-events"
  )
  # A short full cadence, so a full taken after the event exists lands within
  # the scenario — and long enough that no further full lands between the
  # bulk write below and T (that full would carry the write and shrink the
  # replay this scenario needs).
  start_standalone mysql-pitr-ev-src "${archive_env[@]}" -e BINLOG_FULL_BACKUP_INTERVAL_SECONDS=45
  wait_standalone_sql_ready mysql-pitr-ev-src 120 \
    || { bad "PITR source node never became healthy"; return; }

  # A scheduled event ticking every second. Each row records whether the server
  # that wrote it had binary logging on: the source and the serving fork do
  # (1); only the restore-phase server runs with --skip-log-bin (0), so a row
  # with log_bin=0 can only have been written DURING the restore.
  sql mysql-pitr-ev-src "CREATE DATABASE t; CREATE TABLE t.ticks (id INT AUTO_INCREMENT PRIMARY KEY, at DATETIME(3) NOT NULL, logbin TINYINT NOT NULL); CREATE EVENT t.tick ON SCHEDULE EVERY 1 SECOND DO INSERT INTO t.ticks (at, logbin) VALUES (UTC_TIMESTAMP(3), @@log_bin);" \
    || { bad "could not create the scheduled event on the source"; dump_node_log mysql-pitr-ev-src; return; }
  # The initial full is taken the moment the archiver starts — before the
  # event existed. Wait for a full that STARTED after the event was created:
  # any full completed beyond the count of fulls started by now is one.
  local fulls_started
  fulls_started="$(docker logs mysql-pitr-ev-src 2>&1 | grep -c '"message":"starting full backup"')"
  wait_until 120 "a full backup taken after the event was created" \
    bash -c 'docker logs mysql-pitr-ev-src 2>&1 | grep -c "full backup completed" | awk "{exit !(\$1 > '"$fulls_started"')}"' \
    || { bad "no full backup was taken after the event was created"; docker logs mysql-pitr-ev-src 2>&1 | tail -40; return; }
  wait_until 30 "the event has ticked a few times" \
    bash -c '[ "$(docker exec mysql-pitr-ev-src mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT COUNT(*) FROM t.ticks" 2>/dev/null)" -ge 3 ]' \
    || { bad "the scheduled event never ran on the source"; return; }
  # 16384 rows x 4 KiB in ONE statement, written AFTER the full so the restore
  # replays it: the restore-phase server lives through seconds of replay with
  # the event defined (the shape t_pitr_restore_replays_a_large_single_statement pins).
  sql mysql-pitr-ev-src "SET SESSION cte_max_recursion_depth = 20000; CREATE TABLE t.big (id INT AUTO_INCREMENT PRIMARY KEY, payload VARBINARY(4096) NOT NULL); INSERT INTO t.big (payload) WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n WHERE i < 16384) SELECT CONCAT(RANDOM_BYTES(1024), RANDOM_BYTES(1024), RANDOM_BYTES(1024), RANDOM_BYTES(1024)) FROM n;" \
    || { bad "the 64 MiB single-statement write failed on the source"; return; }
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  sleep 3
  local expected
  expected="$(sql mysql-pitr-ev-src "SELECT COUNT(*) FROM t.ticks WHERE at < '${t:0:10} ${t:11:8}'")"
  log "captured T=$t; the source had $expected ticks before it"
  local f
  f="$(active_binlog mysql-pitr-ev-src)"
  sql mysql-pitr-ev-src "FLUSH BINARY LOGS;"
  wait_uploaded mysql-pitr-ev-src "$f" 120 \
    || { bad "the binlog carrying the ticks and the bulk write never shipped"; docker logs mysql-pitr-ev-src 2>&1 | tail -40; return; }

  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-events"
    -e "MYSQL_RECOVERY_TARGET_TIME=$t"
  )
  start_standalone mysql-pitr-ev-restore "${recover_env[@]}"
  wait_until 300 "restore completed and serving" \
    bash -c 'docker exec mysql-pitr-ev-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "restored node never became healthy"; docker logs mysql-pitr-ev-restore 2>&1 | tail -60; return; }

  # Premise 1: the restore started from a full whose dump carries the event's
  # definition — a scheduler-on server had the event from the moment the
  # dump loaded, not from the last replayed statement.
  local dump_key
  dump_key="$(docker logs mysql-pitr-ev-restore 2>&1 | grep -o '"dump_key":"[^"]*"' | head -1 | cut -d'"' -f4)"
  if [ -n "$dump_key" ] && mc_cat "$dump_key" | gunzip -c 2>/dev/null | grep -q -- 'EVENT `tick`'; then
    ok "premise: the selected full carries the event's definition ($dump_key)"
  else
    bad "premise failed: the selected full does not carry CREATE EVENT tick (dump_key='$dump_key'); the scenario cannot discriminate"
  fi
  # Premise 2: the replay spanned at least two whole seconds with the event
  # defined — it ticks every second, so a scheduler-on server would have
  # fired at least once in that window.
  local replay_from replay_to replay_secs
  replay_from="$(log_epoch mysql-pitr-ev-restore '"message":"full backup loaded"')"
  replay_to="$(log_epoch mysql-pitr-ev-restore '"message":"binlog replay complete"')"
  if [ -n "$replay_from" ] && [ -n "$replay_to" ]; then
    replay_secs=$((replay_to - replay_from))
    [ "$replay_secs" -ge 2 ] \
      && ok "premise: the binlog replay spanned $replay_secs s with the event defined (a tick was due)" \
      || bad "premise failed: the binlog replay spanned only $replay_secs s — a 1-second event may never have come due; the scenario cannot discriminate"
  else
    bad "premise unverifiable: replay timestamps not found in the fork's log (loaded='$replay_from' complete='$replay_to')"
  fi

  local quiet before_t sched
  quiet="$(sql mysql-pitr-ev-restore "SELECT COUNT(*) FROM t.ticks WHERE logbin = 0")"
  [ "$quiet" = "0" ] \
    && ok "no event fired on the restore-phase server (0 rows written with log_bin off)" \
    || bad "the scheduled event ran $quiet time(s) on the restore-phase server, writing rows the source never had at the target"
  before_t="$(sql mysql-pitr-ev-restore "SELECT COUNT(*) FROM t.ticks WHERE at < '${t:0:10} ${t:11:8}'")"
  [ "$before_t" = "$expected" ] \
    && ok "the fork holds exactly the source's $expected ticks before T" \
    || bad "the fork holds $before_t ticks before T; the source had $expected"
  [ "$(sql mysql-pitr-ev-restore "SELECT COUNT(*) FROM t.big")" = "16384" ] \
    && ok "the 64 MiB statement replayed whole" \
    || bad "the 64 MiB statement did not replay whole"
  sched="$(sql mysql-pitr-ev-restore "SELECT @@event_scheduler")"
  [ "$sched" = "ON" ] \
    && ok "the serving fork runs the event scheduler again (the customer's events resume after the restore)" \
    || bad "the serving fork's event scheduler is '$sched'; the restore-phase setting leaked into the serving server"

  docker rm -f mysql-pitr-ev-src mysql-pitr-ev-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-ev-src mysql-ha-e2e-vol-mysql-pitr-ev-restore mysql-ha-e2e-minio-data >/dev/null 2>&1
}

# The target is UTC and the replay's cut-off is `--stop-datetime`, which
# mysqlbinlog reads in ITS local time zone; the wrapper pins TZ=UTC on that
# process. A customer's service may well run with TZ set (Railway passes the
# service's variables to the container), so the contract is pinned under a
# non-UTC zone on both the source and the fork: the restore lands on the exact
# UTC second; three hours off would be the symptom.
t_pitr_restore_honours_utc_targets_under_a_local_timezone() {
  log "t_pitr_restore_honours_utc_targets_under_a_local_timezone"
  docker rm -f mysql-pitr-tz-src mysql-pitr-tz-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-tz-src mysql-ha-e2e-vol-mysql-pitr-tz-restore mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-tz"
    -e "TZ=America/Sao_Paulo"
  )
  start_standalone mysql-pitr-tz-src "${archive_env[@]}"
  wait_standalone_sql_ready mysql-pitr-tz-src 120 \
    || { bad "PITR source node never became healthy"; return; }
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-tz-src 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs mysql-pitr-tz-src 2>&1 | tail -40; return; }
  local zone
  zone="$(sql mysql-pitr-tz-src "SELECT @@system_time_zone")"
  [ -n "$zone" ] && [ "$zone" != "UTC" ] \
    && ok "the source runs under a non-UTC zone ($zone)" \
    || { bad "the source did not pick up TZ (system_time_zone='$zone'); the scenario proves nothing"; return; }

  sql mysql-pitr-tz-src "CREATE DATABASE t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'before-t');"
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T=$t (UTC)"
  sleep 2
  sql mysql-pitr-tz-src "INSERT INTO t.kv VALUES (2,'after-t');"
  sql mysql-pitr-tz-src "FLUSH BINARY LOGS;"
  wait_until 60 "binlog shipped" \
    bash -c 'docker logs mysql-pitr-tz-src 2>&1 | grep -q "binlog uploaded"' \
    || { bad "binlog was never shipped to the bucket"; docker logs mysql-pitr-tz-src 2>&1 | tail -40; return; }

  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-tz"
    -e "MYSQL_RECOVERY_TARGET_TIME=$t"
    -e "TZ=America/Sao_Paulo"
  )
  start_standalone mysql-pitr-tz-restore "${recover_env[@]}"
  wait_until 180 "restore completed and serving" \
    bash -c 'docker exec mysql-pitr-tz-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "restored node never became healthy"; docker logs mysql-pitr-tz-restore 2>&1 | tail -60; return; }
  [ "$(sql mysql-pitr-tz-restore "SELECT v FROM t.kv WHERE k=1")" = "before-t" ] \
    && ok "pre-T row present under a local time zone" || bad "pre-T row missing under a local time zone"
  [ -z "$(sql mysql-pitr-tz-restore "SELECT v FROM t.kv WHERE k=2")" ] \
    && ok "post-T row absent: the UTC target was not shifted by the container's zone" \
    || bad "post-T row present: the target was read in the container's local zone (a three-hour shift)"

  docker rm -f mysql-pitr-tz-src mysql-pitr-tz-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-tz-src mysql-ha-e2e-vol-mysql-pitr-tz-restore mysql-ha-e2e-minio-data >/dev/null 2>&1
}

# PITR disabled and re-enabled on the same service: the platform's disable
# strips BINLOG_ARCHIVE_* and redeploys, re-enable puts them back. Binlogs
# closed while archiving was off stay in the datadir (mysqld's expiry is
# days), so the re-enabled archiver ships them late and the window has no
# hole: a target INSIDE the disabled stretch restores. No new full is taken
# for it; the archive-wide cadence still holds.
t_pitr_disable_then_reenable_ships_the_gap_late() {
  log "t_pitr_disable_then_reenable_ships_the_gap_late"
  docker rm -f mysql-pitr-toggle-src mysql-pitr-toggle-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-toggle-src mysql-ha-e2e-vol-mysql-pitr-toggle-restore mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-toggle"
    -e "BINLOG_ROTATE_INTERVAL_SECONDS=3600"
  )
  start_standalone mysql-pitr-toggle-src "${archive_env[@]}"
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-toggle-src 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs mysql-pitr-toggle-src 2>&1 | tail -40; return; }
  sql mysql-pitr-toggle-src "CREATE DATABASE t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'while-enabled');"
  local f1
  f1="$(active_binlog mysql-pitr-toggle-src)"
  sql mysql-pitr-toggle-src "FLUSH BINARY LOGS;"
  wait_uploaded mysql-pitr-toggle-src "$f1" || { bad "the first binlog never shipped"; return; }
  ok "archiving on: $f1 shipped"

  # Disable: same volume, no archive contract.
  docker rm -f mysql-pitr-toggle-src >/dev/null 2>&1
  start_standalone mysql-pitr-toggle-src
  wait_until 120 "node serving with archiving off" \
    bash -c 'docker exec mysql-pitr-toggle-src wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "node never came back with archiving off"; return; }
  node_logged mysql-pitr-toggle-src "starting PITR archiver" \
    && bad "an archiver started without an archive contract" \
    || ok "archiving off: no archiver started"
  sql mysql-pitr-toggle-src "INSERT INTO t.kv VALUES (2,'while-disabled');"
  local f2
  f2="$(active_binlog mysql-pitr-toggle-src)"
  sql mysql-pitr-toggle-src "FLUSH BINARY LOGS;"
  sleep 3
  sql mysql-pitr-toggle-src "INSERT INTO t.kv VALUES (3,'also-while-disabled');"
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T=$t inside the disabled stretch (rows 1-3 before it)"
  sleep 2
  sql mysql-pitr-toggle-src "INSERT INTO t.kv VALUES (4,'after-t-still-disabled');"
  local f3
  f3="$(active_binlog mysql-pitr-toggle-src)"
  sql mysql-pitr-toggle-src "FLUSH BINARY LOGS;"

  # Re-enable: the archive contract is back on the same volume.
  docker rm -f mysql-pitr-toggle-src >/dev/null 2>&1
  start_standalone mysql-pitr-toggle-src "${archive_env[@]}"
  wait_uploaded mysql-pitr-toggle-src "$f2" 180 \
    && ok "re-enabled archiver shipped $f2, closed while archiving was off" \
    || { bad "the binlog closed while archiving was off ($f2) was never shipped after re-enable"; docker logs mysql-pitr-toggle-src 2>&1 | tail -40; return; }
  wait_uploaded mysql-pitr-toggle-src "$f3" 120 \
    && ok "re-enabled archiver shipped $f3 too" \
    || { bad "$f3 was never shipped after re-enable"; return; }
  local fulls
  fulls="$(mc_count_matching e2e-pitr-toggle/ .meta.json)" || { bad "could not count fulls"; return; }
  [ "$fulls" = "1" ] \
    && ok "re-enable took no new full backup (the archive-wide cadence holds; 1 full)" \
    || bad "expected 1 full after re-enable, found $fulls"

  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-toggle"
    -e "MYSQL_RECOVERY_TARGET_TIME=$t"
  )
  start_standalone mysql-pitr-toggle-restore "${recover_env[@]}"
  wait_until 180 "restore into the once-disabled stretch completed and serving" \
    bash -c 'docker exec mysql-pitr-toggle-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a target inside the once-disabled stretch was not restorable"; docker logs mysql-pitr-toggle-restore 2>&1 | tail -60; return; }
  [ "$(sql mysql-pitr-toggle-restore "SELECT v FROM t.kv WHERE k=3")" = "also-while-disabled" ] \
    && ok "a row written while archiving was off is restorable (its binlog shipped late)" \
    || bad "a row written while archiving was off is missing from the restore"
  [ -z "$(sql mysql-pitr-toggle-restore "SELECT v FROM t.kv WHERE k=4")" ] \
    && ok "the row after T is absent" || bad "the row after T is present"

  docker rm -f mysql-pitr-toggle-src mysql-pitr-toggle-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-toggle-src mysql-ha-e2e-vol-mysql-pitr-toggle-restore mysql-ha-e2e-minio-data >/dev/null 2>&1
}

t_pitr_archive_and_restore_to_point_in_time() {
  log "t_pitr_archive_and_restore_to_point_in_time"
  docker rm -f mysql-pitr-src mysql-pitr-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-src mysql-ha-e2e-vol-mysql-pitr-restore mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  ok "minio up with bucket $PITR_BUCKET"

  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr"
  )
  start_standalone mysql-pitr-src "${archive_env[@]}"

  wait_standalone_sql_ready mysql-pitr-src 120 \
    || { bad "PITR source node never became healthy"; return; }
  ok "PITR source node up with archiving enabled"

  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-src 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs mysql-pitr-src 2>&1 | tail -40; return; }
  ok "initial full backup completed"

  sql mysql-pitr-src "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'before-t1');"
  # Second-granularity separation on both sides of T1 — mysqlbinlog's
  # --stop-datetime is second-granular, so the marker rows must not share a
  # wall-clock second with the writes they need to be distinguished from.
  sleep 2
  local t1
  t1="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T1=$t1"
  sleep 2
  sql mysql-pitr-src "INSERT INTO t.kv VALUES (2,'after-t1');"
  sql mysql-pitr-src "DROP TABLE t.kv;"

  # Force rotation so the pre-drop data closes into a shippable binlog file
  # instead of waiting out BINLOG_ROTATE_INTERVAL_SECONDS.
  sql mysql-pitr-src "FLUSH BINARY LOGS;"

  wait_until 60 "binlog shipped" \
    bash -c 'docker logs mysql-pitr-src 2>&1 | grep -q "binlog uploaded"' \
    || { bad "binlog was never shipped to the bucket"; docker logs mysql-pitr-src 2>&1 | tail -40; return; }
  ok "binlog shipped to the bucket"

  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr"
    -e "MYSQL_RECOVERY_TARGET_TIME=$t1"
  )
  start_standalone mysql-pitr-restore "${recover_env[@]}"

  wait_until 180 "restore completed and serving" \
    bash -c 'docker exec mysql-pitr-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "restored node never became healthy (restore failed?)"; docker logs mysql-pitr-restore 2>&1 | tail -60; return; }
  ok "restored node completed PITR and is serving"

  docker logs mysql-pitr-restore 2>&1 | grep -q "point-in-time restore completed" \
    && ok "restore log confirms completion" \
    || bad "no restore-completed log line found"
  docker logs mysql-pitr-restore 2>&1 | grep '"message":"point-in-time restore verdict"' | grep '"verdict":"completed"' | grep '"elapsed_seconds"' | grep '"max_attempts":3' | grep -q '"attempt":1' \
    && ok "verdict line says completed, with the elapsed time" \
    || bad "no completed verdict line — the platform has nothing to surface"

  local v1
  v1="$(sql mysql-pitr-restore "SELECT v FROM t.kv WHERE k=1")"
  [ "$v1" = "before-t1" ] \
    && ok "pre-T1 row present after restore" \
    || bad "pre-T1 row missing after restore (got: '$v1')"

  local v2
  v2="$(sql mysql-pitr-restore "SELECT v FROM t.kv WHERE k=2")"
  [ -z "$v2" ] \
    && ok "post-T1 row correctly absent after restore (restored exactly to T1, not past it)" \
    || bad "post-T1 row present after restore (got: '$v2') — restored past the target time"

  # A restore that crashed mid-way must self-heal on the next boot: the
  # datadir holds only derived state, so the wrapper wipes it and re-runs
  # the restore instead of crash-looping. Simulate the crash by pre-seeding
  # a fresh volume with an in-progress marker AND a junk mysql/ schema dir
  # (so the datadir reads as initialized — proving the wipe actually ran,
  # not just the uninitialized-dir path).
  docker rm -f mysql-pitr-crash >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-crash >/dev/null 2>&1
  docker volume create --label "$LABEL" mysql-ha-e2e-vol-mysql-pitr-crash >/dev/null
  docker run --rm -v mysql-ha-e2e-vol-mysql-pitr-crash:/var/lib/mysql --entrypoint sh "$IMAGE" -c \
    'printf "%s" "{\"status\":\"in_progress\",\"target_time\":\"2020-01-01T00:00:00.000Z\",\"updated_at\":\"2020-01-01T00:00:00.000Z\"}" > /var/lib/mysql/.pitr_restore_state.json && mkdir -p /var/lib/mysql/mysql && echo junk > /var/lib/mysql/mysql/ibdata1' \
    || { bad "could not pre-seed the crashed-restore volume"; return; }
  start_standalone mysql-pitr-crash "${recover_env[@]}"

  wait_until 180 "crashed-restore boot self-heals and serves" \
    bash -c 'docker exec mysql-pitr-crash wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "crashed-restore boot never became healthy (should have wiped and retried)"; docker logs mysql-pitr-crash 2>&1 | tail -60; return; }
  docker logs mysql-pitr-crash 2>&1 | grep -q "wiping the partially-restored data directory" \
    && ok "crashed mid-restore boot wiped the partial datadir and retried" \
    || bad "no wipe-and-retry log line on the crashed-restore boot"
  local v3
  v3="$(sql mysql-pitr-crash "SELECT v FROM t.kv WHERE k=1")"
  [ "$v3" = "before-t1" ] \
    && ok "self-healed restore serves the pre-T1 row" \
    || bad "self-healed restore missing the pre-T1 row (got: '$v3')"

  # The fork's root password is ITS OWN. The dump carried the source's
  # mysql.user as of T1, root included; a fork deployed with a different
  # MYSQL_ROOT_PASSWORD — rotated after T1, or minted for the fork — must
  # authenticate with that one, not the source's, or the wrapper is locked
  # out of its own server the moment the grant tables go live.
  local fork_pw="rotated-root-$RANDOM$RANDOM"
  docker rm -f mysql-pitr-rotated >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-rotated >/dev/null 2>&1
  ROOT_PW="$fork_pw" start_standalone mysql-pitr-rotated "${recover_env[@]}"
  wait_until 180 "restore under the fork's own root password completed and serving" \
    bash -c 'docker exec mysql-pitr-rotated wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a fork with its own root password never became healthy — the wrapper cannot authenticate against the restored grant tables"; docker logs mysql-pitr-rotated 2>&1 | tail -40; return; }
  docker logs mysql-pitr-rotated 2>&1 | grep -q "root's password reconciled to MYSQL_ROOT_PASSWORD" \
    && ok "restore reconciled root's password to the fork's MYSQL_ROOT_PASSWORD" \
    || bad "restore never reported reconciling root's password"
  local v4
  v4="$(ROOT_PW="$fork_pw" sql mysql-pitr-rotated "SELECT v FROM t.kv WHERE k=1")"
  [ "$v4" = "before-t1" ] \
    && ok "the fork's own MYSQL_ROOT_PASSWORD authenticates and serves the restored row" \
    || bad "the fork's own root password does not authenticate (got: '$v4')"
  if sql mysql-pitr-rotated "SELECT 1" >/dev/null 2>&1; then
    bad "the SOURCE's root password still authenticates on the fork — the dump's mysql.user won over MYSQL_ROOT_PASSWORD"
  else
    ok "the source's root password no longer authenticates on the fork"
  fi

  docker rm -f mysql-pitr-src mysql-pitr-restore mysql-pitr-crash mysql-pitr-rotated mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-src mysql-ha-e2e-vol-mysql-pitr-restore mysql-ha-e2e-vol-mysql-pitr-crash mysql-ha-e2e-vol-mysql-pitr-rotated mysql-ha-e2e-minio-data >/dev/null 2>&1
}

# Account statements replay against the accounts the full backup carried.
# mysqldump writes the grant tables as plain rows with no FLUSH PRIVILEGES, so
# a restore that replays right after loading them runs every ALTER USER /
# GRANT against the accounts the fork's empty datadir was initialised with.
# An HA password rotation binlogs `ALTER USER 'gr_recovery'@'%' ... RETAIN
# CURRENT PASSWORD` (plus root and the app user), and every HA restore that
# replayed across it failed with ERROR 1396 — the fork never had gr_recovery
# (production e2e, 2026-10-30). This replays the same statement shape on a
# standalone: the accounts exist only in the full, the rotation and its
# DISCARD OLD PASSWORD only in the binlogs, root rotated too, and the fork
# deployed with the rotated root password the way the platform deploys it.
t_pitr_restore_replays_account_statements_on_the_dumped_accounts() {
  log "t_pitr_restore_replays_account_statements_on_the_dumped_accounts (a rotation in the binlogs replays onto the full's accounts)"
  local src=mysql-pitr-acct-src fork=mysql-pitr-acct-fork prefix=e2e-pitr-acct
  docker rm -f "$src" "$fork" mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$src" "mysql-ha-e2e-vol-$fork" mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  start_standalone "$src" \
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET" \
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER" \
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD" \
    -e "BINLOG_ARCHIVE_REGION=us-east-1" \
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000" \
    -e "BINLOG_ARCHIVE_PATH=/$prefix" \
    -e "BINLOG_FULL_BACKUP_INTERVAL_SECONDS=86400" \
    -e "HEALTH_API_PASSWORD=$API_PW"
  wait_standalone_sql_ready "$src" 120 \
    || { bad "PITR source node never became healthy"; return; }
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs '"$src"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs "$src" 2>&1 | tail -40; return; }

  # The accounts exist before the full the restore will load, so they reach
  # the fork only as the dump's mysql.user rows.
  sql "$src" "CREATE USER 'gr_recovery'@'%' IDENTIFIED BY 'acct-old'; CREATE USER 'app_rot'@'%' IDENTIFIED BY 'acct-old'; GRANT SELECT ON *.* TO 'app_rot'@'%'; CREATE DATABASE t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'in-the-full');" \
    || { bad "could not create the accounts on the source"; return; }
  [ "$(http_code "$src" "http://localhost:8080/pitr/full-backup" --post-data="" --header="$(basic_auth_header railway "$API_PW")")" = "202" ] \
    || { bad "the full-backup trigger was not accepted"; return; }
  two_acct_fulls() { [ "$(mc_count_matching "$prefix/" .meta.json)" -ge 2 ]; }
  wait_until 180 "the full carrying the accounts lands" two_acct_fulls \
    || { bad "the second full never landed"; docker logs "$src" 2>&1 | tail -40; return; }
  ok "a full backup carries gr_recovery and app_rot"
  sleep 2

  # The coordinated rotation's two statements, as the HA primary binlogs them.
  local new_root="rotated-root-$RANDOM$RANDOM"
  sql "$src" "ALTER USER 'app_rot'@'%' IDENTIFIED BY 'acct-new' RETAIN CURRENT PASSWORD, 'gr_recovery'@'%' IDENTIFIED BY 'acct-new' RETAIN CURRENT PASSWORD, 'root'@'%' IDENTIFIED BY '$new_root' RETAIN CURRENT PASSWORD, 'root'@'localhost' IDENTIFIED BY '$new_root' RETAIN CURRENT PASSWORD;" \
    || { bad "the rotation's ALTER USER failed on the source"; return; }
  ROOT_PW="$new_root" sql "$src" "ALTER USER 'app_rot'@'%' DISCARD OLD PASSWORD, 'gr_recovery'@'%' DISCARD OLD PASSWORD, 'root'@'%' DISCARD OLD PASSWORD, 'root'@'localhost' DISCARD OLD PASSWORD; INSERT INTO t.kv VALUES (2,'after-the-rotation');" \
    || { bad "the rotation's DISCARD OLD PASSWORD failed on the source"; return; }
  local uploads
  uploads="$(docker logs "$src" 2>&1 | grep -c "binlog uploaded")"
  sleep 2
  local target
  target="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  sleep 2
  ROOT_PW="$new_root" sql "$src" "FLUSH BINARY LOGS;"
  wait_until 60 "the rotation's binlog shipped" \
    bash -c '[ "$(docker logs '"$src"' 2>&1 | grep -c "binlog uploaded")" -gt '"$uploads"' ]' \
    || { bad "the rotation's binlog was never shipped"; docker logs "$src" 2>&1 | tail -40; return; }
  ok "the rotation is in the shipped binlogs, after the full"

  ROOT_PW="$new_root" start_standalone "$fork" \
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET" \
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER" \
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD" \
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1" \
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000" \
    -e "BINLOG_RECOVER_FROM_PATH=/$prefix" \
    -e "MYSQL_RECOVERY_TARGET_TIME=$target"
  if ! wait_until 180 "restore across the rotation completed and serving" \
    bash -c 'docker exec '"$fork"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null'; then
    bad "the restore across the rotation never served: $(docker logs "$fork" 2>&1 | grep -o 'ERROR 1396[^"]*' | head -1)"
    docker logs "$fork" 2>&1 | tail -40
    return
  fi
  docker logs "$fork" 2>&1 | grep -q "ERROR 1396" \
    && bad "the replay hit ERROR 1396 on an account the full carried" \
    || ok "the rotation's ALTER USER replayed onto the full's accounts"
  [ "$(ROOT_PW="$new_root" sql "$fork" "SELECT v FROM t.kv WHERE k=2")" = "after-the-rotation" ] \
    && ok "the write after the rotation is restored" \
    || bad "the write after the rotation is missing on the fork"
  docker exec "$fork" mysql -h 127.0.0.1 -uapp_rot -pacct-new --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=1" 2>/dev/null | grep -q "in-the-full" \
    && ok "app_rot authenticates with the rotated password and keeps its grant" \
    || bad "app_rot does not authenticate with the rotated password on the fork"
  docker exec "$fork" mysql -h 127.0.0.1 -uapp_rot -pacct-old -e "SELECT 1" >/dev/null 2>&1 \
    && bad "app_rot still takes the discarded password on the fork" \
    || ok "the discarded password is refused on the fork, as on the source"

  docker rm -f "$src" "$fork" mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$src" "mysql-ha-e2e-vol-$fork" mysql-ha-e2e-minio-data >/dev/null 2>&1
}

# Retention: the archive must be expired on its horizon WITHOUT ever becoming
# unrestorable. Both halves matter, because deleting too much is irreversible.
#
# A horizon is measured in days, so nothing this run creates could age past
# it — the forged objects below stand in for an archive that has been running
# for weeks. RAILWAY_TEST_RETENTION_MIN_OBJECT_AGE_SECONDS=0 is needed for the
# same reason on the other axis: S3 stamps LastModified on write, so every
# forged object looks brand new and production's hour-long age floor would
# spare all of them.
# The platform offers the oldest restorable point straight off the oldest
# full's object NAME (`full/<RFC3339>.sql.gz`, millisecond precision) and pins
# the fork's target there when the earliest point is asked for. Every meta
# the archiver wrote before it floored `taken_at` carries the same instant at
# nanosecond precision — microseconds AFTER the name — and restore's strict
# `taken_at <= target` found no full "at or before" a target that IS the
# full: the fork crash-looped on `no full backup found at or before target
# time` (production, 2026-09-10). The scenario forges that pre-fix meta on a
# real archive and restores to the instant the name carries.
t_pitr_restore_reaches_the_fulls_named_instant() {
  log "t_pitr_restore_reaches_the_fulls_named_instant"
  docker rm -f mysql-pitr-named-src mysql-pitr-named-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-named-src mysql-ha-e2e-vol-mysql-pitr-named-restore mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }

  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-named"
  )
  start_standalone mysql-pitr-named-src "${archive_env[@]}"
  wait_standalone_sql_ready mysql-pitr-named-src 120 \
    || { bad "PITR source node never became healthy"; return; }
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-named-src 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs mysql-pitr-named-src 2>&1 | tail -40; return; }

  # What the platform reads: the full's name, and the instant it carries.
  local dump_key named_at meta_key
  dump_key="$(mc_find_keys e2e-pitr-named/ | grep '/full/.*\.sql\.gz$' | head -1)"
  [ -n "$dump_key" ] || { bad "no full-backup dump object under the archive root"; return; }
  named_at="${dump_key##*/}"; named_at="${named_at%.sql.gz}"
  meta_key="${dump_key%.sql.gz}.meta.json"
  log "the full's name carries $named_at"

  # The meta every archiver wrote before this fix: the same instant, with its
  # nanoseconds — 480 µs past the name here.
  local meta legacy_meta
  meta="$(mc_cat_key "$meta_key")" || { bad "could not read the full's meta.json"; return; }
  printf '%s' "$meta" | grep -q "\"taken_at\": *\"$named_at\"" \
    && ok "the meta records taken_at as exactly the instant the name carries" \
    || bad "the meta's taken_at differs from the name (meta: $(printf '%s' "$meta" | grep taken_at | tr -d ' '); name: $named_at)"
  legacy_meta="$(printf '%s' "$meta" \
    | sed -E 's/("taken_at": *"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})Z"/\1.000Z"/' \
    | sed -E 's/("taken_at": *"[^"]*\.[0-9]{3})Z"/\1480Z"/')"
  printf '%s' "$legacy_meta" | grep -q '480Z"' \
    || { bad "could not forge a sub-millisecond taken_at in the meta (had: $(printf '%s' "$meta" | grep taken_at | tr -d ' '))"; return; }
  mc_put_key "$meta_key" "$legacy_meta" || { bad "could not write the pre-fix meta back into the archive"; return; }
  ok "the full's meta now records taken_at with nanoseconds, past its own name (as every pre-fix meta does)"

  # Written after the full: must not be served by a restore to the full's
  # instant. Rotated and shipped so the fork has a binlog it must stop short of.
  sql mysql-pitr-named-src "CREATE DATABASE after_full; CREATE TABLE after_full.kv (k INT PRIMARY KEY); INSERT INTO after_full.kv VALUES (1);"
  sql mysql-pitr-named-src "FLUSH BINARY LOGS;"
  wait_until 60 "binlog shipped" \
    bash -c 'docker logs mysql-pitr-named-src 2>&1 | grep -q "binlog uploaded"' \
    || { bad "binlog was never shipped to the bucket"; docker logs mysql-pitr-named-src 2>&1 | tail -40; return; }

  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-named"
    -e "MYSQL_RECOVERY_TARGET_TIME=$named_at"
  )
  start_standalone mysql-pitr-named-restore "${recover_env[@]}"
  wait_until 180 "restore to the full's named instant completed and serving" \
    bash -c 'docker exec mysql-pitr-named-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a target pinned on the full's own name was not restorable"; docker logs mysql-pitr-named-restore 2>&1 | tail -40; return; }
  node_logged mysql-pitr-named-restore "selected full backup for restore" \
    && ok "the full qualified for the instant its name carries" \
    || bad "the restore never selected the full whose name it was pinned on"
  docker logs mysql-pitr-named-restore 2>&1 | grep '"message":"point-in-time restore verdict"' | grep -q '"verdict":"completed"' \
    && ok "verdict line says completed" \
    || bad "no completed verdict line for a restore to the full's named instant"
  local n
  n="$(sql mysql-pitr-named-restore "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='after_full'")"
  [ "$n" = "0" ] \
    && ok "nothing written after the full is served: the restore stopped at the instant the name carries" \
    || bad "the restore served data written after the full (after_full schemata count: '$n')"
}

t_pitr_restore_replays_a_large_single_statement() {
  log "t_pitr_restore_replays_a_large_single_statement (one 64 MiB INSERT must replay through mysqlbinlog | mysql)"
  # 2026-09-09, prod, 5 GB loaded in 64 MiB statements: the dump-path restore
  # completed in 570 s; the replay-path restore died in a loop, ~100 s into
  # each attempt, with nothing but "Error: replaying binlogs". Every restore
  # whose target sits far from the newest full replays the day's binlog, so a
  # customer's bulk insert is exactly what this must survive. One statement
  # of the platform's size, replayed from an empty full.
  docker rm -f mysql-pitr-big-src mysql-pitr-big-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-big-src mysql-ha-e2e-vol-mysql-pitr-big-restore mysql-ha-e2e-minio-data >/dev/null 2>&1
  start_minio || { bad "minio never became healthy"; return; }
  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-big"
  )
  start_standalone mysql-pitr-big-src "${archive_env[@]}"
  wait_standalone_sql_ready mysql-pitr-big-src 120 \
    || { bad "PITR source node never became healthy"; return; }
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-big-src 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs mysql-pitr-big-src 2>&1 | tail -40; return; }
  ok "source archiving; the full backup is empty, so the restore below is all replay"

  # 16384 rows x 4 KiB in ONE statement = 64 MiB, the platform load's shape.
  sql mysql-pitr-big-src "SET SESSION cte_max_recursion_depth = 20000; CREATE DATABASE IF NOT EXISTS t; CREATE TABLE t.big (id INT AUTO_INCREMENT PRIMARY KEY, payload VARBINARY(4096) NOT NULL); INSERT INTO t.big (payload) WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n WHERE i < 16384) SELECT CONCAT(RANDOM_BYTES(1024), RANDOM_BYTES(1024), RANDOM_BYTES(1024), RANDOM_BYTES(1024)) FROM n;" \
    || { bad "the 64 MiB single-statement load failed on the source"; return; }
  local src_count
  src_count="$(sql mysql-pitr-big-src "SELECT COUNT(*) FROM t.big")"
  [ "$src_count" = "16384" ] || { bad "source holds $src_count rows, expected 16384"; return; }
  ok "source holds 16384 x 4 KiB rows written by one statement"
  sleep 2
  local t_big
  t_big="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  sleep 2
  sql mysql-pitr-big-src "FLUSH BINARY LOGS;"
  wait_until 120 "the load's binlogs shipped" \
    bash -c 'docker logs mysql-pitr-big-src 2>&1 | grep -c "\"message\":\"binlog uploaded\"" | awk "{exit !(\$1 >= 2)}"' \
    || { bad "the load's binlogs were never shipped"; docker logs mysql-pitr-big-src 2>&1 | tail -30; return; }
  ok "binlogs carrying the 64 MiB statement shipped"

  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-big"
    -e "MYSQL_RECOVERY_TARGET_TIME=$t_big"
  )
  start_standalone mysql-pitr-big-restore "${recover_env[@]}"
  wait_until 300 "restore of the 64 MiB statement completed and serving" \
    bash -c 'docker exec mysql-pitr-big-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "restore never served — the large statement did not replay"; docker logs mysql-pitr-big-restore 2>&1 | grep -E "verdict|Caused by|exited with|packet|ERROR|Error" | tail -12; return; }
  docker logs mysql-pitr-big-restore 2>&1 | grep '"message":"point-in-time restore verdict"' | grep -q '"verdict":"completed"' \
    && ok "verdict: completed" \
    || bad "no completed verdict line"
  local got
  got="$(sql mysql-pitr-big-restore "SELECT COUNT(*) FROM t.big")"
  [ "$got" = "16384" ] \
    && ok "all 16384 rows of the single 64 MiB statement replayed" \
    || bad "restored table holds $got rows, expected 16384 — the large statement did not replay whole"
  local src_fp restored_fp
  src_fp="$(sql mysql-pitr-big-src "SELECT BIT_XOR(CRC32(payload)) FROM t.big")"
  restored_fp="$(sql mysql-pitr-big-restore "SELECT BIT_XOR(CRC32(payload)) FROM t.big")"
  [ -n "$src_fp" ] && [ "$src_fp" = "$restored_fp" ] \
    && ok "payload fingerprint matches the source ($src_fp)" \
    || bad "payload fingerprint differs: source $src_fp, restored $restored_fp"
  docker rm -f mysql-pitr-big-src mysql-pitr-big-restore >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-big-src mysql-ha-e2e-vol-mysql-pitr-big-restore >/dev/null 2>&1
}

t_pitr_restore_survives_a_stalled_full_import() {
  log "t_pitr_restore_survives_a_stalled_full_import (the full's import pauses for 60 s mid-load)"
  # A full streamed from the bucket straight into mysql broke whenever the
  # import stopped reading for ~30 s: mysql got the cut-off statement and the
  # restore failed with a 1064 that named neither the bucket nor gunzip. The
  # mysql client is SIGSTOPped mid-load here; the restore must still complete.
  local src=mysql-pitr-stall-src dst=mysql-pitr-stall-restore
  docker rm -f "$src" "$dst" mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$src" "mysql-ha-e2e-vol-$dst" mysql-ha-e2e-minio-data >/dev/null 2>&1
  start_minio || { bad "minio never became healthy"; return; }
  start_standalone "$src" \
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET" \
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER" \
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD" \
    -e "BINLOG_ARCHIVE_REGION=us-east-1" \
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000" \
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-stall" \
    -e "BINLOG_FULL_BACKUP_INTERVAL_SECONDS=86400" \
    -e "HEALTH_API_PASSWORD=$API_PW"
  wait_standalone_sql_ready "$src" 120 || { bad "PITR source node never became healthy"; return; }
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs '"$src"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs "$src" 2>&1 | tail -40; return; }

  # 256 MiB of incompressible rows, so the import outlasts the moment it is caught.
  sql "$src" "CREATE DATABASE t; CREATE TABLE t.big (id INT AUTO_INCREMENT PRIMARY KEY, payload VARBINARY(4096) NOT NULL);" \
    || { bad "could not create the table"; return; }
  local i
  for i in $(seq 1 8); do
    sql "$src" "SET SESSION cte_max_recursion_depth = 20000; INSERT INTO t.big (payload) WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n WHERE i < 8192) SELECT CONCAT(RANDOM_BYTES(1024), RANDOM_BYTES(1024), RANDOM_BYTES(1024), RANDOM_BYTES(1024)) FROM n;" \
      || { bad "load batch $i failed on the source"; return; }
  done
  local src_fp
  src_fp="$(sql "$src" "SELECT CONCAT(COUNT(*), ':', BIT_XOR(CRC32(payload))) FROM t.big")"
  [ "$(http_code "$src" http://localhost:8080/pitr/full-backup --post-data="" --header="$(basic_auth_header railway "$API_PW")")" = "202" ] \
    || { bad "the full-backup trigger was not accepted"; return; }
  wait_until 300 "the full carrying the rows completed" \
    bash -c 'docker logs '"$src"' 2>&1 | grep -q "triggered full backup completed"' \
    || { bad "the triggered full never completed"; docker logs "$src" 2>&1 | tail -40; return; }
  local dump_key named_at
  dump_key="$(mc_find_keys e2e-pitr-stall/ | grep '/full/.*\.sql\.gz$' | sort | tail -1)"
  named_at="${dump_key##*/}"; named_at="${named_at%.sql.gz}"
  ok "source holds $src_fp, captured by the full named $named_at"

  start_standalone "$dst" \
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET" \
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER" \
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD" \
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1" \
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000" \
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-stall" \
    -e "MYSQL_RECOVERY_TARGET_TIME=$named_at"
  # The import's client is the only `mysql --socket=... --max-allowed-packet=...`.
  local pid="" k
  for k in $(seq 1 600); do
    pid="$(docker exec "$dst" sh -c 'for p in /proc/[0-9]*; do c=$(tr "\0" " " < $p/cmdline 2>/dev/null); case "$c" in mysql\ --socket*max-allowed-packet*) echo ${p#/proc/};; esac; done' 2>/dev/null | head -1)"
    [ -n "$pid" ] && break
    sleep 0.2
  done
  [ -n "$pid" ] || { bad "never caught the full's import running"; docker logs "$dst" 2>&1 | tail -30; return; }
  docker exec "$dst" sh -c "kill -STOP $pid" || { bad "could not stop the import's client"; return; }
  [ "$(docker exec "$dst" sh -c "cut -d' ' -f3 /proc/$pid/stat")" = "T" ] \
    || { bad "the import's client did not stop"; return; }
  sleep 60
  docker exec "$dst" sh -c "kill -CONT $pid"
  ok "the full's import was paused for 60 s"

  wait_until 600 "a restore verdict" \
    bash -c 'docker logs '"$dst"' 2>&1 | grep -q "point-in-time restore verdict"' \
    || { bad "no restore verdict"; docker logs "$dst" 2>&1 | tail -30; return; }
  docker logs "$dst" 2>&1 | grep '"message":"point-in-time restore verdict"' | head -1 | grep -q '"verdict":"completed"' \
    && ok "the first attempt completed despite the pause" \
    || { bad "the paused import failed the restore: $(docker logs "$dst" 2>&1 | grep '"message":"point-in-time restore verdict"' | head -1 | grep -oE '"reason":"[^"]{0,160}')"; return; }
  # The verdict is logged after the restore-phase server has shut down and
  # before the serving one is up: wait for that one before reading the rows.
  wait_standalone_sql_ready "$dst" 180 \
    || { bad "the restored node never served SQL after the verdict"; docker logs "$dst" 2>&1 | tail -30; return; }
  local got
  got="$(sql "$dst" "SELECT CONCAT(COUNT(*), ':', BIT_XOR(CRC32(payload))) FROM t.big")"
  [ "$got" = "$src_fp" ] \
    && ok "restored rows match the source ($got)" \
    || bad "restored $got, source $src_fp"

  # The staged dump shares the volume with the data it loads. A volume whose
  # free space is smaller than the dump is refused by name before the
  # download starts, never run out of space partway through it. 340 MiB of
  # tmpfs holds a fresh datadir (about 210 MiB) and leaves about 130 MiB, half
  # of what the 256 MiB dump needs.
  local small=mysql-pitr-stall-small
  docker rm -f "$small" >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$small" >/dev/null 2>&1
  docker volume create --label "$LABEL" --driver local \
    --opt type=tmpfs --opt device=tmpfs --opt o=size=340m \
    "mysql-ha-e2e-vol-$small" >/dev/null \
    || { bad "could not create the size-capped volume"; return; }
  start_standalone "$small" \
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET" \
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER" \
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD" \
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1" \
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000" \
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-stall" \
    -e "MYSQL_RECOVERY_TARGET_TIME=$named_at"
  wait_until 180 "a restore verdict on the too-small volume" \
    bash -c 'docker logs '"$small"' 2>&1 | grep -q "point-in-time restore verdict"' \
    || { bad "no restore verdict on the too-small volume"; docker logs "$small" 2>&1 | tail -30; return; }
  local small_verdict
  small_verdict="$(docker logs "$small" 2>&1 | grep '"message":"point-in-time restore verdict"' | head -1)"
  printf '%s' "$small_verdict" | grep '"verdict":"refused"' | grep -q '"kind":"volume-too-small"' \
    && ok "a volume with less free space than the dump is refused as volume-too-small" \
    || bad "the too-small volume was not refused by name: $(printf '%s' "$small_verdict" | grep -oE '"(verdict|kind|reason)":"[^"]{0,200}' | tr '\n' ' ')"
  printf '%s' "$small_verdict" | grep -q "${dump_key##*/}" \
    && ok "the refusal names the full backup and the sizes" \
    || bad "the refusal does not name the full backup: $(printf '%s' "$small_verdict" | grep -oE '"reason":"[^"]{0,200}')"
  node_logged "$small" "No space left on device" \
    && bad "the too-small volume ran out of space instead of being refused up front" \
    || ok "nothing ran the volume out of space"
  docker rm -f "$src" "$dst" "$small" >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$src" "mysql-ha-e2e-vol-$dst" "mysql-ha-e2e-vol-$small" >/dev/null 2>&1
}

t_pitr_restore_never_serves_the_half_loaded_database() {
  log "t_pitr_restore_never_serves_the_half_loaded_database (the restore-phase server must refuse TCP until replay is done)"
  # Regression for a silent, customer-visible data-loss LOOK-ALIKE.
  #
  # The restore phase boots a mysqld so docker-entrypoint can initialise the
  # datadir, then loads the dump and replays binlogs into it over the unix
  # socket. Until that finishes the database holds NONE of the customer's
  # data — it is a fresh, empty `railway` schema. If that server is reachable
  # on 3306, a client that connects during the restore is served an empty
  # database and cannot tell it apart from a completed restore of an empty
  # source.
  #
  # It was reachable, on every restore. The wrapper tried to close the port
  # with `SET GLOBAL skip_networking = ON` AFTER the server was already
  # accepting connections, but that variable is READ-ONLY at runtime on the
  # 8.4 series this image bundles: the statement errored every time, the
  # caller only warned, and the port stayed open for the whole restore.
  # Measured in production 2026-09-09: the fork logged
  # "ready for connections ... Bind-address: '::'" at 02:07:39 and
  # "starting point-in-time restore" at 02:10:34 — three minutes of an empty
  # database answering queries before the restore even began.
  #
  # The fix is `--bind-address=127.0.0.1` on the restore-phase spawn argv.
  # NOT `--skip-networking`: that variable is the wrapper's identity marker
  # for docker-entrypoint's init-phase temp server (`is_init_temp_server`),
  # and a real server carrying it is indistinguishable from the temp instance
  # forever — the restore then deadlocks in `wait_for_ready_or_exit`. Binding
  # to loopback leaves the marker alone and still leaves nothing to dial.
  #
  # This proves both halves: the port must REFUSE while the restore runs, and
  # must serve the restored data after.
  docker rm -f mysql-pitr-window-src mysql-pitr-window-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-window-src mysql-ha-e2e-vol-mysql-pitr-window-restore mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }

  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-window"
  )
  start_standalone mysql-pitr-window-src "${archive_env[@]}"

  wait_standalone_sql_ready mysql-pitr-window-src 120 \
    || { bad "PITR source node never became healthy"; return; }
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-window-src 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; return; }

  sql mysql-pitr-window-src "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'restored-row');"
  sleep 2
  local t1
  t1="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  sleep 2
  sql mysql-pitr-window-src "FLUSH BINARY LOGS;"
  wait_until 60 "binlog shipped" \
    bash -c 'docker logs mysql-pitr-window-src 2>&1 | grep -q "binlog uploaded"' \
    || { bad "binlog was never shipped"; return; }
  ok "source archived with one row before T1"

  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-window"
    -e "MYSQL_RECOVERY_TARGET_TIME=$t1"
  )
  start_standalone mysql-pitr-window-restore "${recover_env[@]}"

  # `--entrypoint mysql`: the image's ENTRYPOINT is mysql-wrapper, so a bare
  # `docker run $IMAGE mysql …` runs the WRAPPER, which logs a line and exits
  # non-zero for want of its environment. Without the override the probe below
  # read that exit as "refused" on every attempt — a pass that proved nothing —
  # and the post-completion read returned the wrapper's log line instead of a
  # row. Both happened on the first CI run of this scenario.
  # Dial 3306 from ANOTHER container, over the network, exactly as a customer
  # would through the platform's TCP proxy — never over the restoring node's
  # own unix socket, which the restore legitimately uses throughout.
  #
  # Poll from the moment the container exists until the restore reports
  # completion. Every probe that CONNECTS before completion is the bug: at
  # that point the datadir holds an empty database.
  local served_early=0 probes=0 connected=0
  local deadline=$(( $(date +%s) + 240 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if docker logs mysql-pitr-window-restore 2>&1 | grep -q "point-in-time restore completed"; then
      break
    fi
    probes=$(( probes + 1 ))
    # The X Plugin's port is the same contract on a different socket: a
    # restore-phase server that refuses 3306 but answers 33060 serves the
    # half-loaded database to X protocol clients. A TCP connect is enough to
    # tell — the port is either bound or it is not.
    if docker run --rm --network "$NET" --entrypoint bash "$IMAGE" \
        -c 'exec 3<>/dev/tcp/mysql-pitr-window-restore/33060' >/dev/null 2>&1; then
      connected=$(( connected + 1 ))
      served_early=1
      log "  mid-restore TCP connect to 33060 (X Plugin) SUCCEEDED"
      break
    fi
    if docker run --rm --network "$NET" --entrypoint mysql "$IMAGE" \
        -h mysql-pitr-window-restore -P 3306 -uroot -p"$ROOT_PW" \
        --connect-timeout=3 --batch --skip-column-names \
        -e "SELECT 1" >/dev/null 2>&1; then
      connected=$(( connected + 1 ))
      served_early=1
      # Capture WHAT it served, so the failure names the shape of the bug
      # rather than just its existence.
      local rows
      rows="$(docker run --rm --network "$NET" --entrypoint mysql "$IMAGE" \
        -h mysql-pitr-window-restore -P 3306 -uroot -p"$ROOT_PW" \
        --connect-timeout=3 --batch --skip-column-names \
        -e "SELECT COUNT(*) FROM t.kv" 2>&1 | tail -1)"
      log "  mid-restore connection SUCCEEDED; t.kv reported: $rows"
      break
    fi
    sleep 2
  done

  if [ "$served_early" -eq 1 ]; then
    bad "the restore-phase mysqld accepted a TCP connection before the restore completed ($connected of $probes probes) — a client dialing a restoring fork is served a database that is empty or partially loaded, and cannot tell that apart from a finished restore"
    docker logs mysql-pitr-window-restore 2>&1 | tail -40
    return
  fi
  ok "ports 3306 and 33060 stayed closed for all $probes probes while the restore ran"

  wait_until 240 "restore completed and serving" \
    bash -c 'docker exec mysql-pitr-window-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "restored node never became healthy"; docker logs mysql-pitr-window-restore 2>&1 | tail -60; return; }

  # And the other half of the contract: once the restore IS done, the port
  # opens and serves the restored data. A fix that simply never opened the
  # port would pass the check above and break the product.
  local v
  v="$(docker run --rm --network "$NET" --entrypoint mysql "$IMAGE" \
    -h mysql-pitr-window-restore -P 3306 -uroot -p"$ROOT_PW" \
    --connect-timeout=10 --batch --skip-column-names \
    -e "SELECT v FROM t.kv WHERE k=1" 2>/dev/null)"
  [ "$v" = "restored-row" ] \
    && ok "after completion the port serves the RESTORED data (t.kv k=1 = $v)" \
    || bad "after completion the restored node did not serve the restored row over TCP (got: '$v')"
}

t_pitr_retention_expires_the_archive_without_breaking_restore() {
  log "t_pitr_retention_expires_the_archive_without_breaking_restore"
  docker rm -f mysql-pitr-retain mysql-pitr-retain-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-retain mysql-ha-e2e-vol-mysql-pitr-retain-restore mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }

  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr"
    -e "BINLOG_RETENTION_DAYS=1"
    -e "RAILWAY_TEST_RETENTION_MIN_OBJECT_AGE_SECONDS=0"
  )
  start_standalone mysql-pitr-retain "${archive_env[@]}"

  wait_until 120 "retention source node healthy" \
    bash -c 'docker exec mysql-pitr-retain wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "retention source node never became healthy"; return; }

  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-retain 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs mysql-pitr-retain 2>&1 | tail -40; return; }
  ok "archiving live with a 1-day horizon"

  sql mysql-pitr-retain "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'keeper');"
  sleep 2
  local t1
  t1="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  sleep 2
  sql mysql-pitr-retain "INSERT INTO t.kv VALUES (2,'after-t1');"
  sql mysql-pitr-retain "FLUSH BINARY LOGS;"
  wait_until 60 "binlog shipped" \
    bash -c 'docker logs mysql-pitr-retain 2>&1 | grep -q "binlog uploaded"' \
    || { bad "binlog was never shipped"; docker logs mysql-pitr-retain 2>&1 | tail -40; return; }

  local live_uuid
  live_uuid="$(sql mysql-pitr-retain 'SELECT @@server_uuid')"
  [ -n "$live_uuid" ] || { bad "could not read the live server_uuid"; return; }
  log "live lineage = server-$live_uuid"

  # Before judging anything by what is or is not in the bucket, prove the
  # retention loop is actually armed. Without this the whole scenario can pass
  # or fail for reasons that have nothing to do with the code under test.
  docker logs mysql-pitr-retain 2>&1 | grep -q "PITR archive retention enabled" \
    && ok "retention loop is armed" \
    || { bad "retention never armed — BINLOG_RETENTION_DAYS did not reach the archiver"; docker logs mysql-pitr-retain 2>&1 | grep -i retention | tail -20; return; }

  local real_before
  real_before="$(mc_count "e2e-pitr/server-$live_uuid/")" \
    || { bad "could not list the live lineage; refusing to judge retention on an unreadable bucket"; return; }
  [ "$real_before" -gt 0 ] \
    || { bad "the live lineage archived nothing; refusing to test retention on an empty archive"; return; }
  log "live lineage holds $real_before real object(s) pre-forge"

  local ancient="2020-01-01T00:00:00.000Z"
  local dead_uuid="e2e-dead-lineage-0000-0000-00000001"

  # (a) a whole DEAD lineage, entirely ancient -> must retire completely
  mc_put_key "e2e-pitr/server-$dead_uuid/full/$ancient.sql.gz" "forged-dump"
  mc_put_key "e2e-pitr/server-$dead_uuid/full/$ancient.meta.json" \
    "{\"taken_at\":\"$ancient\",\"binlog_file\":\"binlog.000001\",\"binlog_pos\":4,\"server_uuid\":\"$dead_uuid\",\"mysql_version\":\"8.4.0\"}"
  mc_put_key "e2e-pitr/server-$dead_uuid/binlog/binlog.000001" "forged-binlog"

  # (b) an ancient full INSIDE the live lineage
  mc_put_key "e2e-pitr/server-$live_uuid/full/$ancient.sql.gz" "forged-stale-dump"
  mc_put_key "e2e-pitr/server-$live_uuid/full/$ancient.meta.json" \
    "{\"taken_at\":\"$ancient\",\"binlog_file\":\"binlog.000001\",\"binlog_pos\":4,\"server_uuid\":\"$live_uuid\",\"mysql_version\":\"8.4.0\"}"

  # Prove the forge actually landed — otherwise a later "it is gone" reads as
  # success when nothing was ever there.
  local forged_dead
  forged_dead="$(mc_count "e2e-pitr/server-$dead_uuid/")" \
    || { bad "could not list the forged dead lineage"; return; }
  [ "$forged_dead" = "3" ] \
    && ok "forged a dead lineage (3 objects) and an ancient full inside the live lineage" \
    || { bad "the forge did not land as expected (dead lineage has $forged_dead objects, want 3)"; return; }

  # The archiver delays its first sweep on purpose (a boot storm must not have
  # every container listing and deleting at once), so restart to re-arm it.
  docker restart mysql-pitr-retain >/dev/null 2>&1
  wait_until 180 "node back up after restart" \
    bash -c 'docker exec mysql-pitr-retain wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "node never came back after restart"; docker logs mysql-pitr-retain 2>&1 | tail -40; return; }

  wait_until 600 "retention swept the dead lineage" \
    prefix_is_empty "e2e-pitr/server-$dead_uuid/" \
    || { bad "the forged dead lineage was never retired"; docker logs mysql-pitr-retain 2>&1 | grep -i "retention" | tail -30; return; }
  ok "dead lineage retired whole"

  # Phase 1 — the floor BINDS. The live lineage holds one real full plus the
  # forged ancient one, so MIN_ACTIVE_FULLS_KEPT (2) legitimately protects the
  # ancient one even though it is far outside the horizon: expiring it would
  # leave a single full, which is exactly what the floor exists to prevent.
  local stale_left
  stale_left="$(mc_count_matching "e2e-pitr/server-$live_uuid/full/" "$ancient")" \
    || { bad "could not list the live lineage's fulls"; return; }
  [ "$stale_left" != "0" ] \
    && ok "the count floor protected the ancient full while it was one of only two" \
    || bad "the ancient full expired while the live lineage had only two fulls — MIN_ACTIVE_FULLS_KEPT did not hold"

  # Phase 2 — the floor is SATISFIED, so the horizon governs. Forge a second
  # RECENT full rather than waiting for the archiver's own schedule, which
  # would make phase 1 a race. Its coordinate is binlog.000001 deliberately,
  # so the floor stays at the bottom and no real binlog becomes expirable —
  # this phase is about full expiry only. Also forge one full older than the
  # ancient one: the ancient one is the boundary now (see below), so the
  # oldest one is what the horizon must expire — the delete path still gets
  # its proof on the live lineage with the floor satisfied.
  local recent
  recent="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  mc_put_key "e2e-pitr/server-$live_uuid/full/$recent.sql.gz" "forged-recent-dump"
  mc_put_key "e2e-pitr/server-$live_uuid/full/$recent.meta.json" \
    "{\"taken_at\":\"$recent\",\"binlog_file\":\"binlog.000001\",\"binlog_pos\":4,\"server_uuid\":\"$live_uuid\",\"mysql_version\":\"8.4.0\"}"
  local oldest="2019-01-01T00:00:00.000Z"
  mc_put_key "e2e-pitr/server-$live_uuid/full/$oldest.sql.gz" "forged-oldest-dump"
  mc_put_key "e2e-pitr/server-$live_uuid/full/$oldest.meta.json" \
    "{\"taken_at\":\"$oldest\",\"binlog_file\":\"binlog.000001\",\"binlog_pos\":4,\"server_uuid\":\"$live_uuid\",\"mysql_version\":\"8.4.0\"}"
  ok "forged a second recent full plus an oldest one; the count floor is now satisfied by recent fulls alone"

  docker restart mysql-pitr-retain >/dev/null 2>&1
  wait_until 180 "node back up for the second sweep" \
    bash -c 'docker exec mysql-pitr-retain wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "node never came back for the second sweep"; return; }

  oldest_full_gone() { local n; n="$(mc_count_matching "e2e-pitr/server-$live_uuid/full/" "$oldest")" || return 1; [ "$n" = "0" ]; }
  wait_until 600 "retention expired the oldest full" oldest_full_gone \
    || { bad "the oldest full survived even once two recent fulls satisfied the floor"; docker logs mysql-pitr-retain 2>&1 | grep -i "retention" | tail -30; return; }
  ok "oldest full expired once the floor was satisfied by recent fulls"

  # The ancient full must now SURVIVE: it is the boundary — the newest full
  # at-or-before every target between the cutoff (the horizon is 1 day, the
  # real fulls are minutes old) and the initial real full. Expiring it would
  # strand that entire sliver of the promised window with no base to restore
  # from, which is exactly the regression this pins.
  local boundary_left
  boundary_left="$(mc_count_matching "e2e-pitr/server-$live_uuid/full/" "$ancient")" \
    || { bad "could not list the live lineage's fulls after the sweep"; return; }
  [ "$boundary_left" != "0" ] \
    && ok "the boundary full survived — the window's earliest sliver keeps its restore base" \
    || bad "the boundary full expired — every target older than the newest in-horizon full lost its only base"

  # The retained full must still be there. Note this is deliberately not
  # "every object that existed pre-forge still exists": expiring real binlogs
  # BELOW the retained floor's coordinate is the feature, not a defect (the
  # dump covers them). What must never vanish is a complete full plus the
  # chain from its coordinate forward — which the restore below really proves.
  local full_metas
  full_metas="$(mc_count_matching "e2e-pitr/server-$live_uuid/full/" "meta.json")" \
    || { bad "could not list the live lineage's fulls after the sweep"; return; }
  [ "$full_metas" != "0" ] \
    && ok "the live lineage still holds a complete full after two sweeps ($full_metas)" \
    || bad "retention left the live lineage with no full backup at all"

  # The assertion that actually matters: still restorable afterwards. A sweep
  # that quietly broke the binlog chain passes everything above and fails here.
  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr"
    -e "MYSQL_RECOVERY_TARGET_TIME=$t1"
  )
  start_standalone mysql-pitr-retain-restore "${recover_env[@]}"
  wait_until 180 "post-retention restore completed and serving" \
    bash -c 'docker exec mysql-pitr-retain-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "post-retention restore never became healthy — retention broke the archive"; docker logs mysql-pitr-retain-restore 2>&1 | tail -60; return; }

  local v1 v2
  v1="$(sql mysql-pitr-retain-restore "SELECT v FROM t.kv WHERE k=1")"
  v2="$(sql mysql-pitr-retain-restore "SELECT v FROM t.kv WHERE k=2")"
  [ "$v1" = "keeper" ] \
    && ok "archive still restorable after retention ran (pre-T1 row present)" \
    || bad "post-retention restore lost the pre-T1 row (got: '$v1') — retention broke the chain"
  [ -z "$v2" ] \
    && ok "post-retention restore still stops exactly at the target" \
    || bad "post-T1 row present after restore (got: '$v2')"

  docker rm -f mysql-pitr-retain mysql-pitr-retain-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-retain mysql-ha-e2e-vol-mysql-pitr-retain-restore mysql-ha-e2e-minio-data >/dev/null 2>&1
}

# ADVERSARIAL (expected RED): the two scenarios below prove known,
# confirmed-but-not-yet-fixed gaps in the PITR path. They are intentionally
# NOT expected to pass — they document the defect precisely enough that
# fixing it means making them go green, not deleting or loosening them.

t_pitr_restore_silently_stops_short_of_target() {
  log "t_pitr_restore_silently_stops_short_of_target (a lineage gap must fail the restore loudly, never replay short)"
  # Regression for the silent-stop-short bug: pitr.rs's binlogs_to_replay
  # used to silently truncate at the FIRST sequence-number gap in the
  # lineage's binlog files — indistinguishable from legitimately running out
  # of binlogs — and restore.rs reported complete success, so a single hole
  # anywhere in the archive silently discarded every good, fully-uploaded
  # binlog past it. Fixed: a gap with binlogs still present beyond it now
  # FAILS the restore outright, with a structured log line naming the hole
  # (see BinlogReplayPlan in pitr.rs and the bail in replay_binlogs).
  docker rm -f mysql-pitr-gap-src mysql-pitr-gap-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-gap-src mysql-ha-e2e-vol-mysql-pitr-gap-restore mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  ok "minio up with bucket $PITR_BUCKET"

  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-gap"
    # The auto-rotate loop must stay out of the way — this scenario drives
    # every rotation with explicit FLUSH BINARY LOGS calls and identifies
    # "binlog A/B/C" purely by their POSITION in the shipping order; an
    # uncontrolled auto-rotation landing between two of those FLUSHes would
    # throw that ordering off.
    -e "BINLOG_ROTATE_INTERVAL_SECONDS=3600"
  )
  start_standalone mysql-pitr-gap-src "${archive_env[@]}"

  wait_standalone_sql_ready mysql-pitr-gap-src 120 \
    || { bad "PITR source node never became healthy"; return; }
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-gap-src 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs mysql-pitr-gap-src 2>&1 | tail -40; return; }
  ok "source node archiving, initial full backup completed"

  # Each row's binlog is identified DIRECTLY (SHOW BINARY LOG STATUS names
  # the active file the row just landed in, same technique as the expiry
  # scenario) and every ship-wait matches that exact file name in the
  # archiver's structured log. Never by upload COUNT or upload ORDER: the
  # first ship cycle uploads every binlog the first-boot init left behind
  # (docker-entrypoint's temp-server/final-server restarts each rotate), so
  # count-based waits pass early and ordinal picks grab an init-era file —
  # exactly the harness bug that made the first run of this scenario punch
  # its "gap" BEFORE the full backup's own coordinate, where a gap is
  # legitimately invisible (everything before the dump coordinate is in the
  # dump itself; see binlogs_to_replay).

  # Row A ships normally — never touched again. It is the control: if it
  # went missing too, that would be a harness/setup bug, not the one under
  # test.
  sql mysql-pitr-gap-src "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'row-a');"
  local binlog_a
  binlog_a="$(sql mysql-pitr-gap-src "SHOW BINARY LOG STATUS" | awk '{print $1}')"
  [ -n "$binlog_a" ] || { bad "could not determine row A's active binlog"; return; }
  sql mysql-pitr-gap-src "FLUSH BINARY LOGS;"
  wait_until 60 "binlog A ($binlog_a) shipped" \
    bash -c 'docker logs mysql-pitr-gap-src 2>&1 | grep "\"message\":\"binlog uploaded\"" | grep -q "\"file\":\"'"$binlog_a"'\""' \
    || { bad "binlog A ($binlog_a) was never shipped"; return; }
  ok "binlog A ($binlog_a) shipped"

  # Row B's binlog ships normally too, then its object is deleted straight
  # out of the bucket — simulating a binlog that made it out but was then
  # lost (an object a lifecycle rule expired, or a corrupted/dropped upload —
  # see Bug 2 below for the "never even shipped" variant of this same loss).
  # Deleting an already-confirmed upload is deterministic and immune to the
  # archiver's ~10s ship-poll timing, where racing the LOCAL file against
  # ship_once would flake under CI load.
  sql mysql-pitr-gap-src "INSERT INTO t.kv VALUES (2,'row-b');"
  local binlog_b
  binlog_b="$(sql mysql-pitr-gap-src "SHOW BINARY LOG STATUS" | awk '{print $1}')"
  [ -n "$binlog_b" ] || { bad "could not determine row B's active binlog"; return; }
  sql mysql-pitr-gap-src "FLUSH BINARY LOGS;"
  wait_until 60 "binlog B ($binlog_b) shipped" \
    bash -c 'docker logs mysql-pitr-gap-src 2>&1 | grep "\"message\":\"binlog uploaded\"" | grep -q "\"file\":\"'"$binlog_b"'\""' \
    || { bad "binlog B ($binlog_b) was never shipped"; return; }
  local server_uuid
  server_uuid="$(sql mysql-pitr-gap-src "SELECT @@server_uuid")"
  [ -n "$server_uuid" ] || { bad "could not read the source node's server_uuid"; return; }
  mc_rm_key "e2e-pitr-gap/server-$server_uuid/binlog/$binlog_b" \
    || { bad "could not delete binlog B ($binlog_b) from the bucket"; return; }
  ok "binlog B ($binlog_b) shipped, then deleted from the bucket to punch a gap"

  # Row C's binlog closes well after a captured T_target — and ships
  # normally (nothing touches it). Second-granularity separation on both
  # sides, same as t_pitr_archive_and_restore_to_point_in_time:
  # mysqlbinlog's --stop-datetime is second-granular.
  sql mysql-pitr-gap-src "INSERT INTO t.kv VALUES (3,'row-c');"
  local binlog_c
  binlog_c="$(sql mysql-pitr-gap-src "SHOW BINARY LOG STATUS" | awk '{print $1}')"
  [ -n "$binlog_c" ] || { bad "could not determine row C's active binlog"; return; }
  sleep 2
  local t_target
  t_target="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T_target=$t_target (after rows B and C, past the punched-out gap)"
  sleep 2
  sql mysql-pitr-gap-src "FLUSH BINARY LOGS;"
  wait_until 60 "binlog C ($binlog_c) shipped" \
    bash -c 'docker logs mysql-pitr-gap-src 2>&1 | grep "\"message\":\"binlog uploaded\"" | grep -q "\"file\":\"'"$binlog_c"'\""' \
    || { bad "binlog C ($binlog_c) was never shipped"; return; }
  ok "binlog C ($binlog_c) shipped normally — the archive now holds [.., $binlog_a, <gap: $binlog_b>, $binlog_c]"

  local recover_env=(
    -e "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET"
    -e "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_RECOVER_FROM_REGION=us-east-1"
    -e "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_RECOVER_FROM_PATH=/e2e-pitr-gap"
    -e "MYSQL_RECOVERY_TARGET_TIME=$t_target"
  )
  # The wipe-and-retry between attempts is paced on SELF_HEAL_BACKOFF_BASE_SECONDS
  # (production default 60: attempt 2 waits 60 s, attempt 3 waits 120 s). Base
  # 1 keeps the three bounded attempts of this scenario within seconds.
  start_standalone mysql-pitr-gap-restore "${recover_env[@]}" -e SELF_HEAL_BACKOFF_BASE_SECONDS=1

  # THE decisive assertions. Row B is unrecoverable by construction (its
  # binlog was deleted from the bucket), so "reach the target in full" is
  # impossible — the only correct behavior is the one restore.rs now
  # implements: detect the hole, name it in a structured log line, and FAIL
  # the restore outright rather than serving a green-looking database that
  # silently lost row B AND row C (binlog C shipped intact but sits past the
  # hole). Before that fix, this scenario failed here: the node came up
  # healthy, logged "point-in-time restore completed", and was missing both
  # rows.
  wait_until 180 "restore refused loudly on the lineage gap" \
    bash -c 'docker logs mysql-pitr-gap-restore 2>&1 | grep "\"message\":" | grep -qi "binlog lineage has a gap"' \
    || { bad "the restore never logged the lineage gap — did it silently replay short of the target again?"; docker logs mysql-pitr-gap-restore 2>&1 | tail -60; return; }
  ok "restore detected and named the lineage gap"
  # The one line the platform reads: the verdict record, with a stable kind.
  docker logs mysql-pitr-gap-restore 2>&1 | grep '"message":"point-in-time restore verdict"' | grep '"verdict":"refused"' | grep -q '"kind":"binlog-gap"' \
    && ok "verdict line says refused/binlog-gap" \
    || { bad "no refused/binlog-gap verdict line — the platform has nothing to surface"; docker logs mysql-pitr-gap-restore 2>&1 | grep "verdict" | tail -5; }

  # The refusal is deterministic, so retrying it is only a download bill: the
  # wrapper wipes and retries MAX_RESTORE_ATTEMPTS (3) times, then stops with a
  # line that names the count and the last verdict, and never downloads again.
  wait_until 300 "restore gave up after 3 attempts" \
    bash -c 'docker logs mysql-pitr-gap-restore 2>&1 | grep -q "gave up after 3 attempts"' \
    || { bad "the refused restore never stopped retrying — every pass re-downloads the archive"; docker logs mysql-pitr-gap-restore 2>&1 | grep -c "point-in-time restore verdict"; return; }
  local verdicts
  verdicts="$(docker logs mysql-pitr-gap-restore 2>&1 | grep -c '"message":"point-in-time restore verdict"')"
  [ "$verdicts" -eq 3 ] \
    && ok "exactly 3 verdict lines before giving up (one per attempt)" \
    || bad "expected exactly 3 verdict lines (one per bounded attempt), saw $verdicts"
  # Each line says which attempt it was: 1, 2 and 3 of 3, once each. A counter
  # stuck at 1 (or one that skipped the attempts that died early) fails here.
  local n attempt_lines
  for n in 1 2 3; do
    attempt_lines="$(docker logs mysql-pitr-gap-restore 2>&1 | grep '"message":"point-in-time restore verdict"' | grep '"max_attempts":3' | grep -c "\"attempt\":$n[,}]")"
    [ "$attempt_lines" -eq 1 ] \
      && ok "the verdict line for attempt $n/3 appears exactly once" \
      || bad "expected exactly one verdict line with \"attempt\":$n and \"max_attempts\":3, saw $attempt_lines"
  done

  if docker logs mysql-pitr-gap-restore 2>&1 | grep -q "point-in-time restore completed"; then
    bad "restore claimed completion despite the lineage gap"
  else
    ok "restore never claimed completion"
  fi

  # Fail-closed: the wrapper must not bring the health server up over a
  # datadir whose restore refused — nothing may route to partial data.
  if docker exec mysql-pitr-gap-restore wget -q -O /dev/null http://localhost:8080/health 2>/dev/null; then
    bad "health endpoint is serving on a node whose restore refused"
  else
    ok "health endpoint is not serving — the refused restore stays fail-closed"
  fi

  docker rm -f mysql-pitr-gap-src mysql-pitr-gap-restore mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-gap-src mysql-ha-e2e-vol-mysql-pitr-gap-restore mysql-ha-e2e-minio-data >/dev/null 2>&1
}

t_binlog_expiry_silently_loses_unshipped_data() {
  log "t_binlog_expiry_silently_loses_unshipped_data (a binlog lost before upload must be reported, never skipped silently)"
  # Regression for the silent-loss bug pair: mysql_conf.rs used to hardcode
  # binlog_expire_logs_seconds to 604800 (7 days) on an archiving standalone
  # node, so mysqld's OWN auto-expiry could reclaim a binlog the archiver had
  # not shipped yet — and archiver.rs's ship_once skipped the missing file
  # with a bare `continue`: zero log line, zero telemetry. Fixed twice over:
  # auto-expiry is now DISABLED on archiving nodes (only the archiver purges,
  # and only files it confirmed uploaded), and a closed, never-uploaded
  # binlog found missing from disk is reported once with a structured
  # error naming the file and recorded in the upload-state file as a
  # permanent lineage gap.
  #
  # Forcing the REAL 7-day expiry deterministically inside a short e2e run
  # isn't practical, and there is no override to shrink it: a live `SET
  # GLOBAL binlog_expire_logs_seconds` would still only be proving the same
  # underlying condition ("the file is gone from disk before ship_once gets
  # to it"), contingent on mysqld's own internal purge-check timing, which
  # runs on rotation/flush events rather than a clock this test controls.
  # So this scenario removes the just-rotated file directly off the
  # container's datadir, immediately after the FLUSH that closes it and
  # comfortably inside the archiver's 10s SHIP_POLL — functionally identical
  # to what the expiry would eventually do (the file disappearing off disk
  # before it is ever shipped), without depending on mysqld's internal purge
  # scheduling.
  docker rm -f mysql-pitr-expiry-src mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-expiry-src mysql-ha-e2e-minio-data >/dev/null 2>&1

  start_minio || { bad "minio never became healthy"; return; }
  ok "minio up with bucket $PITR_BUCKET"

  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e "BINLOG_ARCHIVE_REGION=us-east-1"
    -e "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000"
    -e "BINLOG_ARCHIVE_PATH=/e2e-pitr-expiry"
    -e "BINLOG_ROTATE_INTERVAL_SECONDS=3600"
  )
  start_standalone mysql-pitr-expiry-src "${archive_env[@]}"

  wait_standalone_sql_ready mysql-pitr-expiry-src 120 \
    || { bad "PITR source node never became healthy"; return; }
  wait_until 120 "initial full backup completed" \
    bash -c 'docker logs mysql-pitr-expiry-src 2>&1 | grep -q "initial full backup completed"' \
    || { bad "initial full backup never completed"; docker logs mysql-pitr-expiry-src 2>&1 | tail -40; return; }
  ok "source node archiving, initial full backup completed"

  sql mysql-pitr-expiry-src "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'lost-row');"

  # Identify the binlog this write lands in BEFORE rotating, so exactly that
  # file (and nothing else) gets removed.
  local victim
  victim="$(sql mysql-pitr-expiry-src "SHOW BINARY LOG STATUS" | awk '{print $1}')"
  [ -n "$victim" ] || { bad "could not determine the active binlog file"; return; }

  sql mysql-pitr-expiry-src "FLUSH BINARY LOGS;"
  docker exec mysql-pitr-expiry-src rm -f "/var/lib/mysql/$victim" \
    || { bad "could not remove the victim binlog from the container's datadir"; return; }
  ok "binlog $victim closed and removed from disk before the archiver could ship it"

  # Several ship-poll cycles (SHIP_POLL=10s in archiver.rs) to let it notice.
  sleep 45

  local logs
  logs="$(docker logs mysql-pitr-expiry-src 2>&1)"

  if printf '%s' "$logs" | grep '"message":"binlog uploaded"' | grep -q "\"file\":\"$victim\""; then
    bad "the archiver claims it shipped $victim after it was removed from disk — false success logged"
  else
    ok "the archiver never falsely claims to have shipped the removed binlog"
  fi

  # The decisive assertion — expected to FAIL today. Scoped to the wrapper's
  # own structured (JSON, "message"-bearing) log lines so this can't be
  # satisfied by unrelated raw mysqld chatter — it must be a signal FROM the
  # archiver naming the lost file.
  if printf '%s' "$logs" | grep '"message":' | grep -iE '(missing|lost|purged|gap)' | grep -q "$victim"; then
    ok "the archiver logged a signal naming the lost binlog $victim"
  else
    bad "a binlog ($victim) was purged/lost before upload and the archiver logged nothing — see archiver.rs's ship_once"
  fi

  # Reporting the hole is half the contract. The server still holds every row
  # the archive lost, so the archiver must also re-anchor: one full backup,
  # out of cadence, taken as soon as the loss is seen. Without it the lineage
  # has NO restorable point after the gap until the next scheduled full —
  # hours of data with nowhere to restore to.
  wait_until 120 "gap-recovery full backup taken" \
    bash -c 'docker logs mysql-pitr-expiry-src 2>&1 | grep -q "gap-recovery full backup completed"' \
    || { bad "the lost binlog never triggered a full backup — the archive has no restorable point past the gap"; docker logs mysql-pitr-expiry-src 2>&1 | grep '"message":' | tail -20; }
  ok "the loss triggered an out-of-cadence full backup that re-anchors the archive"

  docker rm -f mysql-pitr-expiry-src mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-mysql-pitr-expiry-src mysql-ha-e2e-minio-data >/dev/null 2>&1
}

# t_adoption_survives_seed_disadvantaged_race is also self-contained (its own
# teardown_trio + fresh 'pre-conversion' seed, same shape as the
# cross-version/outage/self-heal tests below) and for the same reason must
# not sit inside the adopts→scale→partition chain — it previously sat between
# t_scale_up_to_five and t_minority_partition_write_fence, tearing the
# chain's 5-node group down to its own fresh 3-node trio and never scaling
# back up, so the very next test (which reuses that 5-node group) failed
# with "no 5-node group to partition". Sits right before the chain starts
# instead, alongside the other early self-contained tests.
#
# t_conversion_cross_version_upgrade runs LAST: it teardown_trio's at the start
# and seeds its own 'pre-upgrade' dataset, so it must not sit inside the
# adopts→scale→partition chain that reuses one shared trio + 'pre-conversion'
# row. The two outage-recovery tests teardown and seed their own trios, so
# they sit safely between the chain and the cross-version finale. The three
# self-heal scenarios each teardown and seed their own trio too, and
# t_no_quorum_no_wipe deliberately wrecks one member's datadir and stops the
# rest — it sits second to last. t_pitr_archive_and_restore_to_point_in_time
# is fully self-contained (its own standalone nodes + minio, no GR trio at
# all) and sits after it, followed by the two adversarial PITR scenarios
# (t_pitr_restore_silently_stops_short_of_target,
# t_binlog_expiry_silently_loses_unshipped_data — same self-contained shape;
# born RED to prove the silent-loss bugs, green since the gap-refusal and
# lost-binlog-signal fixes), with only the cross-version finale last.

# ---------------------------------------------------------------------------
# PITR on a Group Replication group. Shared helpers first.

# dump_node_log <container> — the node's whole log minus the wrapper's
# once-a-second "waiting for mysqld" chatter, so a failed restore's FIRST
# attempt is visible even after the restart policy retried it (a 60-line tail
# shows only the retry, and a retry's own stale-socket refusal hides the
# original error).
dump_node_log() {
  docker logs "$1" 2>&1 | grep -v "waiting for mysqld\|Connection refused (os error 111)" | tail -400
}

# pitr_field <from-node> <target-node> <json-field> — one field of the
# target's /pitr (archiver status). Bare value: `true`/`false`/`null` or the
# quoted string. Empty on any unreachable/non-200 answer.
# pitr_field <exec-node> <target-host> <field> — one field of the target's
# /pitr, decoded as JSON: a string value is printed as is (commas, quotes and
# escapes included — the old `[^,}]*` grep cut a last_error off at its first
# comma), other values in their JSON spelling (true/false/null/numbers).
pitr_field() {
  local body
  body="$(docker exec "$1" wget -q -O - "http://$2:8080/pitr" 2>/dev/null)" || return 0
  printf '%s' "$body" | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit(0)
v = d.get(sys.argv[1])
print(v if isinstance(v, str) else json.dumps(v))
' "$3"
}

# active_binlog <node> — the name of the node's ACTIVE binlog file: the file
# the next write lands in, and the exact name the archiver will later log as
# uploaded once it is rotated shut. Identifying files by name is the only
# reliable technique here (see t_pitr_restore_silently_stops_short_of_target).
active_binlog() {
  sql "$1" "SHOW BINARY LOG STATUS" | awk '{print $1}'
}

# wait_uploaded <node> <file> [timeout] — wait for the archiver on <node> to
# log that exact file as uploaded.
wait_uploaded() {
  local node="$1" file="$2" timeout="${3:-90}"
  wait_until "$timeout" "$file shipped from $node" \
    bash -c 'docker logs '"$node"' 2>&1 | grep "\"message\":\"binlog uploaded\"" | grep -q "\"file\":\"'"$file"'\""'
}

# node_logged <node> <needle> — grep the node's log for a fixed string.
# A server upgrade killed part-way (app sleep, OOM, redeploy) must be finished
# by the next wrapper boot instead of failing it forever: the wrapper boots
# --upgrade=MINIMAL on a private socket, lets InnoDB roll the killed step's
# transaction back, drops orphaned mysql.#sql-* tables, shuts down and boots
# normally. The kill is aimed inside the server step itself; whether it also
# leaves the lock-wait or orphan wedge behind depends on where in the step it
# lands, so the scenario asserts the pass ran and the data came through, and
# that a healthy restart afterwards does not run it again.
t_interrupted_server_upgrade_is_finished_on_boot() {
  local prev; prev="$(seed_prev_version)"
  local node=upgrade-node vol=mysql-ha-e2e-vol-upgrade-node seed_vol=mysql-ha-e2e-vol-upgrade-seed
  log "t_interrupted_server_upgrade_is_finished_on_boot (seed mysql:$prev, kill the $MYSQL_VERSION server upgrade, boot the wrapper)"
  docker rm -f upgrade-seed upgrade-kill "$node" >/dev/null 2>&1
  docker volume rm "$vol" "$seed_vol" >/dev/null 2>&1
  docker volume create --label "$LABEL" "$vol" >/dev/null
  docker volume create --label "$LABEL" "$seed_vol" >/dev/null

  docker run -d --label "$LABEL" --name upgrade-seed \
    -v "$seed_vol:/var/lib/mysql" -e MYSQL_ROOT_PASSWORD="$ROOT_PW" -e MYSQL_DATABASE=railway \
    "mysql:$prev" mysqld --performance_schema=0 >/dev/null
  wait_until 240 "seed mysqld up" \
    bash -c 'docker exec upgrade-seed mysql -uroot -p'"$ROOT_PW"' -e "SELECT 1" >/dev/null 2>&1' \
    || { bad "interrupted-upgrade seed never came up"; dump_node_log upgrade-seed; return; }
  docker exec upgrade-seed mysql -uroot -p"$ROOT_PW" -e \
    "CREATE TABLE railway.rows_kept (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(64));
     INSERT INTO railway.rows_kept (v) VALUES ('a'),('b'),('c'),('d'),('e');
     INSERT INTO railway.rows_kept (v) SELECT v FROM railway.rows_kept;
     INSERT INTO railway.rows_kept (v) SELECT v FROM railway.rows_kept;" 2>/dev/null
  local seeded; seeded="$(docker exec upgrade-seed mysql -uroot -p"$ROOT_PW" --batch --skip-column-names -e "SELECT COUNT(*) FROM railway.rows_kept" 2>/dev/null)"
  docker stop -t 60 upgrade-seed >/dev/null && docker rm upgrade-seed >/dev/null
  [ "$seeded" = 20 ] || { bad "interrupted-upgrade seed has $seeded rows, expected 20"; return; }

  # The wrapper image's own mysqld, booted the way upstream boots it, so the
  # step being killed is exactly the one the wrapper has to finish.
  #
  # How long the server step lasts depends on the machine, so a kill at one
  # fixed delay sometimes lands after the step is over (2 of the 10 full CI
  # runs up to 2026-12-09, with the single 2 s delay this used to have). Each
  # attempt starts from a fresh copy of the seed and kills sooner than the one
  # before; the last one kills as soon as the step is seen to start.
  local delays="${UPGRADE_KILL_DELAYS:-2 1 0.5 0}" delay deadline killed interrupted=0
  for delay in $delays; do
    docker rm -f upgrade-kill >/dev/null 2>&1
    docker run --rm --label "$LABEL" \
      -v "$seed_vol:/src:ro" -v "$vol:/dst" \
      alpine sh -c 'find /dst -mindepth 1 -delete && cp -a /src/. /dst/' >/dev/null \
      || { bad "copying the interrupted-upgrade seed failed"; return; }
    docker run -d --label "$LABEL" --name upgrade-kill \
      -v "$vol:/var/lib/mysql" -e MYSQL_ROOT_PASSWORD="$ROOT_PW" \
      --entrypoint docker-entrypoint.sh "$IMAGE" mysqld >/dev/null
    deadline=$((SECONDS + 240)) killed=0
    while [ "$SECONDS" -lt "$deadline" ]; do
      if docker logs upgrade-kill 2>&1 | grep -q "MY-013381.*started"; then
        sleep "$delay"
        docker kill -s KILL upgrade-kill >/dev/null 2>&1 && killed=1
        break
      fi
      [ "$(docker inspect -f '{{.State.Running}}' upgrade-kill 2>/dev/null)" = true ] || break
      sleep 0.2
    done
    if [ "$killed" != 1 ]; then
      bad "never saw the server upgrade start (or mysqld exited first)"; dump_node_log upgrade-kill; return
    fi
    if ! docker logs upgrade-kill 2>&1 | grep -q "MY-013381.*completed"; then
      interrupted=1
      break
    fi
    log "the kill $delay s into the server upgrade landed after it completed ($(docker logs upgrade-kill 2>&1 | grep "MY-013381" | awk '{print $1}' | paste -sd' ' -)); trying again from the seed, sooner"
  done
  if [ "$interrupted" != 1 ]; then
    bad "the server upgrade completed before every kill (delays tried: $delays s); nothing was interrupted"; return
  fi
  ok "killed mysqld inside the server upgrade step ($delay s after it started)"
  docker rm -f upgrade-kill >/dev/null

  # mysqld records the new version in mysql_upgrade_history before the
  # server step runs, which is why the wrapper cannot treat that file as
  # proof of a completed upgrade.
  local history
  history="$(docker run --rm -v "$vol:/d" --entrypoint cat "$IMAGE" /d/mysql_upgrade_history 2>/dev/null)"
  printf '%s' "$history" | grep -q "\"version\":\"$MYSQL_VERSION" \
    && ok "the upgrade history already lists $MYSQL_VERSION after the killed step" \
    || log "upgrade history after the kill: $history"

  start_standalone "$node"
  wait_standalone_sql_ready "$node" 480 \
    || { bad "wrapper never served after the interrupted upgrade"; dump_node_log "$node"; return; }
  node_logged "$node" "finish-upgrade: finishing an interrupted server upgrade" \
    && ok "the wrapper ran the finish-upgrade pass" \
    || bad "the wrapper did not run the finish-upgrade pass"
  node_logged "$node" "finish-upgrade: server upgrade finished; starting the database" \
    && ok "the pass completed and handed over to the normal boot" \
    || { bad "the pass did not complete"; dump_node_log "$node"; }
  docker logs "$node" 2>&1 | grep -q "MY-013381.*completed" \
    && ok "the normal boot completed the server upgrade" \
    || bad "no completed server upgrade in the wrapper's boot"
  local kept; kept="$(sql "$node" "SELECT COUNT(*) FROM railway.rows_kept")"
  [ "$kept" = "$seeded" ] \
    && ok "all $seeded rows survived the interrupted upgrade" \
    || bad "row count after recovery: '$kept', expected $seeded"

  # The record is written shortly after the server first accepts connections;
  # a restart before it lands is a different case (one extra pass, by design).
  wait_until 60 "served version recorded" \
    node_logged "$node" "finish-upgrade: recorded the server version serving this datadir" \
    || { bad "the wrapper never recorded the served version"; dump_node_log "$node"; return; }
  docker restart -t 60 "$node" >/dev/null
  wait_standalone_sql_ready "$node" 240 \
    || { bad "healthy restart after the recovery never served"; dump_node_log "$node"; return; }
  # One pass logs several "finish-upgrade: …" lines; count the one that
  # starts a pass.
  local passes; passes="$(docker logs "$node" 2>&1 | grep -c '"message":"finish-upgrade: finishing an interrupted server upgrade before the database starts",')"
  [ "$passes" = 1 ] \
    && ok "a healthy restart does not run the pass again" \
    || { bad "the pass ran $passes times across a healthy restart"; dump_node_log "$node"; }

  docker rm -f "$node" >/dev/null
  docker volume rm "$vol" "$seed_vol" >/dev/null 2>&1
}


node_logged() { docker logs "$1" 2>&1 | grep -qF "$2"; }

# log_epoch <node> <needle> — docker's timestamp of the first log line holding
# <needle>, as whole epoch seconds (fraction dropped). GNU date on the CI
# runner; gdate where coreutils is not the system date. Empty when unseen.
log_epoch() {
  local ts
  ts="$(docker logs -t "$1" 2>&1 | grep -F -- "$2" | head -1 | awk '{print $1}')"
  [ -n "$ts" ] || return 1
  ts="${ts%%.*}Z"
  date -u -d "$ts" +%s 2>/dev/null || gdate -u -d "$ts" +%s 2>/dev/null
}

# mc_lineage_count <prefix> — distinct server-<uuid>/ lineages under a
# prefix. Fail-loud contract as mc_count.
mc_lineage_count() {
  local out rc
  out="$(docker run --rm --label "$LABEL" --network "$NET" --entrypoint sh "$MC_IMAGE" \
    -c "mc alias set e2e http://mysql-ha-e2e-minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc find e2e/$PITR_BUCKET/$1" 2>&1)"
  rc=$?
  if [ "$rc" -eq 0 ]; then
    printf '%s\n' "$out" | grep -o 'server-[^/]*' | sort -u | wc -l | tr -d ' '
    return 0
  fi
  case "$out" in
    *"does not exist"*) echo 0; return 0 ;;
  esac
  log "mc listing FAILED for prefix '$1' (rc=$rc): $out"
  return 1
}

# pitr_ha_teardown <restore-names...> — every resource the HA PITR scenarios
# create: the trio, minio, and the named standalone restore nodes.
pitr_ha_teardown() {
  local n
  for n in "$@"; do
    docker rm -f "$n" >/dev/null 2>&1
    docker volume rm "mysql-ha-e2e-vol-$n" >/dev/null 2>&1
  done
  docker rm -f mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-minio-data >/dev/null 2>&1
  teardown_trio
}

# The archive contract every member of an HA PITR trio carries — identical on
# all three, exactly as the platform stamps it (the ROOT gets the bucket refs,
# the replicas reference the root's, and every container sees the same
# rendered values). ROTATE=3600 keeps the auto-rotate loop out of the way so
# each scenario controls rotation with explicit FLUSH BINARY LOGS and can
# identify files by name (same discipline as the standalone gap scenario).
pitr_ha_archive_env() {
  local path="$1"
  printf '%s\n' \
    "-e" "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET" \
    "-e" "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER" \
    "-e" "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD" \
    "-e" "BINLOG_ARCHIVE_REGION=us-east-1" \
    "-e" "BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000" \
    "-e" "BINLOG_ARCHIVE_PATH=$path" \
    "-e" "BINLOG_ROTATE_INTERVAL_SECONDS=3600"
}

pitr_recover_env() {
  local path="$1" target="$2"
  printf '%s\n' \
    "-e" "BINLOG_RECOVER_FROM_BUCKET=$PITR_BUCKET" \
    "-e" "BINLOG_RECOVER_FROM_KEY=$MINIO_ROOT_USER" \
    "-e" "BINLOG_RECOVER_FROM_SECRET=$MINIO_ROOT_PASSWORD" \
    "-e" "BINLOG_RECOVER_FROM_REGION=us-east-1" \
    "-e" "BINLOG_RECOVER_FROM_ENDPOINT=http://mysql-ha-e2e-minio:9000" \
    "-e" "BINLOG_RECOVER_FROM_PATH=$path" \
    "-e" "MYSQL_RECOVERY_TARGET_TIME=$target"
}

# Scale-up and member removal on a group that archives. Members added to a
# PITR cluster carry the same archive contract as the trio (the platform stamps
# it on every member) and must NOT archive while secondaries; a switchover onto
# a scaled-up member moves the archiver there; and removing the archiving
# member for good (the platform's scale-down deletes the service) hands the
# archiver to the next primary. The removed member's lineage stays in the
# archive and the restore stitches every tenure into one history.
t_pitr_ha_scale_up_then_remove_the_archiver() {
  log "t_pitr_ha_scale_up_then_remove_the_archiver (5 members; archiver follows the role; the removed archiver's lineage still restores)"
  local restore=mysql-pitr-ha-scale-restore
  pitr_ha_teardown "$restore"
  start_minio || { bad "minio never became healthy"; return; }
  local -a env
  mapfile -t env < <(pitr_ha_archive_env /e2e-pitr-scale)
  start_node 1 "${env[@]}"; start_node 2 "${env[@]}"; start_node 3 "${env[@]}"
  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  wait_until 180 "initial full backup on $primary" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "the primary never completed an initial full backup"; docker logs "$primary" 2>&1 | tail -40; return; }

  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'trio');"
  local f1
  f1="$(active_binlog "$primary")"
  sql "$primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$primary" "$f1" || { bad "the trio's binlog never shipped"; return; }

  # Scale 3 -> 5 with the same archive contract on the new members.
  start_node 4 "${env[@]}"; start_node 5 "${env[@]}"
  wait_until 420 "5 ONLINE members" has_n_online mysql-1 5 \
    || { bad "scale-up never reached 5 ONLINE"; return; }
  ok "scaled 3 -> 5 with the archive contract on every member"
  local n
  for n in mysql-4 mysql-5; do
    [ "$(pitr_field mysql-2 "$n" archiving)" = "false" ] \
      && ok "scaled-up member $n does not archive as a secondary" \
      || bad "scaled-up member $n reports archiving=$(pitr_field mysql-2 "$n" archiving)"
    node_logged "$n" "starting PITR archiver" && bad "$n started an archiver of its own" || ok "$n never started an archiver"
  done
  [ "$(sql mysql-5 "SELECT v FROM t.kv WHERE k=1")" = "trio" ] \
    && ok "the scaled-up member cloned the dataset" || bad "the scaled-up member is missing the trio's row"

  # Switchover onto a scaled-up member: the archiver moves there.
  [ "$(switchover_code mysql-2 mysql-4)" = "200" ] \
    && ok "switchover to the scaled-up member mysql-4 answered 200" \
    || { bad "switchover to mysql-4 refused"; return; }
  wait_until 90 "archiver started on mysql-4" \
    bash -c 'docker logs mysql-4 2>&1 | grep -q "starting PITR archiver"' \
    || { bad "mysql-4 never started an archiver after promotion"; docker logs mysql-4 2>&1 | tail -40; return; }
  wait_until 60 "the demoted node stopped archiving" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "no longer the group.s writable primary"' \
    || { bad "the demoted node $primary never stopped its archiver"; return; }
  sql mysql-4 "INSERT INTO t.kv VALUES (2,'scaled-up-primary');"
  local f2
  f2="$(active_binlog mysql-4)"
  sql mysql-4 "FLUSH BINARY LOGS;"
  wait_uploaded mysql-4 "$f2" || { bad "the scaled-up primary's binlog never shipped"; docker logs mysql-4 2>&1 | tail -40; return; }
  ok "the scaled-up primary archives under its own lineage"

  # Remove the archiving member for good (scale-down deletes the service).
  docker rm -f mysql-4 >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-4 >/dev/null 2>&1
  local -a others=(mysql-1 mysql-2 mysql-3 mysql-5)
  wait_until 180 "a new primary elected after the archiver was removed" any_role_200 mysql-2 "${others[@]}" \
    || { bad "no primary after the archiving member was removed"; return; }
  local new_primary
  new_primary="$(current_primary mysql-2 "${others[@]}")" || { bad "no new primary"; return; }
  wait_until 90 "archiver started on $new_primary" \
    bash -c '[ "$(docker exec '"$new_primary"' wget -q -O - http://localhost:8080/pitr 2>/dev/null | grep -o "\"archiving\":[a-z]*" | cut -d: -f2)" = "true" ]' \
    || { bad "$new_primary does not archive after the removal (/pitr: $(pitr_field mysql-2 "$new_primary" archiving))"; docker logs "$new_primary" 2>&1 | tail -40; return; }
  ok "the archiver moved to $new_primary after the removal"
  sql "$new_primary" "INSERT INTO t.kv VALUES (3,'after-removal');"
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T=$t (rows 1-3 before it, across three tenures)"
  sleep 2
  sql "$new_primary" "INSERT INTO t.kv VALUES (4,'after-t');"
  local f3
  f3="$(active_binlog "$new_primary")"
  sql "$new_primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$new_primary" "$f3" || { bad "the new primary's binlog never shipped"; return; }

  local fulls lineages
  fulls="$(mc_count_matching e2e-pitr-scale/ .meta.json)" || { bad "could not count fulls"; return; }
  [ "$fulls" = "1" ] && ok "no new full across the scale-up, the switchover and the removal (1 full)" || bad "expected 1 full, found $fulls"
  lineages="$(mc_lineage_count e2e-pitr-scale/)" || { bad "could not count lineages"; return; }
  [ "$lineages" -ge 2 ] && ok "$lineages lineages in the archive (one per tenure)" || bad "expected at least 2 lineages, found $lineages"

  local -a renv
  mapfile -t renv < <(pitr_recover_env /e2e-pitr-scale "$t")
  start_standalone "$restore" "${renv[@]}"
  wait_until 240 "restored node serving" \
    bash -c 'docker exec '"$restore"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "restored node never became healthy"; dump_node_log "$restore"; return; }
  node_logged "$restore" "replaying the shared history across lineages" \
    && ok "restore took the shared-history path" || bad "restore did not take the shared-history path"
  node_logged "$restore" "restored GTID history holds every transaction the replayed binlogs vouch for" \
    && ok "restore judged the stitched history complete" || bad "restore did not confirm completeness"
  [ "$(sql "$restore" "SELECT v FROM t.kv WHERE k=1")" = "trio" ] && ok "trio tenure row restored" || bad "trio tenure row missing"
  [ "$(sql "$restore" "SELECT v FROM t.kv WHERE k=2")" = "scaled-up-primary" ] && ok "removed member's tenure row restored (its lineage outlived it)" || bad "the removed member's tenure row is missing"
  [ "$(sql "$restore" "SELECT v FROM t.kv WHERE k=3")" = "after-removal" ] && ok "post-removal tenure row restored" || bad "post-removal tenure row missing"
  [ -z "$(sql "$restore" "SELECT v FROM t.kv WHERE k=4")" ] && ok "row after T absent" || bad "row after T present"

  pitr_ha_teardown "$restore"
}

# HA -> standalone revert with PITR on. The platform keeps the root on its
# volume, strips the HA variables and deletes the other members; the archive
# contract stays. Archiving must continue on the reverted standalone (the same
# history, now with one server) and a restore that spans the group tenure and
# the standalone tenure must replay both.
t_pitr_ha_revert_to_standalone_keeps_the_archive() {
  log "t_pitr_ha_revert_to_standalone_keeps_the_archive (the reverted root keeps archiving; a restore spans both tenures)"
  local restore=mysql-pitr-ha-revert-restore
  pitr_ha_teardown "$restore"
  start_minio || { bad "minio never became healthy"; return; }
  local -a env
  mapfile -t env < <(pitr_ha_archive_env /e2e-pitr-revert)
  start_node 1 "${env[@]}"; start_node 2 "${env[@]}"; start_node 3 "${env[@]}"
  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  wait_until 180 "initial full backup on $primary" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "the primary never completed an initial full backup"; docker logs "$primary" 2>&1 | tail -40; return; }
  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'in-group');"
  wait_until 60 "group row replicated to the root" \
    bash -c '[ "$(docker exec mysql-1 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=1" 2>/dev/null)" = "in-group" ]' \
    || { bad "the group row never reached mysql-1"; return; }
  local f1
  f1="$(active_binlog "$primary")"
  sql "$primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$primary" "$f1" || { bad "the group tenure's binlog never shipped"; return; }
  ok "group tenure archived from $primary"

  # Revert: the other members are deleted, the root boots standalone on its
  # volume with the HA variables stripped and the archive contract kept.
  docker rm -f mysql-2 mysql-3 >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-2 mysql-ha-e2e-vol-3 >/dev/null 2>&1
  docker rm -f mysql-1 >/dev/null 2>&1
  start_reverted_node 1 "${env[@]}" -e RAILWAY_SERVICE_ID="svc-mysql-1"
  wait_until 240 "reverted root up standalone" \
    bash -c 'docker exec mysql-1 wget -q -O /dev/null http://mysql-1:8080/role 2>/dev/null' \
    || { bad "the reverted root never came up standalone"; docker logs mysql-1 2>&1 | tail -60; return; }
  wait_until 120 "archiver running on the reverted root" \
    bash -c '[ "$(docker exec mysql-1 wget -q -O - http://localhost:8080/pitr 2>/dev/null | grep -o "\"archiving\":[a-z]*" | cut -d: -f2)" = "true" ]' \
    || { bad "the reverted root does not archive (/pitr: $(docker exec mysql-1 wget -q -O - http://localhost:8080/pitr 2>/dev/null | cut -c1-300))"; docker logs mysql-1 2>&1 | grep -i "refused\|owner\|archiv" | tail -20; return; }
  node_logged mysql-1 "PITR archiving refused" \
    && bad "the reverted root was refused its own archive root" \
    || ok "the reverted root kept its archive root (a reverted member is the same history)"

  sql mysql-1 "INSERT INTO t.kv VALUES (2,'after-revert');"
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T=$t (group row and post-revert row before it)"
  sleep 2
  sql mysql-1 "INSERT INTO t.kv VALUES (3,'after-t');"
  local f2
  f2="$(active_binlog mysql-1)"
  sql mysql-1 "FLUSH BINARY LOGS;"
  wait_uploaded mysql-1 "$f2" 120 || { bad "the standalone tenure's binlog never shipped"; docker logs mysql-1 2>&1 | tail -40; return; }
  ok "standalone tenure archived from the reverted root"
  local fulls
  fulls="$(mc_count_matching e2e-pitr-revert/ .meta.json)" || { bad "could not count fulls"; return; }
  [ "$fulls" = "1" ] && ok "the revert took no new full backup (1 full)" || bad "expected 1 full after the revert, found $fulls"

  local -a renv
  mapfile -t renv < <(pitr_recover_env /e2e-pitr-revert "$t")
  start_standalone "$restore" "${renv[@]}"
  wait_until 240 "restore spanning both tenures completed and serving" \
    bash -c 'docker exec '"$restore"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a restore spanning the group tenure and the standalone tenure did not complete"; dump_node_log "$restore"; return; }
  [ "$(sql "$restore" "SELECT v FROM t.kv WHERE k=1")" = "in-group" ] && ok "group tenure row restored" || bad "group tenure row missing"
  [ "$(sql "$restore" "SELECT v FROM t.kv WHERE k=2")" = "after-revert" ] && ok "standalone tenure row restored" || bad "standalone tenure row missing"
  [ -z "$(sql "$restore" "SELECT v FROM t.kv WHERE k=3")" ] && ok "row after T absent" || bad "row after T present"

  pitr_ha_teardown "$restore"
}

# Exactly one member archives — the writable primary — and the archiver
# follows the role across a controlled switchover without a new full backup.
# The restore then has to stitch the two tenures (two server-<uuid>/
# lineages) back into one history.
t_pitr_ha_archives_from_the_primary_and_follows_switchover() {
  log "t_pitr_ha_archives_from_the_primary_and_follows_switchover (one archiver per group; a switchover moves it; restore stitches both lineages by GTID)"
  local restore=mysql-pitr-ha-restore
  pitr_ha_teardown "$restore"
  start_minio || { bad "minio never became healthy"; return; }
  local -a env
  mapfile -t env < <(pitr_ha_archive_env /e2e-pitr-ha)
  start_node 1 "${env[@]}"; start_node 2 "${env[@]}"; start_node 3 "${env[@]}"

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  wait_until 180 "initial full backup on $primary" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "the primary never completed an initial full backup"; docker logs "$primary" 2>&1 | tail -40; return; }
  ok "primary $primary archives and completed the initial full backup"

  # Expiry ownership: mysqld's own binlog expiry is off on the archiving
  # primary (the archiver reclaims only what it has uploaded, and only past
  # the recovery window) and stays at the group default on every secondary.
  local m exp
  for m in mysql-1 mysql-2 mysql-3; do
    exp="$(sql "$m" "SELECT @@binlog_expire_logs_seconds")"
    if [ "$m" = "$primary" ]; then
      [ "$exp" = "0" ] && ok "binlog expiry handed to the archiver on the primary" || bad "primary $m still has mysqld expiry $exp while archiving"
    else
      [ "$exp" = "259200" ] && ok "secondary $m keeps mysqld's 3-day expiry" || bad "secondary $m has expiry $exp"
    fi
  done

  local n
  for n in mysql-1 mysql-2 mysql-3; do
    local archiving
    archiving="$(pitr_field mysql-2 "$n" archiving)"
    if [ "$n" = "$primary" ]; then
      [ "$archiving" = "true" ] && ok "/pitr on the primary reports archiving" || bad "/pitr on the primary $n reports archiving=$archiving"
    else
      [ "$archiving" = "false" ] && ok "/pitr on secondary $n reports not archiving" || bad "/pitr on secondary $n reports archiving=$archiving"
      node_logged "$n" "starting PITR archiver" && bad "secondary $n started an archiver of its own" || ok "secondary $n never started an archiver"
    fi
  done

  # Tenure 1: a row, closed into a shipped binlog.
  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'tenure-1');"
  local f1
  f1="$(active_binlog "$primary")"
  [ -n "$f1" ] || { bad "could not read the primary's active binlog"; return; }
  sql "$primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$primary" "$f1" || { bad "tenure-1 binlog never shipped"; docker logs "$primary" 2>&1 | tail -40; return; }
  ok "tenure-1 binlog $f1 shipped under $primary's lineage"

  # Controlled switchover: the archiver must stop on the outgoing primary and
  # start on the incoming one, and NO new full backup may be taken — the
  # archive-wide cadence is what keeps a failover from dumping the dataset.
  local target
  for target in mysql-1 mysql-2 mysql-3; do
    [ "$target" != "$primary" ] && break
  done
  [ "$(switchover_code mysql-2 "$target")" = "200" ] \
    && ok "switchover to $target answered 200" \
    || { bad "switchover to $target refused"; return; }
  wait_until 60 "outgoing primary stopped archiving" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "no longer the group.s writable primary"' \
    || { bad "outgoing primary $primary never stopped its archiver"; return; }
  wait_until 60 "incoming primary started archiving" \
    bash -c 'docker logs '"$target"' 2>&1 | grep -q "starting PITR archiver"' \
    || { bad "incoming primary $target never started an archiver"; docker logs "$target" 2>&1 | tail -40; return; }
  [ "$(pitr_field mysql-2 "$primary" archiving)" = "false" ] && ok "/pitr on the demoted node reports not archiving" || bad "/pitr on the demoted node still reports archiving"
  [ "$(pitr_field mysql-2 "$target" archiving)" = "true" ] && ok "/pitr on the promoted node reports archiving" || bad "/pitr on the promoted node does not report archiving"
  # Expiry ownership follows the role: the demoted node hands it back to
  # mysqld, the promoted one takes it over (polled every ROLE_POLL).
  wait_until 30 "demoted node handed binlog expiry back to mysqld" \
    bash -c '[ "$(docker exec '"$primary"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT @@binlog_expire_logs_seconds" 2>/dev/null)" = "259200" ]' \
    && ok "demoted node handed binlog expiry back to mysqld" || bad "demoted node $primary kept expiry $(sql "$primary" "SELECT @@binlog_expire_logs_seconds")"
  [ "$(sql "$target" "SELECT @@binlog_expire_logs_seconds")" = "0" ] \
    && ok "promoted node took over binlog expiry" || bad "promoted node $target has expiry $(sql "$target" "SELECT @@binlog_expire_logs_seconds")"

  # The demoted node must have actually STOPPED, not just said so: its
  # lineage in the bucket may not grow after the demotion. Give an in-flight
  # upload a moment to land, take the count, then FLUSH on the demoted node
  # (closing a new file its archiver would ship if it were still alive) and
  # wait out two ship polls.
  local old_uuid old_count
  old_uuid="$(sql "$primary" "SELECT @@server_uuid")"
  sleep 15
  old_count="$(mc_count "e2e-pitr-ha/server-$old_uuid/binlog/")" || { bad "could not count the demoted node's lineage"; return; }
  sql "$primary" "FLUSH BINARY LOGS;"

  # Tenure 2, on the new primary: a row before T, a row after T.
  sql "$target" "INSERT INTO t.kv VALUES (2,'tenure-2');"
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T=$t (after tenure-1 and tenure-2 rows)"
  sleep 2
  sql "$target" "INSERT INTO t.kv VALUES (3,'after-t');"
  local f2
  f2="$(active_binlog "$target")"
  [ -n "$f2" ] || { bad "could not read the new primary's active binlog"; return; }
  sql "$target" "FLUSH BINARY LOGS;"
  wait_uploaded "$target" "$f2" || { bad "tenure-2 binlog never shipped"; docker logs "$target" 2>&1 | tail -40; return; }
  ok "tenure-2 binlog $f2 shipped under $target's lineage"

  sleep 25
  local old_count_after
  old_count_after="$(mc_count "e2e-pitr-ha/server-$old_uuid/binlog/")" || { bad "could not recount the demoted node's lineage"; return; }
  [ "$old_count_after" = "$old_count" ] \
    && ok "the demoted node's lineage stopped growing ($old_count objects) — its archiver loops really stopped" \
    || bad "the demoted node kept shipping after demotion ($old_count -> $old_count_after objects in its lineage)"

  local fulls lineages
  fulls="$(mc_count_matching e2e-pitr-ha/ .meta.json)" || { bad "could not count fulls"; return; }
  [ "$fulls" = "1" ] && ok "the switchover took no new full backup (archive-wide cadence; 1 full)" || bad "expected exactly 1 full backup after the switchover, found $fulls"
  lineages="$(mc_lineage_count e2e-pitr-ha/)" || { bad "could not count lineages"; return; }
  [ "$lineages" = "2" ] && ok "two lineages in the archive (one per tenure)" || bad "expected 2 lineages, found $lineages"
  mc_exists e2e-pitr-ha/shared-history \
    && ok "shared-history marker present" || bad "shared-history marker missing"

  # Restore to T: the full sits in tenure 1's lineage, tenure-2's row only in
  # the other — the stitched result must have rows 1 and 2, not 3.
  local -a renv
  mapfile -t renv < <(pitr_recover_env /e2e-pitr-ha "$t")
  start_standalone "$restore" "${renv[@]}"
  wait_until 240 "restored node serving" \
    bash -c 'docker exec '"$restore"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "restored node never became healthy"; dump_node_log "$restore"; return; }
  node_logged "$restore" "replaying the shared history across lineages" \
    && ok "restore recognized the shared history" || bad "restore did not take the shared-history path"
  docker logs "$restore" 2>&1 | grep "replaying the shared history" | grep -q '"lineages":2' \
    && ok "restore replayed both lineages" || bad "restore did not replay 2 lineages"
  node_logged "$restore" "restored GTID history holds every transaction the replayed binlogs vouch for" \
    && ok "GTID completeness check passed" || bad "no GTID completeness verdict logged"
  local v1 v2 v3
  v1="$(sql "$restore" "SELECT v FROM t.kv WHERE k=1")"
  v2="$(sql "$restore" "SELECT v FROM t.kv WHERE k=2")"
  v3="$(sql "$restore" "SELECT v FROM t.kv WHERE k=3")"
  [ "$v1" = "tenure-1" ] && ok "tenure-1 row present (from the full's lineage)" || bad "tenure-1 row missing (got '$v1')"
  [ "$v2" = "tenure-2" ] && ok "tenure-2 row present (stitched from the second lineage)" || bad "tenure-2 row missing (got '$v2') — the second lineage was not stitched in"
  [ -z "$v3" ] && ok "post-T row absent (restored exactly to T)" || bad "post-T row present (got '$v3')"

  pitr_ha_teardown "$restore"
}

# A primary dies with writes still in its ACTIVE (never uploaded) binlog. The
# group already has them, so the next primary's own retained binlogs carry
# them and its archiver ships them — the tail is recoverable, which a single
# archiving server could never offer. Then the negative: delete the one
# archived file that carried those transactions and the restore must refuse
# on the GTID hole rather than serve a history with them missing.
t_pitr_ha_failover_recovers_the_unshipped_tail_and_refuses_a_gtid_hole() {
  log "t_pitr_ha_failover_recovers_the_unshipped_tail_and_refuses_a_gtid_hole"
  local restore=mysql-pitr-ha-fo-restore hole=mysql-pitr-ha-hole-restore
  pitr_ha_teardown "$restore" "$hole"
  start_minio || { bad "minio never became healthy"; return; }
  local -a env
  mapfile -t env < <(pitr_ha_archive_env /e2e-pitr-ha-fo)
  start_node 1 "${env[@]}"; start_node 2 "${env[@]}"; start_node 3 "${env[@]}"

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  wait_until 180 "initial full backup on $primary" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "no initial full backup"; docker logs "$primary" 2>&1 | tail -40; return; }
  ok "primary $primary completed the initial full backup"

  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'shipped');"
  local f1
  f1="$(active_binlog "$primary")"
  sql "$primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$primary" "$f1" || { bad "row-1 binlog never shipped"; return; }
  ok "row 1 shipped from the primary ($f1)"

  # Row 2 stays in the primary's active binlog — never uploaded by it.
  sql "$primary" "INSERT INTO t.kv VALUES (2,'unshipped-tail');"
  local survivor
  for survivor in mysql-1 mysql-2 mysql-3; do
    [ "$survivor" != "$primary" ] && break
  done
  wait_until 60 "row 2 replicated to $survivor" \
    bash -c '[ "$(docker exec '"$survivor"' mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT v FROM t.kv WHERE k=2" 2>/dev/null)" = "unshipped-tail" ]' \
    || { bad "row 2 never replicated"; return; }
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T=$t (after row 2, which the primary never shipped)"
  sleep 2

  docker pause "$primary" >/dev/null
  log "primary $primary paused with row 2 still in its active binlog"
  local others=()
  for survivor in mysql-1 mysql-2 mysql-3; do
    [ "$survivor" != "$primary" ] && others+=("$survivor")
  done
  wait_until 120 "a new primary elected" any_role_200 "${others[0]}" "${others[@]}" \
    || { bad "no new primary after the pause"; docker unpause "$primary" >/dev/null; return; }
  local new_primary
  new_primary="$(current_primary "${others[0]}" "${others[@]}")" || { bad "no new primary"; return; }
  ok "new primary elected: $new_primary"
  wait_until 90 "archiver started on $new_primary" \
    bash -c 'docker logs '"$new_primary"' 2>&1 | grep -q "starting PITR archiver"' \
    || { bad "the new primary never started archiving"; docker logs "$new_primary" 2>&1 | tail -40; return; }
  ok "archiving moved to the new primary"

  # The new primary's active binlog holds row 2 (applied as a group member)
  # and, after T, row 3. Close it and let the archiver ship it.
  sql "$new_primary" "INSERT INTO t.kv VALUES (3,'after-failover');"
  local f2
  f2="$(active_binlog "$new_primary")"
  [ -n "$f2" ] || { bad "could not read the new primary's active binlog"; return; }
  sql "$new_primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$new_primary" "$f2" || { bad "the new primary never shipped $f2"; docker logs "$new_primary" 2>&1 | tail -40; return; }
  ok "new primary shipped $f2 — the file carrying the dead primary's unshipped row"

  local -a renv
  mapfile -t renv < <(pitr_recover_env /e2e-pitr-ha-fo "$t")
  start_standalone "$restore" "${renv[@]}"
  wait_until 240 "restored node serving" \
    bash -c 'docker exec '"$restore"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "restored node never became healthy"; dump_node_log "$restore"; return; }
  local v1 v2 v3
  v1="$(sql "$restore" "SELECT v FROM t.kv WHERE k=1")"
  v2="$(sql "$restore" "SELECT v FROM t.kv WHERE k=2")"
  v3="$(sql "$restore" "SELECT v FROM t.kv WHERE k=3")"
  [ "$v1" = "shipped" ] && ok "row 1 present" || bad "row 1 missing (got '$v1')"
  [ "$v2" = "unshipped-tail" ] \
    && ok "THE assertion: the dead primary's never-uploaded row was recovered from the next primary's lineage" \
    || bad "the dead primary's unshipped row is missing (got '$v2') — the second lineage did not fill the tail"
  [ -z "$v3" ] && ok "post-T row absent" || bad "post-T row present (got '$v3')"

  # Negative: $f2 is the ONLY archived carrier of rows 2 and 3 (the paused
  # primary never shipped them). Ship one more file past it so the loss sits
  # in the MIDDLE of the history, then delete $f2 from the bucket. A restore
  # to a target beyond it must refuse on the GTID hole — never serve a
  # database silently missing rows 2 and 3 while reporting success.
  sql "$new_primary" "INSERT INTO t.kv VALUES (4,'after-the-hole');"
  local f3
  f3="$(active_binlog "$new_primary")"
  sql "$new_primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$new_primary" "$f3" || { bad "$f3 never shipped"; return; }
  sleep 2
  local t2
  t2="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  sleep 2
  local uuid2
  uuid2="$(sql "$new_primary" "SELECT @@server_uuid")"
  mc_rm_key "e2e-pitr-ha-fo/server-$uuid2/binlog/$f2" || { bad "could not delete $f2 from the bucket"; return; }
  ok "deleted $f2 from the archive — rows 2 and 3 now exist in no lineage"

  mapfile -t renv < <(pitr_recover_env /e2e-pitr-ha-fo "$t2")
  start_standalone "$hole" "${renv[@]}"
  wait_until 240 "restore refused on the GTID hole" \
    bash -c 'docker logs '"$hole"' 2>&1 | grep "\"message\":" | grep -qi "restored GTID history has holes"' \
    || { bad "the restore never reported the GTID hole"; dump_node_log "$hole"; return; }
  ok "restore detected and named the GTID hole"
  node_logged "$hole" "point-in-time restore completed" \
    && bad "restore claimed completion despite the hole" || ok "restore never claimed completion"
  if docker exec "$hole" wget -q -O /dev/null http://localhost:8080/health 2>/dev/null; then
    bad "health endpoint serving over a refused restore"
  else
    ok "refused restore stays fail-closed (health not serving)"
  fi

  docker unpause "$primary" >/dev/null 2>&1
  pitr_ha_teardown "$restore" "$hole"
}

# Same old protocol as the degraded continuous canary: the live group uses
# 1,000,000 but /gr/state does not advertise that value. Only the returning
# member uses today's default 1. SQL must discover the group's actual value.
t_join_legacy_group_without_block_size_advert() {
  log "t_join_legacy_group_without_block_size_advert"
  teardown_trio
  local cnf n primary
  cnf="$(mktemp "${TMPDIR:-/tmp}/mysql-ha-e2e-legacy.XXXXXX")"
  printf '[mysqld]\nloose-group_replication_gtid_assignment_block_size = 1000000\n' > "$cnf"
  chmod 644 "$cnf"
  for n in 1 2 3; do
    start_node "$n" -e HEALTH_PORT=8081 -v "$cnf:/etc/mysql/conf.d/zz-zz-legacy.cnf:ro"
  done
  wait_until 300 "legacy group ONLINE" group_is_fully_online mysql-1 || { bad "legacy group did not form"; rm -f "$cnf"; return; }
  for n in 1 2; do
    docker run -d --label "$LABEL" --name "legacy-gr-proxy-$n" \
      --network "container:mysql-$n" \
      -v "$PWD/test/legacy-gr-proxy.py:/proxy.py:ro" \
      python:3.12-alpine python /proxy.py >/dev/null || { bad "legacy proxy did not start"; return; }
  done
  wait_until 30 "old protocol proxy ready" docker exec legacy-gr-proxy-1 python -c \
    'import json,urllib.request; s=json.load(urllib.request.urlopen("http://127.0.0.1:8080/gr/state")); assert "gtid_assignment_block_size" not in s and s["group_active"]' \
    || { bad "old protocol was not reproduced"; return; }
  primary="$(current_primary mysql-1 mysql-1 mysql-2 mysql-3)" || { bad "no primary before rejoin"; return; }
  sql "$primary" "CREATE DATABASE legacy_upgrade; CREATE TABLE legacy_upgrade.markers (id INT PRIMARY KEY, payload VARCHAR(64)); INSERT INTO legacy_upgrade.markers VALUES (1, 'before-upgrade');" \
    || { bad "could not seed pre-upgrade data"; return; }
  wait_until 60 "pre-upgrade data on returning member" bash -c \
    '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT payload FROM legacy_upgrade.markers WHERE id=1" 2>/dev/null)" = "before-upgrade" ]' \
    || { bad "pre-upgrade data never reached returning member"; return; }
  docker rm -f mysql-3 >/dev/null
  start_node 3
  wait_until 300 "new member joined old protocol group" group_is_fully_online mysql-3 \
    || { bad "new member cannot join legacy group"; return; }
  [ "$(sql mysql-3 "SELECT @@global.group_replication_gtid_assignment_block_size")" = "1000000" ] \
    && ok "legacy block size adopted through SQL" || bad "legacy block size was not adopted"
  primary="$(current_primary mysql-1 mysql-1 mysql-2 mysql-3)" || { bad "no primary after rejoin"; return; }
  [ "$(sql mysql-3 "SELECT payload FROM legacy_upgrade.markers WHERE id=1")" = "before-upgrade" ] \
    && ok "existing data survived member upgrade" || bad "existing data changed across member upgrade"
  sql "$primary" "INSERT INTO legacy_upgrade.markers VALUES (2, 'after-upgrade');" \
    || { bad "could not write post-upgrade data"; return; }
  wait_until 60 "post-rejoin data on new member" bash -c \
    '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT GROUP_CONCAT(CONCAT(id, CHAR(58), payload) ORDER BY id) FROM legacy_upgrade.markers" 2>/dev/null)" = "1:before-upgrade,2:after-upgrade" ]' \
    && ok "new member preserved old data and replicated new data" || bad "new member data does not match before/after markers"
  docker rm -f legacy-gr-proxy-1 legacy-gr-proxy-2 >/dev/null
  teardown_trio
  rm -f "$cnf"
}

# Every group formed before this image pinned
# group_replication_gtid_assignment_block_size to 1 (52f0241) runs on the
# default of 1,000,000: each member reserves a block of a million numbers
# under the group's UUID, so the first write on a newly promoted primary
# jumps the group's sequence by a block. That jump is not a lost transaction,
# and a restore that judged completeness on the sequence's intervals refused
# every such history. The completeness check reads what each replayed binlog
# vouches for instead (its Previous_gtids), and this scenario pins both
# halves on a block-size-1,000,000 group: the jump restores, and a binlog
# deleted from the archive is still refused.
t_pitr_ha_legacy_block_size_group_restores_across_the_block_jump() {
  log "t_pitr_ha_legacy_block_size_group_restores_across_the_block_jump (block size 1,000,000: a failover's block jump is not a hole; a deleted binlog still is)"
  local restore=mysql-pitr-ha-blk-restore hole=mysql-pitr-ha-blk-hole
  pitr_ha_teardown "$restore" "$hole"
  start_minio || { bad "minio never became healthy"; return; }
  # The block size is a my.cnf option: a file sorting after the wrapper's
  # zz-railway-gr.cnf in conf.d wins, the way a group formed on the pre-pin
  # image carries the default. The fixture is proven below, never assumed.
  local cnf
  cnf="$(mktemp "${TMPDIR:-/tmp}/mysql-ha-e2e-block-size.XXXXXX")"
  printf '[mysqld]\nloose-group_replication_gtid_assignment_block_size = 1000000\n' > "$cnf"
  chmod 644 "$cnf"
  local -a env
  mapfile -t env < <(pitr_ha_archive_env /e2e-pitr-ha-blk)
  env+=("-v" "$cnf:/etc/mysql/conf.d/zz-zz-e2e-gtid-block-size.cnf:ro")
  start_node 1 "${env[@]}"; start_node 2 "${env[@]}"; start_node 3 "${env[@]}"

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; rm -f "$cnf"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; rm -f "$cnf"; return; }
  local block_size
  block_size="$(sql "$primary" "SELECT @@global.group_replication_gtid_assignment_block_size")"
  [ "$block_size" = "1000000" ] \
    && ok "group runs on GTID assignment block size 1000000 (the pre-pin default)" \
    || { bad "group block size is '$block_size', not 1000000 — the fixture did not take, so the scenario proves nothing"; rm -f "$cnf"; return; }
  wait_until 180 "initial full backup on $primary" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "no initial full backup"; docker logs "$primary" 2>&1 | tail -40; rm -f "$cnf"; return; }

  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'first-block');"
  local f1
  f1="$(active_binlog "$primary")"
  sql "$primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$primary" "$f1" || { bad "row-1 binlog never shipped"; rm -f "$cnf"; return; }
  ok "row 1 shipped from $primary ($f1)"

  docker pause "$primary" >/dev/null
  local others=() survivor
  for survivor in mysql-1 mysql-2 mysql-3; do
    [ "$survivor" != "$primary" ] && others+=("$survivor")
  done
  wait_until 120 "a new primary elected" any_role_200 "${others[0]}" "${others[@]}" \
    || { bad "no new primary after the pause"; docker unpause "$primary" >/dev/null; rm -f "$cnf"; return; }
  local new_primary
  new_primary="$(current_primary "${others[0]}" "${others[@]}")" || { bad "no new primary"; docker unpause "$primary" >/dev/null; rm -f "$cnf"; return; }
  wait_until 90 "archiver started on $new_primary" \
    bash -c 'docker logs '"$new_primary"' 2>&1 | grep -q "starting PITR archiver"' \
    || { bad "the new primary never started archiving"; docker logs "$new_primary" 2>&1 | tail -40; docker unpause "$primary" >/dev/null; rm -f "$cnf"; return; }

  # The new primary's first write reserves ITS block: the group's sequence
  # jumps from wherever the old primary's block stood to 1000001.
  sql "$new_primary" "INSERT INTO t.kv VALUES (2,'second-block');"
  local group executed
  group="$(sql "$new_primary" "SELECT @@group_replication_group_name")"
  executed="$(sql "$new_primary" "SELECT @@global.gtid_executed" | tr -d '\n')"
  case "$executed" in
    *"$group:"*":1000001"*) ok "the failover opened a block jump in the group's sequence ($executed)" ;;
    *) bad "no block jump in gtid_executed ('$executed') — the scenario does not exercise the jump"; docker unpause "$primary" >/dev/null; rm -f "$cnf"; return ;;
  esac
  local f2
  f2="$(active_binlog "$new_primary")"
  sql "$new_primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$new_primary" "$f2" || { bad "the new primary never shipped $f2"; docker logs "$new_primary" 2>&1 | tail -40; docker unpause "$primary" >/dev/null; rm -f "$cnf"; return; }
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  sleep 2

  local -a renv
  mapfile -t renv < <(pitr_recover_env /e2e-pitr-ha-blk "$t")
  start_standalone "$restore" "${renv[@]}"
  wait_until 240 "restored node serving" \
    bash -c 'docker exec '"$restore"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "THE assertion: a block-size-1000000 history was refused or never served — the block jump was read as a hole"; dump_node_log "$restore"; docker unpause "$primary" >/dev/null; rm -f "$cnf"; return; }
  node_logged "$restore" "restored GTID history has holes" \
    && bad "restore reported holes on an intact history" \
    || ok "the block jump was not reported as a hole"
  local v1 v2
  v1="$(sql "$restore" "SELECT v FROM t.kv WHERE k=1")"
  v2="$(sql "$restore" "SELECT v FROM t.kv WHERE k=2")"
  [ "$v1" = "first-block" ] && ok "row from the first block present" || bad "row 1 missing (got '$v1')"
  [ "$v2" = "second-block" ] && ok "row from the second block present" || bad "row 2 missing (got '$v2')"

  # Negative: $f2 is the only archived carrier of row 2 (the paused primary
  # never saw it). Ship one more file past it, delete $f2, and a restore
  # beyond it must still refuse: the file after the loss vouches for row 2's
  # transaction, whatever the block size.
  sql "$new_primary" "INSERT INTO t.kv VALUES (3,'after-the-hole');"
  local f3
  f3="$(active_binlog "$new_primary")"
  sql "$new_primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$new_primary" "$f3" || { bad "$f3 never shipped"; docker unpause "$primary" >/dev/null; rm -f "$cnf"; return; }
  sleep 2
  local t2
  t2="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  sleep 2
  local uuid2
  uuid2="$(sql "$new_primary" "SELECT @@server_uuid")"
  mc_rm_key "e2e-pitr-ha-blk/server-$uuid2/binlog/$f2" || { bad "could not delete $f2 from the bucket"; docker unpause "$primary" >/dev/null; rm -f "$cnf"; return; }
  ok "deleted $f2 from the archive — row 2 now exists in no lineage"

  mapfile -t renv < <(pitr_recover_env /e2e-pitr-ha-blk "$t2")
  start_standalone "$hole" "${renv[@]}"
  wait_until 240 "restore refused on the GTID hole" \
    bash -c 'docker logs '"$hole"' 2>&1 | grep "\"message\":" | grep -qi "restored GTID history has holes"' \
    || { bad "the restore never reported the GTID hole on a block-size-1000000 history"; dump_node_log "$hole"; docker unpause "$primary" >/dev/null; rm -f "$cnf"; return; }
  ok "restore detected and named the GTID hole (block size 1000000)"
  node_logged "$hole" "point-in-time restore completed" \
    && bad "restore claimed completion despite the hole" || ok "restore never claimed completion"

  docker unpause "$primary" >/dev/null 2>&1
  rm -f "$cnf"
  pitr_ha_teardown "$restore" "$hole"
}

# In Group Replication mode the wrapper never purges binlogs itself (a purge
# would force a clone on every rejoin); mysqld's own expiry does —
# binlog_expire_logs_seconds = 3 days in mysql_conf.rs — and mysqld cannot
# know what has shipped. An archiver stuck for longer than that on the primary
# loses a closed file before upload: exactly the hole the STANDALONE config
# rules out by disabling expiry outright. This scenario forces that outcome
# deterministically (the file is removed off the primary's datadir right
# after the FLUSH that closes it, inside the archiver's ship poll — the same
# stand-in for expiry t_binlog_expiry_silently_loses_unshipped_data uses) and
# pins all three halves of the contract on a group: the loss is REPORTED by
# name on the primary, the primary immediately RE-ANCHORS the archive with an
# out-of-cadence full (the members still hold the row the archive lost, so the
# dump puts it back within reach), and a restore to a target inside the gap
# window — before that full — still REFUSES on the GTID hole instead of
# serving a history silently missing the row every member still holds.
t_pitr_ha_group_expiry_hole_is_reported_and_re_anchored() {
  log "t_pitr_ha_group_expiry_hole_is_reported_and_re_anchored"
  local hole=mysql-pitr-ha-expiry-restore anchored=mysql-pitr-ha-expiry-anchored
  pitr_ha_teardown "$hole" "$anchored"
  start_minio || { bad "minio never became healthy"; return; }
  local -a env
  mapfile -t env < <(pitr_ha_archive_env /e2e-pitr-ha-expiry)
  start_node 1 "${env[@]}"; start_node 2 "${env[@]}"; start_node 3 "${env[@]}"

  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  wait_until 180 "initial full backup on $primary" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "no initial full backup"; docker logs "$primary" 2>&1 | tail -40; return; }
  ok "primary $primary completed the initial full backup"

  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'shipped');"
  local f1
  f1="$(active_binlog "$primary")"
  sql "$primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$primary" "$f1" || { bad "row-1 binlog never shipped"; return; }
  ok "row 1 shipped ($f1)"

  # The row whose file expires before the archiver reaches it.
  sql "$primary" "INSERT INTO t.kv VALUES (2,'expired-before-upload');"
  local victim
  victim="$(active_binlog "$primary")"
  [ -n "$victim" ] || { bad "could not read the primary's active binlog"; return; }
  sql "$primary" "FLUSH BINARY LOGS;"
  docker exec "$primary" rm -f "/var/lib/mysql/$victim" \
    || { bad "could not remove $victim from the primary's datadir"; return; }
  ok "$victim closed and removed from disk before the archiver could ship it — what the group's 3-day expiry does to a stuck archiver"

  # Captured while the archive still has nothing past the hole: every restore
  # aimed here has to cross the missing file, whatever the archiver does next.
  sleep 2
  local t_in_the_gap
  t_in_the_gap="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"

  # The primary owns the only copy of row 2 that is reachable — a dump taken
  # now puts it back in the archive. That dump is the re-anchor, and waiting
  # on it (rather than sleeping) is what keeps the targets below on the right
  # side of it.
  wait_until 180 "gap-recovery full backup on $primary" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "gap-recovery full backup completed"' \
    || { bad "the lost binlog never triggered a full backup on the group primary"; docker logs "$primary" 2>&1 | grep '"message":' | tail -20; return; }
  ok "the primary re-anchored the archive with an out-of-cadence full backup"

  # Past the hole: another row, shipped normally, so the loss sits in the
  # middle of the lineage rather than at its end.
  sql "$primary" "INSERT INTO t.kv VALUES (3,'after-the-hole');"
  local f3
  f3="$(active_binlog "$primary")"
  sql "$primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$primary" "$f3" || { bad "$f3 never shipped"; docker logs "$primary" 2>&1 | tail -40; return; }
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  sleep 2

  local logs
  logs="$(docker logs "$primary" 2>&1)"
  if printf '%s' "$logs" | grep '"message":"binlog uploaded"' | grep -q "\"file\":\"$victim\""; then
    bad "the archiver claims it shipped $victim after it was removed from disk — false success logged"
  else
    ok "the archiver never falsely claims to have shipped $victim"
  fi
  if printf '%s' "$logs" | grep '"message":' | grep -iE '(lost|missing|gap)' | grep -q "$victim"; then
    ok "the loss was reported by name on the group primary"
  else
    bad "$victim was lost before upload and the group primary logged nothing"
  fi

  # Inside the gap window the archive genuinely cannot serve the target: the
  # newest full at or before it is the INITIAL one, and replaying forward from
  # there walks into the missing file. Nothing the re-anchor did makes this
  # instant recoverable, and claiming otherwise would serve a history without
  # row 2 — so it must still refuse.
  local -a renv
  mapfile -t renv < <(pitr_recover_env /e2e-pitr-ha-expiry "$t_in_the_gap")
  start_standalone "$hole" "${renv[@]}"
  wait_until 240 "restore refused on the hole" \
    bash -c 'docker logs '"$hole"' 2>&1 | grep "\"message\":" | grep -qiE "restored GTID history has holes|binlog lineage has a gap"' \
    || { bad "the restore never reported the hole"; dump_node_log "$hole"; return; }
  ok "a target inside the gap window is still refused, by name"
  node_logged "$hole" "point-in-time restore completed" \
    && bad "restore claimed completion despite the hole" || ok "restore never claimed completion"
  if docker exec "$hole" wget -q -O /dev/null http://localhost:8080/health 2>/dev/null; then
    bad "health endpoint serving over a refused restore"
  else
    ok "refused restore stays fail-closed (health not serving)"
  fi

  # Past the re-anchor, the archive is whole again — and this is the point of
  # taking that full at all. The dump was taken from a member that still held
  # row 2, so restoring here serves the row the archive lost ALONG WITH the
  # one written after the hole. Before the re-anchor, this target had no
  # recoverable point at all: the group would have carried a restore-less
  # window until the next scheduled full, hours away.
  local -a aenv
  mapfile -t aenv < <(pitr_recover_env /e2e-pitr-ha-expiry "$t")
  start_standalone "$anchored" "${aenv[@]}"
  wait_until 300 "restore from the re-anchoring full completed and serving" \
    bash -c 'docker exec '"$anchored"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a target past the re-anchoring full did not restore"; dump_node_log "$anchored"; return; }
  node_logged "$anchored" "point-in-time restore completed" \
    && ok "restore past the re-anchor completed" \
    || bad "restore past the re-anchor never claimed completion"
  local rows
  rows="$(sql "$anchored" "SELECT GROUP_CONCAT(v ORDER BY k) FROM t.kv")"
  [ "$rows" = "shipped,expired-before-upload,after-the-hole" ] \
    && ok "the fork holds all three rows — the row the archive lost came back in the re-anchoring dump" \
    || bad "the fork holds [$rows], expected [shipped,expired-before-upload,after-the-hole]"

  pitr_ha_teardown "$hole" "$anchored"
}

# A standalone server that was already archiving (anonymous transactions,
# gtid_mode=OFF) is converted to HA: it keeps its server_uuid, so its ONE
# lineage now carries anonymous binlogs followed by GTID binlogs, and the only
# full predates the conversion. Archiving must simply continue on the
# adopting node (the primary), and a restore to a post-conversion target must
# replay across that boundary — the case the shared-history marker exists for.
t_pitr_ha_conversion_keeps_archiving_and_restores_across_the_gtid_boundary() {
  log "t_pitr_ha_conversion_keeps_archiving_and_restores_across_the_gtid_boundary"
  local solo=mysql-pitr-conv-solo restore=mysql-pitr-conv-restore
  pitr_ha_teardown "$restore"
  docker rm -f "$solo" >/dev/null 2>&1
  start_minio || { bad "minio never became healthy"; return; }
  local -a env
  mapfile -t env < <(pitr_ha_archive_env /e2e-pitr-conv)

  # The pre-conversion life: this image, standalone (no GR_SEEDS), archiving,
  # on the volume node 1 will adopt.
  docker volume create --label "$LABEL" mysql-ha-e2e-vol-1 >/dev/null
  docker run -d --label "$LABEL" --restart unless-stopped \
    --name "$solo" --hostname "$solo" \
    --network "$NET" --network-alias "$solo" \
    -v "mysql-ha-e2e-vol-1:/var/lib/mysql" \
    -e MYSQL_ROOT_PASSWORD="$ROOT_PW" \
    -e RAILWAY_PRIVATE_DOMAIN="$solo" \
    -e RAILWAY_ENVIRONMENT_ID="e2e-env" \
    -e RAILWAY_SERVICE_ID="svc-mysql-1" \
    -e RAILWAY_VOLUME_MOUNT_PATH="/var/lib/mysql" \
    "${env[@]}" \
    "$IMAGE" >/dev/null
  wait_until 120 "standalone archiving node healthy" \
    bash -c 'docker exec '"$solo"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "standalone node never became healthy"; return; }
  wait_until 120 "initial (anonymous) full backup" \
    bash -c 'docker logs '"$solo"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "no initial full backup before conversion"; docker logs "$solo" 2>&1 | tail -40; return; }
  sql "$solo" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'pre-conversion');"
  local f1
  f1="$(active_binlog "$solo")"
  sql "$solo" "FLUSH BINARY LOGS;"
  wait_uploaded "$solo" "$f1" || { bad "pre-conversion binlog never shipped"; return; }
  ok "standalone life archived: anonymous full + binlog $f1"
  mc_exists e2e-pitr-conv/shared-history && bad "marker present before any group archived" || ok "no shared-history marker while standalone"
  docker stop "$solo" >/dev/null && docker rm "$solo" >/dev/null

  # Convert: node 1 adopts the volume (same server_uuid, same lineage), the
  # fresh nodes clone. All three carry the archive contract.
  start_node 1 "${env[@]}"; start_node 2 "${env[@]}"; start_node 3 "${env[@]}"
  wait_until 420 "converted group fully ONLINE" group_is_fully_online mysql-1 \
    || { bad "converted group never reached 3 ONLINE"; return; }
  [ "$(role_code mysql-2 mysql-1)" = "200" ] && ok "adopting node is the primary" || { bad "adopting node is not the primary"; return; }
  wait_until 90 "archiver resumed on the adopting primary" \
    bash -c 'docker logs mysql-1 2>&1 | grep -q "starting PITR archiver"' \
    || { bad "archiving did not resume after conversion"; docker logs mysql-1 2>&1 | tail -40; return; }
  wait_until 60 "shared-history marker written" mc_exists e2e-pitr-conv/shared-history \
    || { bad "the group primary never wrote the shared-history marker"; dump_node_log mysql-1; return; }
  ok "archiving continued on the primary and the archive is now declared a shared history"

  sql mysql-1 "INSERT INTO t.kv VALUES (2,'post-conversion');"
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T=$t (after the post-conversion row)"
  sleep 2
  sql mysql-1 "INSERT INTO t.kv VALUES (3,'after-t');"
  local f2
  f2="$(active_binlog mysql-1)"
  sql mysql-1 "FLUSH BINARY LOGS;"
  wait_uploaded mysql-1 "$f2" || { bad "post-conversion binlog never shipped"; docker logs mysql-1 2>&1 | tail -40; return; }
  ok "post-conversion (GTID) binlog $f2 shipped into the same lineage"
  local fulls
  fulls="$(mc_count_matching e2e-pitr-conv/ .meta.json)" || { bad "could not count fulls"; return; }
  [ "$fulls" = "1" ] && ok "conversion took no new full (the anonymous one still sets the cadence)" || bad "expected 1 full, found $fulls"

  # Restore to T: anonymous full, anonymous binlog(s), then GTID binlogs —
  # one lineage, replayed under gtid_mode=ON_PERMISSIVE.
  local -a renv
  mapfile -t renv < <(pitr_recover_env /e2e-pitr-conv "$t")
  start_standalone "$restore" "${renv[@]}"
  wait_until 240 "restored node serving" \
    bash -c 'docker exec '"$restore"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "restored node never became healthy"; dump_node_log "$restore"; return; }
  node_logged "$restore" "replaying the shared history across lineages" \
    && ok "restore took the shared-history path off the marker alone" || bad "restore did not take the shared-history path"
  local v1 v2 v3
  v1="$(sql "$restore" "SELECT v FROM t.kv WHERE k=1")"
  v2="$(sql "$restore" "SELECT v FROM t.kv WHERE k=2")"
  v3="$(sql "$restore" "SELECT v FROM t.kv WHERE k=3")"
  [ "$v1" = "pre-conversion" ] && ok "pre-conversion (anonymous) row present" || bad "pre-conversion row missing (got '$v1')"
  [ "$v2" = "post-conversion" ] && ok "post-conversion (GTID) row present — replay crossed the anonymous→GTID boundary" || bad "post-conversion row missing (got '$v2')"
  [ -z "$v3" ] && ok "post-T row absent" || bad "post-T row present (got '$v3')"

  pitr_ha_teardown "$restore"
}

# A cluster reverted to standalone keeps the root, and the root keeps
# archiving into the archive its former peers wrote to. Every full it takes
# from then on must declare the group history it contains: a restore that
# picks such a full replays the peers' lineages too and relies on the server
# to skip what the dump already holds. Production, 2026-09-11: the reverted
# root dumped with gtid_mode=OFF, its full declared nothing, and a restore
# past it replayed a peer's lineage again — `Duplicate entry '1' for key
# 'pitrtest.PRIMARY'`. Shape reproduced here: a peer takes the full, the
# root takes the primary back, the cluster is reverted, the reverted root
# takes a full of its own, and a restore past that full holds every row once.
t_pitr_ha_reverted_roots_full_declares_the_group_history() {
  log "t_pitr_ha_reverted_roots_full_declares_the_group_history (a restore past the reverted root's own full replays no peer lineage twice)"
  local restore=mysql-pitr-ha-revert-full-restore
  pitr_ha_teardown "$restore"
  start_minio || { bad "minio never became healthy"; return; }
  local env
  mapfile -t env < <(pitr_ha_archive_env /e2e-pitr-revert-full)
  start_node 1 "${env[@]}"; start_node 2 "${env[@]}"; start_node 3 "${env[@]}"
  wait_until 300 "3 ONLINE members" group_is_fully_online mysql-1 || { bad "group never formed"; return; }
  local primary
  primary="$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" || { bad "no primary"; return; }
  wait_until 180 "initial full backup on $primary" \
    bash -c 'docker logs '"$primary"' 2>&1 | grep -q "initial full backup completed"' \
    || { bad "the primary never completed an initial full backup"; dump_node_log "$primary"; return; }
  sql "$primary" "CREATE DATABASE IF NOT EXISTS t; CREATE TABLE IF NOT EXISTS t.kv (k INT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t.kv VALUES (1,'in-group');"
  local f1
  f1="$(active_binlog "$primary")"
  sql "$primary" "FLUSH BINARY LOGS;"
  wait_uploaded "$primary" "$f1" || { bad "the first primary's binlog never shipped"; return; }

  # A peer must hold a tenure of its own: hand the primary to one if the root
  # took the full, write there, then hand it back to the root — the platform
  # only reverts a cluster whose primary is the root.
  local peer
  if [ "$primary" = "mysql-1" ]; then
    peer=mysql-2
    [ "$(switchover_code mysql-1 "$peer")" = "200" ] || { bad "switchover to $peer refused"; return; }
    peer_is_primary() { [ "$(current_primary mysql-3 mysql-1 mysql-2 mysql-3)" = "$peer" ]; }
    wait_until 120 "$peer is the primary" peer_is_primary \
      || { bad "$peer never became the primary"; return; }
  else
    peer="$primary"
  fi
  sql "$peer" "INSERT INTO t.kv VALUES (2,'peer-tenure');"
  local f2
  f2="$(active_binlog "$peer")"
  sql "$peer" "FLUSH BINARY LOGS;"
  wait_uploaded "$peer" "$f2" || { bad "the peer tenure's binlog never shipped"; return; }
  [ "$(switchover_code "$peer" mysql-1)" = "200" ] || { bad "switchover back to the root refused"; return; }
  root_is_primary() { [ "$(current_primary mysql-2 mysql-1 mysql-2 mysql-3)" = "mysql-1" ]; }
  wait_until 120 "the root is the primary again" root_is_primary \
    || { bad "the root never took the primary back"; return; }
  sql mysql-1 "INSERT INTO t.kv VALUES (3,'root-tenure');"
  local f3
  f3="$(active_binlog mysql-1)"
  sql mysql-1 "FLUSH BINARY LOGS;"
  wait_uploaded mysql-1 "$f3" || { bad "the root tenure's binlog never shipped"; return; }
  ok "three tenures archived: $primary took the full, $peer and mysql-1 wrote after it"

  # Revert: the peers are deleted, the root boots standalone on its volume
  # with the HA variables stripped and the archive contract kept — on a short
  # full-backup cadence, so it takes a full of its own within the scenario.
  docker rm -f mysql-2 mysql-3 >/dev/null 2>&1
  docker volume rm mysql-ha-e2e-vol-2 mysql-ha-e2e-vol-3 >/dev/null 2>&1
  docker rm -f mysql-1 >/dev/null 2>&1
  start_reverted_node 1 "${env[@]}" -e RAILWAY_SERVICE_ID="svc-mysql-1" -e BINLOG_FULL_BACKUP_INTERVAL_SECONDS=20
  wait_until 240 "reverted root up standalone" \
    bash -c 'docker exec mysql-1 wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "the reverted root never came up standalone"; dump_node_log mysql-1; return; }
  wait_until 180 "the reverted root took a full of its own" \
    bash -c 'docker logs mysql-1 2>&1 | grep -q "full backup completed"' \
    || { bad "the reverted root took no full"; dump_node_log mysql-1; return; }
  local uuid1 meta
  uuid1="$(sql mysql-1 "SELECT @@server_uuid")"
  meta="$(mc_find_keys "e2e-pitr-revert-full/server-$uuid1/full/" | grep '\.meta\.json$' | sort | tail -1)"
  [ -n "$meta" ] || { bad "no full under the reverted root's lineage"; return; }
  local gtid_purged
  gtid_purged="$(mc_cat_key "$meta" | grep -o '"gtid_purged":[^,}]*')"
  if printf '%s' "$gtid_purged" | grep -qE '"gtid_purged": ?"[0-9a-f-]{36}:' ; then
    ok "the reverted root's full declares the history it contains ($gtid_purged)"
  else
    bad "the reverted root's full declares no GTID set ($gtid_purged) — a restore past it replays the peers' lineages again"
    return
  fi

  sql mysql-1 "INSERT INTO t.kv VALUES (4,'after-revert');"
  sleep 2
  local t
  t="$(date -u +'%Y-%m-%dT%H:%M:%S.000Z')"
  log "captured T=$t (four rows across three tenures and the revert before it)"
  sleep 2
  sql mysql-1 "INSERT INTO t.kv VALUES (5,'after-t');"
  local f4
  f4="$(active_binlog mysql-1)"
  sql mysql-1 "FLUSH BINARY LOGS;"
  wait_uploaded mysql-1 "$f4" 120 || { bad "the standalone tenure's binlog never shipped"; dump_node_log mysql-1; return; }

  local renv
  mapfile -t renv < <(pitr_recover_env /e2e-pitr-revert-full "$t")
  start_standalone "$restore" "${renv[@]}"
  wait_until 240 "restore past the reverted root's full completed and serving" \
    bash -c 'docker exec '"$restore"' wget -q -O /dev/null http://localhost:8080/health 2>/dev/null' \
    || { bad "a restore past the reverted root's own full did not complete"; dump_node_log "$restore"; return; }
  local dump="${meta%.meta.json}.sql.gz"
  docker logs "$restore" 2>&1 | grep '"selected full backup for restore"' | grep -qF "$dump" \
    && ok "the restore started from the reverted root's own full" \
    || bad "the restore did not start from the reverted root's full ($(docker logs "$restore" 2>&1 | grep -o '"dump_key":"[^"]*"' | tail -1))"
  [ "$(sql "$restore" "SELECT v FROM t.kv WHERE k=1")" = "in-group" ] && ok "first tenure row restored" || bad "first tenure row missing"
  [ "$(sql "$restore" "SELECT v FROM t.kv WHERE k=2")" = "peer-tenure" ] && ok "peer tenure row restored" || bad "peer tenure row missing"
  [ "$(sql "$restore" "SELECT v FROM t.kv WHERE k=3")" = "root-tenure" ] && ok "root tenure row restored" || bad "root tenure row missing"
  [ "$(sql "$restore" "SELECT v FROM t.kv WHERE k=4")" = "after-revert" ] && ok "standalone tenure row restored" || bad "standalone tenure row missing"
  [ -z "$(sql "$restore" "SELECT v FROM t.kv WHERE k=5")" ] && ok "row after T absent" || bad "row after T present"
  [ "$(sql "$restore" "SELECT COUNT(*) FROM t.kv")" = "4" ] && ok "every row exactly once (4)" || bad "row count is not 4: $(sql "$restore" "SELECT COUNT(*) FROM t.kv")"
  pitr_ha_teardown "$restore"
}

# Adoption must work even when the published template omitted its password
# precondition. The stock image only needs the variable at first initialization.
t_existing_database_without_root_password() {
  log "t_existing_database_without_root_password"
  local node=mysql-no-root-password mode uuid snapshot
  docker rm -f "$node" mysql-ha-e2e-minio >/dev/null 2>&1
  docker volume rm "mysql-ha-e2e-vol-$node" mysql-ha-e2e-minio-data >/dev/null 2>&1
  start_minio || { bad "minio never became healthy"; return; }
  docker volume create --label "$LABEL" "mysql-ha-e2e-vol-$node" >/dev/null
  docker run -d --label "$LABEL" --name "$node" --network "$NET" \
    -v "mysql-ha-e2e-vol-$node:/var/lib/mysql" -e MYSQL_ROOT_PASSWORD="$ROOT_PW" \
    "mysql:$MYSQL_VERSION" >/dev/null || { bad "stock mysql did not start"; return; }
  wait_until 180 "stock mysql ready" sql "$node" "SELECT 1" \
    || { bad "stock mysql never became ready"; return; }
  sql "$node" "CREATE DATABASE preserved; CREATE TABLE preserved.markers (id INT PRIMARY KEY, payload VARCHAR(64)); INSERT INTO preserved.markers VALUES (1, 'before-adoption'); CREATE USER 'existing_app'@'%' IDENTIFIED BY 'existing-app-password'; GRANT SELECT, INSERT ON preserved.* TO 'existing_app'@'%';" \
    || { bad "could not seed existing data and application account"; return; }
  uuid="$(sql "$node" "SELECT @@server_uuid")"
  docker exec "$node" test ! -f /var/lib/mysql/.railway_active_root_password \
    || { bad "stock fixture unexpectedly has a password pin"; return; }
  local archive_env=(
    -e "BINLOG_ARCHIVE_BUCKET=$PITR_BUCKET"
    -e "BINLOG_ARCHIVE_KEY=$MINIO_ROOT_USER"
    -e "BINLOG_ARCHIVE_SECRET=$MINIO_ROOT_PASSWORD"
    -e BINLOG_ARCHIVE_REGION=us-east-1
    -e BINLOG_ARCHIVE_ENDPOINT=http://mysql-ha-e2e-minio:9000
    -e BINLOG_ARCHIVE_PATH=/e2e-no-root-password
    -e RAILWAY_ENVIRONMENT_ID=e2e-env
    -e "RAILWAY_SERVICE_ID=$node"
  )
  for mode in absent empty; do
    docker stop "$node" >/dev/null
    docker rm "$node" >/dev/null
    local credential_env=()
    [ "$mode" = empty ] && credential_env=(-e MYSQL_ROOT_PASSWORD=)
    docker run -d --label "$LABEL" --name "$node" --network "$NET" \
      -v "mysql-ha-e2e-vol-$node:/var/lib/mysql" \
      "${archive_env[@]}" "${credential_env[@]}" "$IMAGE" >/dev/null \
      || { bad "adopted container did not start ($mode)"; return; }
    wait_until 120 "standalone health without root variable ($mode)" \
      docker exec "$node" wget -q -O /dev/null http://localhost:8080/health \
      || { bad "missing credential broke database health ($mode)"; dump_node_log "$node"; return; }
    [ "$(sql "$node" "SELECT @@server_uuid")" = "$uuid" ] \
      || { bad "existing instance identity changed ($mode)"; return; }
    [ "$(sql "$node" "SELECT payload FROM preserved.markers WHERE id=1")" = before-adoption ] \
      || { bad "old password or old data lost ($mode)"; return; }
    docker exec "$node" mysql --protocol=TCP -h127.0.0.1 -uexisting_app -pexisting-app-password \
      -e "INSERT INTO preserved.markers VALUES ($( [ "$mode" = absent ] && echo 2 || echo 3), '$mode');" 2>/dev/null \
      || { bad "existing application cannot write ($mode)"; return; }
    # The lack of a usable root credential must be visible, not reported as protection.
    wait_until 30 "PITR reports missing credentials ($mode)" bash -c \
      'docker exec '"$node"' wget -qO- http://localhost:8080/pitr | grep -q "no known root credential authenticates"' \
      || { bad "PITR hid its credential problem ($mode)"; return; }
    snapshot="$(docker exec "$node" wget -qO- http://localhost:8080/pitr)"
    printf '%s' "$snapshot" | grep -q '"archiving":false' \
      || { bad "PITR claimed to archive without credentials ($mode)"; return; }
    docker exec "$node" mysql -uroot --skip-password -e 'SELECT 1' >/dev/null 2>&1 \
      && { bad "image removed root authentication ($mode)"; return; }
    ok "existing data, root password and application access preserved ($mode)"
  done
  docker stop "$node" >/dev/null
  docker rm "$node" >/dev/null
  start_standalone "$node" "${archive_env[@]}"
  wait_until 180 "archiving starts when the actual credential is supplied" bash -c \
    'docker exec '"$node"' wget -qO- http://localhost:8080/pitr | grep -qE "\"last_full_backup_at\":\"[^\"]+"' \
    || { bad "archiving did not recover with the actual root password"; return; }
  [ "$(sql "$node" "SELECT GROUP_CONCAT(CONCAT(id, CHAR(58), payload) ORDER BY id) FROM preserved.markers")" = '1:before-adoption,2:absent,3:empty' ] \
    && ok "all existing and subsequent writes survived credential recovery" \
    || bad "data changed when archiving recovered"
  docker rm -f "$node" mysql-ha-e2e-minio >/dev/null
  docker volume rm "mysql-ha-e2e-vol-$node" mysql-ha-e2e-minio-data >/dev/null
}

# Missing env uses the existing pin. Without either credential the wrapper
# must keep the volume, not mistake Access denied for a crash-loop to heal.
t_ha_missing_root_password_preserves_volume() {
  log "t_ha_missing_root_password_preserves_volume"
  teardown_trio
  # Mirror the template: the recovery credential follows the root variable.
  start_node 1 -e GR_REPLICATION_PASSWORD="$ROOT_PW"
  start_node 2 -e GR_REPLICATION_PASSWORD="$ROOT_PW"
  start_node 3 -e GR_REPLICATION_PASSWORD="$ROOT_PW"
  wait_until 300 "group ONLINE" group_is_fully_online mysql-1 \
    || { bad "initial group did not form"; return; }
  sql mysql-1 "CREATE DATABASE missing_credential; CREATE TABLE missing_credential.markers (id INT PRIMARY KEY, payload VARCHAR(64)); INSERT INTO missing_credential.markers VALUES (1, 'preserve-me');" \
    || { bad "could not seed existing HA data"; return; }
  wait_until 60 "marker replicated" bash -c \
    '[ "$(docker exec mysql-3 mysql -uroot -p'"$ROOT_PW"' --batch --skip-column-names -e "SELECT payload FROM missing_credential.markers WHERE id=1" 2>/dev/null)" = preserve-me ]' \
    || { bad "seed marker never replicated"; return; }
  local uuid
  uuid="$(sql mysql-3 "SELECT @@server_uuid")"
  docker stop mysql-3 >/dev/null
  docker rm mysql-3 >/dev/null
  start_node 3 -e GR_REPLICATION_PASSWORD= -e MYSQL_ROOT_PASSWORD=
  wait_until 300 "member rejoins with pin and no env credential" group_is_fully_online mysql-3 \
    || { bad "missing variable prevented pinned member from rejoining"; return; }
  [ "$(sql mysql-3 "SELECT @@server_uuid")" = "$uuid" ] \
    && ok "pinned member preserved its existing identity" || { bad "pinned member identity changed"; return; }
  docker exec mysql-3 rm /var/lib/mysql/.railway_active_root_password
  # Carry a failed-boot count from an older image into the upgrade. It must
  # not trigger a preboot wipe before the credential-aware watchdog runs.
  docker exec mysql-3 sh -c 'printf 1 > /var/lib/mysql/.railway_boot_attempts'
  docker stop mysql-3 >/dev/null
  docker rm mysql-3 >/dev/null
  start_node 3 -e GR_REPLICATION_PASSWORD= -e MYSQL_ROOT_PASSWORD= -e BOOT_READY_BUDGET_SECONDS=5 -e BOOT_LOOP_THRESHOLD=1
  wait_until 60 "credential failure resets boot-loop accounting" bash -c \
    '[ "$(docker exec mysql-3 cat /var/lib/mysql/.railway_boot_attempts 2>/dev/null)" = 0 ]' \
    || { bad "missing credential counted as a boot failure"; dump_node_log mysql-3; return; }
  sleep 10
  [ "$(sql mysql-3 "SELECT @@server_uuid")" = "$uuid" ] \
    || { bad "uncredentialed member was reinitialized"; return; }
  [ "$(sql mysql-3 "SELECT payload FROM missing_credential.markers WHERE id=1")" = preserve-me ] \
    || { bad "uncredentialed member lost existing data"; return; }
  [ "$(role_code mysql-1 mysql-3)" = 503 ] \
    && ok "HA routing stays fenced without authenticated membership" || bad "uncredentialed HA member was routed as primary"
  ok "missing credential never discarded the existing HA volume"
  docker stop mysql-3 >/dev/null
  docker rm mysql-3 >/dev/null
  start_node 3 -e GR_REPLICATION_PASSWORD="$ROOT_PW"
  wait_until 300 "member rejoins after restoring actual credential" group_is_fully_online mysql-3 \
    && ok "HA management recovers with the existing root password" || bad "member failed to rejoin after restoring credential"
  teardown_trio
}

# Hold docker-entrypoint's temporary, socket-only mysqld open so readiness
# cannot pass by racing through initialization between two probe polls.
t_standalone_health_waits_for_initialization() {
  log "t_standalone_health_waits_for_initialization"
  local node=mysql-init-readiness init_dir endpoint
  init_dir="$(mktemp -d)"
  chmod 755 "$init_dir"
  cat > "$init_dir/hold.sh" <<'INIT'
touch /tmp/init-held
for attempt in $(seq 1 120); do
  [ -f /tmp/release-init ] && break
  sleep 1
done
INIT
  chmod 644 "$init_dir/hold.sh"
  start_standalone "$node" -v "$init_dir:/docker-entrypoint-initdb.d:ro"
  wait_until 120 "entrypoint temporary server held" docker exec "$node" test -f /tmp/init-held \
    || { bad "initialization barrier never reached"; dump_node_log "$node"; rm -rf "$init_dir"; return; }
  [ "$(sql "$node" "SELECT @@skip_networking")" = 1 ] \
    || { bad "fixture is not the temporary mysqld"; return; }
  for endpoint in health role; do
    docker exec "$node" wget -q -O /dev/null "http://localhost:8080/$endpoint" 2>/dev/null \
      && bad "$endpoint accepted the temporary init server" \
      || ok "$endpoint stays unavailable during authenticated initialization"
  done
  sql "$node" "ALTER USER 'root'@'localhost' IDENTIFIED BY 'temporary-init-password';" \
    || { bad "could not exercise init authentication refusal"; return; }
  docker exec "$node" sh -c 'mysql -uroot -ptemporary-init-password -NBe "SELECT CONCAT(CHAR(75,73,76,76,32), ID, CHAR(59)) FROM information_schema.PROCESSLIST WHERE USER=CHAR(114,111,111,116) AND ID <> CONNECTION_ID()" | mysql -uroot -ptemporary-init-password' 2>/dev/null
  for endpoint in health role; do
    docker exec "$node" wget -q -O /dev/null "http://localhost:8080/$endpoint" 2>/dev/null \
      && bad "$endpoint accepted Access denied during initialization" \
      || ok "$endpoint stays unavailable during init authentication refusal"
  done
  docker exec "$node" mysql -uroot -ptemporary-init-password -e \
    "ALTER USER 'root'@'localhost' IDENTIFIED BY '$ROOT_PW';" 2>/dev/null \
    || { bad "could not restore fixture credential"; return; }
  docker exec "$node" touch /tmp/release-init
  wait_until 120 "standalone serving health" docker exec "$node" wget -q -O /dev/null http://localhost:8080/health \
    || { bad "initialized standalone never became healthy"; dump_node_log "$node"; return; }
  docker exec "$node" mysql --protocol=TCP -h127.0.0.1 -uroot -p"$ROOT_PW" \
    -e 'CREATE DATABASE ready; CREATE TABLE ready.marker (id INT PRIMARY KEY); INSERT INTO ready.marker VALUES (1);' 2>/dev/null \
    || { bad "health passed before clients could write"; return; }
  ok "health only passes when the initialized server accepts client writes"
  sql "$node" "ALTER USER 'root'@'localhost' IDENTIFIED BY 'serving-password';" \
    || { bad "could not exercise serving authentication refusal"; return; }
  # Existing pooled sessions remain authenticated after ALTER USER; restart
  # the pool's connections by killing them from the new root session.
  docker exec "$node" sh -c 'mysql -uroot -pserving-password -NBe "SELECT CONCAT(CHAR(75,73,76,76,32), ID, CHAR(59)) FROM information_schema.PROCESSLIST WHERE USER=CHAR(114,111,111,116) AND ID <> CONNECTION_ID()" | mysql -uroot -pserving-password' 2>/dev/null
  docker exec "$node" wget -q -O /dev/null http://localhost:8080/health \
    && ok "serving database remains live after root credential changes" \
    || bad "readiness gate broke liveness after a credential change"
  docker rm -f "$node" >/dev/null
  docker volume rm "mysql-ha-e2e-vol-$node" >/dev/null
  rm -rf "$init_dir"
}

ALL_TESTS=(
  t_standalone_health_waits_for_initialization
  t_existing_database_without_root_password
  t_ha_missing_root_password_preserves_volume
  t_join_legacy_group_without_block_size_advert
  t_group_forms_and_replicates
  t_failover_on_primary_pause
  t_cold_restart_preserves_group
  t_adoption_survives_seed_disadvantaged_race
  t_fresh_members_wait_for_a_seed_they_never_met
  t_adopted_root_refuses_a_group_that_formed_without_its_data
  t_fresh_seed_starts_last
  t_fresh_simultaneous_start
  t_fresh_restarted_node_does_not_win_bootstrap
  t_fresh_restarted_node_joins_formed_group
  t_conversion_adopts_standalone_volume
  t_scale_up_to_five
  t_minority_partition_write_fence
  t_patch_skew_on_redeploy
  t_total_outage_after_failover
  t_first_seed_permanent_loss
  t_password_variable_edit_does_not_rotate
  t_coupled_password_edit_keeps_the_member_in_the_group
  t_returning_secondary_adopts_rotated_password
  t_returning_primary_adopts_rotated_password
  t_haproxy_stats_page_authenticates_remote_clients
  t_revert_to_standalone_drops_recovery_user
  t_sigterm_primary_demotes_before_exit
  t_graceful_double_stop_reforms
  t_double_stop_reforms_under_quorum_blocked_writes
  t_clean_double_stop_keeps_fence
  t_deleted_peer_unfences_bootstrap
  t_paused_peer_keeps_the_fence
  t_split_brain_fork_self_heals
  t_switchover_promotes_requested_node
  t_health_api_auth_gates_switchover
  t_wiped_primary_volume_rejoins_fresh
  t_restore_identical_datadirs
  t_boot_wedged_member_self_heals
  t_stuck_error_member_self_heals
  t_no_quorum_no_wipe
  t_mysqld_starts_with_the_malloc_thresholds
  t_pitr_archive_and_restore_to_point_in_time
  t_pitr_restore_replays_account_statements_on_the_dumped_accounts
  t_pitr_full_backup_endpoint_wakes_the_archiver
  t_pitr_full_backup_holds_ddl_and_stays_consistent
  t_pitr_restore_keeps_scheduled_events_quiet_during_replay
  t_pitr_restore_honours_utc_targets_under_a_local_timezone
  t_pitr_disable_then_reenable_ships_the_gap_late
  t_pitr_rejected_credentials_are_named_in_status
  t_pitr_malformed_archive_config_refuses_archiving_not_the_database
  t_pitr_restore_reaches_the_fulls_named_instant
  t_pitr_archive_root_belongs_to_one_service
  t_pitr_restore_never_serves_the_half_loaded_database
  t_pitr_restore_replays_a_large_single_statement
  t_pitr_restore_survives_a_stalled_full_import
  t_pitr_retention_expires_the_archive_without_breaking_restore
  t_pitr_restore_silently_stops_short_of_target
  t_binlog_expiry_silently_loses_unshipped_data
  t_conversion_cross_version_upgrade
  t_interrupted_server_upgrade_is_finished_on_boot
  t_pitr_ha_archives_from_the_primary_and_follows_switchover
  t_pitr_ha_scale_up_then_remove_the_archiver
  t_pitr_ha_revert_to_standalone_keeps_the_archive
  t_pitr_ha_failover_recovers_the_unshipped_tail_and_refuses_a_gtid_hole
  t_pitr_ha_conversion_keeps_archiving_and_restores_across_the_gtid_boundary
  t_pitr_ha_group_expiry_hole_is_reported_and_re_anchored
  t_pitr_ha_legacy_block_size_group_restores_across_the_block_jump
  t_pitr_ha_reverted_roots_full_declares_the_group_history
)

main() {
  ensure_image
  ensure_network

  local tests=("$@")
  [ ${#tests[@]} -eq 0 ] && tests=("${ALL_TESTS[@]}")

  for t in "${tests[@]}"; do
    resources
    "$t"
  done

  echo
  log "PASS=$PASS FAIL=$FAIL"
  if [ "$FAIL" -gt 0 ]; then
    for f in "${FAILED_TESTS[@]}"; do log "  failed: $f"; done
  fi
  exit "$FAIL"
}

main "$@"
