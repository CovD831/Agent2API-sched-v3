#!/usr/bin/env bash
# Zero-downtime, zero-refresh-race Blue-Green deployment script for agent2api-server.
#
# Architecture:
#   Nginx facade (127.0.0.1:3140 + admin HTTPS vhost) -> upstream a2a_active
#   upstream a2a_active includes /etc/nginx/conf.d/a2a-active-upstream.inc:
#     server 127.0.0.1:3142;   (blue  slot: hk-agent2api-blue, or legacy hk-agent2api-b11)
#     server 127.0.0.1:3143;   (green slot: hk-agent2api-green)
#
# Safety invariants:
#   1. New slot boots with AGENT2API_BG_DELAY_SECS > DRAIN_TIMEOUT_SECS + STOP_TIMEOUT_SECS
#      and AGENT2API_SKIP_ORPHAN_SWEEP=1 so it serves /v1/* immediately while running ZERO
#      proactive background writers during overlap.
#   2. Readiness gate verifies container alive + /health 200 + /api/plugins/startup booting=false
#      (no ready-pack regression) + /v1/models non-empty before touching Nginx.
#   3. Old slot receives POST /api/routing/drain {"draining":true} BEFORE Nginx reload so it stops
#      starting new background writers while in-flight SSE streams drain naturally.
#   4. Nginx switches atomically via temp file + mv + `nginx -t` + `nginx -s reload`.
#   5. Script polls old slot /api/routing/scheduler until total_inflight == 0 (2 consecutive polls)
#      before running `docker stop -t STOP_TIMEOUT_SECS` (kept stopped for --rollback).
#   6. Only after old container is confirmed stopped does new slot receive
#      POST /api/routing/drain {"releaseBgDelay":true} to wake background writers immediately.
#
# Usage:
#   blue-green-deploy.sh <docker-image> [--no-pull] [--bg-delay 240] [--drain-timeout 150]
#   blue-green-deploy.sh --rollback [--no-pull]
#   blue-green-deploy.sh --status

set -euo pipefail

BLUE_PORT="${BLUE_PORT:-3142}"
GREEN_PORT="${GREEN_PORT:-3143}"
BLUE_CONTAINER="${BLUE_CONTAINER:-hk-agent2api-blue}"
GREEN_CONTAINER="${GREEN_CONTAINER:-hk-agent2api-green}"
LEGACY_BLUE_CONTAINER="${LEGACY_BLUE_CONTAINER:-hk-agent2api-b11}"

ENV_FILE="${ENV_FILE:-/opt/agent2api/b11-runtime.env}"
DATA_DIR="${DATA_DIR:-/opt/agent2api/data}"
KEY_FILE="${KEY_FILE:-/opt/agent2api/.gateway-key}"
UPSTREAM_INC="${UPSTREAM_INC:-/etc/nginx/conf.d/a2a-active-upstream.inc}"
FACADE_URL="${FACADE_URL:-http://127.0.0.1:3140}"
LOCK_FILE="${LOCK_FILE:-/run/a2a-blue-green.lock}"

BG_DELAY_SECS="${BG_DELAY_SECS:-240}"
DRAIN_TIMEOUT_SECS="${DRAIN_TIMEOUT_SECS:-150}"
STOP_TIMEOUT_SECS="${STOP_TIMEOUT_SECS:-60}"
READY_TIMEOUT_SECS="${READY_TIMEOUT_SECS:-90}"
NO_PULL=0
MODE="deploy"
IMAGE=""

log() {
  printf '[%s] [blue-green] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"
}

die() {
  log "ERROR: $*" >&2
  exit 1
}

usage() {
  cat <<'EOF'
Usage:
  blue-green-deploy.sh <image> [--no-pull] [--bg-delay SECS] [--drain-timeout SECS] [--stop-timeout SECS]
  blue-green-deploy.sh --rollback [--no-pull]
  blue-green-deploy.sh --status
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --status)
      MODE="status"
      shift
      ;;
    --rollback)
      MODE="rollback"
      shift
      ;;
    --no-pull)
      NO_PULL=1
      shift
      ;;
    --bg-delay)
      BG_DELAY_SECS="${2:?missing value for --bg-delay}"
      shift 2
      ;;
    --drain-timeout)
      DRAIN_TIMEOUT_SECS="${2:?missing value for --drain-timeout}"
      shift 2
      ;;
    --stop-timeout)
      STOP_TIMEOUT_SECS="${2:?missing value for --stop-timeout}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    -*)
      die "Unknown flag: $1"
      ;;
    *)
      if [[ -z "$IMAGE" ]]; then
        IMAGE="$1"
      else
        die "Unexpected extra argument: $1"
      fi
      shift
      ;;
  esac
done

read_gateway_key() {
  if [[ -r "$KEY_FILE" ]]; then
    tr -d '\r\n' < "$KEY_FILE"
    return 0
  fi
  if [[ -r "$ENV_FILE" ]]; then
    awk -F= '/^AGENT2API_PROXY_API_KEY=/{sub(/^AGENT2API_PROXY_API_KEY=/,""); gsub(/\r/,""); gsub(/^["'\'']|["'\'']$/,""); print; exit}' "$ENV_FILE"
    return 0
  fi
  echo ""
}

active_port_from_nginx() {
  if [[ ! -f "$UPSTREAM_INC" ]]; then
    die "Nginx upstream include file not found: $UPSTREAM_INC"
  fi
  local port
  port="$(grep -oE '127\.0\.0\.1:(3142|3143)' "$UPSTREAM_INC" | head -n1 | cut -d: -f2 || true)"
  if [[ "$port" != "$BLUE_PORT" && "$port" != "$GREEN_PORT" ]]; then
    die "Could not parse active port ($BLUE_PORT or $GREEN_PORT) from $UPSTREAM_INC"
  fi
  echo "$port"
}

container_exists() {
  docker inspect "$1" >/dev/null 2>&1
}

container_running() {
  [[ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null || echo false)" == "true" ]]
}

container_image() {
  docker inspect -f '{{.Config.Image}}' "$1" 2>/dev/null || echo ""
}

find_running_container_for_port() {
  local port="$1"
  if [[ "$port" == "$BLUE_PORT" ]]; then
    if container_running "$BLUE_CONTAINER"; then
      echo "$BLUE_CONTAINER"
      return 0
    fi
    if container_running "$LEGACY_BLUE_CONTAINER"; then
      echo "$LEGACY_BLUE_CONTAINER"
      return 0
    fi
  else
    if container_running "$GREEN_CONTAINER"; then
      echo "$GREEN_CONTAINER"
      return 0
    fi
  fi
  echo ""
}

find_any_container_for_port() {
  local port="$1"
  if [[ "$port" == "$BLUE_PORT" ]]; then
    if container_exists "$BLUE_CONTAINER"; then
      echo "$BLUE_CONTAINER"
      return 0
    fi
    if container_exists "$LEGACY_BLUE_CONTAINER"; then
      echo "$LEGACY_BLUE_CONTAINER"
      return 0
    fi
  else
    if container_exists "$GREEN_CONTAINER"; then
      echo "$GREEN_CONTAINER"
      return 0
    fi
  fi
  echo ""
}

probe_scheduler_json() {
  local port="$1"
  local key="$2"
  if [[ -n "$key" ]]; then
    curl -fsS --max-time 4 -H "Authorization: Bearer $key" "http://127.0.0.1:${port}/api/routing/scheduler" 2>/dev/null || true
  else
    curl -fsS --max-time 4 "http://127.0.0.1:${port}/api/routing/scheduler" 2>/dev/null || true
  fi
}

probe_inflight() {
  local port="$1"
  local key="$2"
  local raw
  raw="$(probe_scheduler_json "$port" "$key")"
  if [[ -z "$raw" ]]; then
    echo "-1"
    return 0
  fi
  python3 -c '
import json, sys
try:
    d = json.loads(sys.argv[1])
    data = d.get("data", d)
    print(int(data.get("total_inflight", -1)))
except Exception:
    print(-1)
' "$raw"
}

probe_plugins_startup() {
  # Output: "<booting> <ready_count> <pending_count> <failed_count>"
  local port="$1"
  local key="$2"
  local raw
  raw="$(curl -fsS --max-time 5 -H "Authorization: Bearer $key" "http://127.0.0.1:${port}/api/plugins/startup" 2>/dev/null || true)"
  if [[ -z "$raw" ]]; then
    echo "err 0 0 0"
    return 0
  fi
  python3 -c '
import json, sys
try:
    d = json.loads(sys.argv[1])
    data = d.get("data", d)
    booting = "true" if data.get("booting", True) else "false"
    packs = data.get("packs") or []
    ready = pending = failed = 0
    for p in packs:
        st = (p.get("startup") or {})
        phase = str(st.get("phase") or "").lower()
        if phase == "ready":
            ready += 1
        elif phase in ("starting", "loading", "registering", "pending"):
            pending += 1
        elif phase in ("failed", "blocked", "error"):
            failed += 1
    print(f"{booting} {ready} {pending} {failed}")
except Exception:
    print("err 0 0 0")
' "$raw"
}

probe_models_count() {
  local port="$1"
  local key="$2"
  local raw
  raw="$(curl -fsS --max-time 5 -H "Authorization: Bearer $key" "http://127.0.0.1:${port}/v1/models" 2>/dev/null || true)"
  if [[ -z "$raw" ]]; then
    echo "-1"
    return 0
  fi
  python3 -c '
import json, sys
try:
    d = json.loads(sys.argv[1])
    arr = d.get("data")
    print(len(arr) if isinstance(arr, list) else -1)
except Exception:
    print(-1)
' "$raw"
}

post_drain_api() {
  local port="$1"
  local key="$2"
  local payload="$3"
  local resp code
  resp="$(curl -sS --max-time 5 -w '\n%{http_code}' \
    -X POST \
    -H "Authorization: Bearer $key" \
    -H "Content-Type: application/json" \
    -d "$payload" \
    "http://127.0.0.1:${port}/api/routing/drain" 2>/dev/null || printf '\n000')"
  code="$(printf '%s\n' "$resp" | tail -n1)"
  echo "$code"
}

show_status() {
  local key active_port
  key="$(read_gateway_key)"
  active_port="$(active_port_from_nginx)"
  echo "=== Blue-Green Status ==="
  echo "Nginx upstream ($UPSTREAM_INC): $(tr -d '\n' < "$UPSTREAM_INC")"
  echo "Active port: $active_port"
  for slot in "blue:$BLUE_PORT:$BLUE_CONTAINER" "legacy:$BLUE_PORT:$LEGACY_BLUE_CONTAINER" "green:$GREEN_PORT:$GREEN_CONTAINER"; do
    IFS=: read -r label port cname <<< "$slot"
    if container_exists "$cname"; then
      local state img inflight lifecycle
      state="$(docker inspect -f '{{.State.Status}}' "$cname")"
      img="$(container_image "$cname")"
      inflight="n/a"
      lifecycle=""
      if [[ "$state" == "running" ]]; then
        local raw
        raw="$(probe_scheduler_json "$port" "$key")"
        if [[ -n "$raw" ]]; then
          inflight="$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]).get("data",{}); print(d.get("total_inflight","?"))' "$raw" 2>/dev/null || echo "?")"
          lifecycle="$(python3 -c 'import json,sys; lc=json.loads(sys.argv[1]).get("data",{}).get("lifecycle"); print(json.dumps(lc) if lc else "legacy")' "$raw" 2>/dev/null || echo "")"
        fi
      fi
      printf '  %-7s %-22s port=%-4s state=%-8s inflight=%-4s image=%s lifecycle=%s\n' \
        "$label" "$cname" "$port" "$state" "$inflight" "$img" "$lifecycle"
    fi
  done
}

if [[ "$MODE" == "status" ]]; then
  show_status
  exit 0
fi

# Acquire exclusive deployment lock.
mkdir -p "$(dirname "$LOCK_FILE")"
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  die "Another blue-green deployment is already running (lock: $LOCK_FILE)"
fi

KEY="$(read_gateway_key)"
[[ -n "$KEY" ]] || die "Gateway API key not found in $KEY_FILE or $ENV_FILE"
[[ -r "$ENV_FILE" ]] || die "Runtime env file not readable: $ENV_FILE"
[[ -d "$DATA_DIR" ]] || die "Data directory not found: $DATA_DIR"

OLD_PORT="$(active_port_from_nginx)"
if [[ "$OLD_PORT" == "$BLUE_PORT" ]]; then
  OLD_SLOT="blue"
  NEW_SLOT="green"
  NEW_PORT="$GREEN_PORT"
  NEW_CONTAINER="$GREEN_CONTAINER"
else
  OLD_SLOT="green"
  NEW_SLOT="blue"
  NEW_PORT="$BLUE_PORT"
  NEW_CONTAINER="$BLUE_CONTAINER"
fi

OLD_CONTAINER="$(find_running_container_for_port "$OLD_PORT")"

if [[ "$MODE" == "rollback" ]]; then
  PREV_CONTAINER="$(find_any_container_for_port "$NEW_PORT")"
  [[ -n "$PREV_CONTAINER" ]] || die "No previous container found in inactive slot ($NEW_SLOT / port $NEW_PORT) to roll back to"
  IMAGE="$(container_image "$PREV_CONTAINER")"
  [[ -n "$IMAGE" ]] || die "Could not inspect image of rollback container $PREV_CONTAINER"
  NO_PULL=1
  log "Rollback mode: restoring image $IMAGE from $PREV_CONTAINER into slot $NEW_SLOT (port $NEW_PORT)"
else
  [[ -n "$IMAGE" ]] || { usage; die "Missing required <docker-image> argument"; }
fi

# Enforce mathematical non-overlap invariant: drain_timeout + stop_timeout < bg_delay_secs.
MIN_SAFE_BG_DELAY=$(( DRAIN_TIMEOUT_SECS + STOP_TIMEOUT_SECS + 30 ))
if (( BG_DELAY_SECS < MIN_SAFE_BG_DELAY )); then
  log "Adjusting BG_DELAY_SECS from $BG_DELAY_SECS to $MIN_SAFE_BG_DELAY so drain($DRAIN_TIMEOUT_SECS)+stop($STOP_TIMEOUT_SECS) < bg_delay"
  BG_DELAY_SECS="$MIN_SAFE_BG_DELAY"
fi

log "Plan: active=${OLD_SLOT}:${OLD_PORT} (${OLD_CONTAINER:-none}) -> target=${NEW_SLOT}:${NEW_PORT} (${NEW_CONTAINER}) image=${IMAGE}"
log "Safety: bg_delay=${BG_DELAY_SECS}s drain_timeout=${DRAIN_TIMEOUT_SECS}s stop_timeout=${STOP_TIMEOUT_SECS}s"

# Capture baseline metrics from active slot for readiness regression checks.
BASELINE_READY_PACKS=0
BASELINE_MODELS=0
if [[ -n "$OLD_CONTAINER" ]]; then
  read -r _old_boot BASELINE_READY_PACKS _old_pend _old_fail <<< "$(probe_plugins_startup "$OLD_PORT" "$KEY")"
  BASELINE_MODELS="$(probe_models_count "$OLD_PORT" "$KEY")"
  [[ "$BASELINE_MODELS" =~ ^[0-9]+$ ]] || BASELINE_MODELS=0
  log "Active baseline: ready_packs=${BASELINE_READY_PACKS}, models=${BASELINE_MODELS}, inflight=$(probe_inflight "$OLD_PORT" "$KEY")"
fi

if [[ "$NO_PULL" -eq 0 ]]; then
  log "Pulling image $IMAGE ..."
  docker pull "$IMAGE"
fi

# Ensure target port is not occupied by an unexpected running container.
if ss -tln "( sport = :$NEW_PORT )" | tail -n +2 | grep -q LISTEN; then
  die "Target port 127.0.0.1:$NEW_PORT is already listening! Inspect running processes before deploying."
fi

# Clean up any stale STOPPED containers belonging to the target slot.
if container_exists "$NEW_CONTAINER"; then
  container_running "$NEW_CONTAINER" && die "Target container $NEW_CONTAINER is unexpectedly running!"
  log "Removing stopped target-slot container $NEW_CONTAINER"
  docker rm "$NEW_CONTAINER" >/dev/null
fi
if [[ "$NEW_SLOT" == "blue" ]] && container_exists "$LEGACY_BLUE_CONTAINER"; then
  if ! container_running "$LEGACY_BLUE_CONTAINER"; then
    log "Removing stopped legacy container $LEGACY_BLUE_CONTAINER"
    docker rm "$LEGACY_BLUE_CONTAINER" >/dev/null
  fi
fi

# Build sanitized env file (strip CR and overridden keys).
CLEAN_ENV="$(mktemp /tmp/a2a-bg-env.XXXXXX)"
trap 'rm -f "$CLEAN_ENV"' EXIT
chmod 600 "$CLEAN_ENV"
tr -d '\r' < "$ENV_FILE" | grep -Ev '^(AGENT2API_PROXY_PORT|AGENT2API_HOST|AGENT2API_BG_DELAY_SECS|AGENT2API_STANDBY|AGENT2API_SKIP_ORPHAN_SWEEP|)$' > "$CLEAN_ENV"

log "Starting $NEW_CONTAINER on 127.0.0.1:$NEW_PORT (AGENT2API_BG_DELAY_SECS=$BG_DELAY_SECS) ..."
docker run -d \
  --name "$NEW_CONTAINER" \
  --network host \
  --restart unless-stopped \
  --stop-timeout "$STOP_TIMEOUT_SECS" \
  --env-file "$CLEAN_ENV" \
  -e "AGENT2API_HOST=127.0.0.1" \
  -e "AGENT2API_PROXY_PORT=$NEW_PORT" \
  -e "AGENT2API_SKIP_ORPHAN_SWEEP=1" \
  -e "AGENT2API_BG_DELAY_SECS=$BG_DELAY_SECS" \
  -v "$DATA_DIR:/data" \
  "$IMAGE" >/dev/null

abort_new_container() {
  local reason="$1"
  log "ABORTING cutover: $reason"
  log "--- Last 60 lines of $NEW_CONTAINER logs ---"
  docker logs --tail 60 "$NEW_CONTAINER" 2>&1 || true
  log "--- Removing failed container $NEW_CONTAINER ---"
  docker rm -f "$NEW_CONTAINER" >/dev/null 2>&1 || true
  exit 1
}

# Strict 4-layer readiness gate.
MIN_MODELS=1
if (( BASELINE_MODELS > 10 )); then
  MIN_MODELS=$(( BASELINE_MODELS - 10 ))
fi
log "Waiting for readiness gate (timeout=${READY_TIMEOUT_SECS}s, need booting=false, ready_packs>=${BASELINE_READY_PACKS}, models>=${MIN_MODELS}) ..."
READY_OK=0
DEADLINE=$(( $(date +%s) + READY_TIMEOUT_SECS ))
while (( $(date +%s) < DEADLINE )); do
  if ! container_running "$NEW_CONTAINER"; then
    abort_new_container "Container $NEW_CONTAINER exited prematurely during startup"
  fi
  health_code="$(curl -sS --max-time 3 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${NEW_PORT}/health" 2>/dev/null || echo 000)"
  if [[ "$health_code" == "200" ]]; then
    read -r booting ready_packs pending_packs failed_packs <<< "$(probe_plugins_startup "$NEW_PORT" "$KEY")"
    models_cnt="$(probe_models_count "$NEW_PORT" "$KEY")"
    if [[ "$booting" == "false" && "$pending_packs" == "0" && "$models_cnt" =~ ^[0-9]+$ ]]; then
      if (( ready_packs >= BASELINE_READY_PACKS && models_cnt >= MIN_MODELS )); then
        log "Readiness PASSED: health=200, booting=false, ready_packs=${ready_packs} (failed=${failed_packs}), models=${models_cnt}"
        READY_OK=1
        break
      fi
    fi
  fi
  sleep 2
done

if [[ "$READY_OK" -ne 1 ]]; then
  abort_new_container "Timed out waiting for readiness gate on 127.0.0.1:$NEW_PORT"
fi

# Verify scheduler probe on new slot & check bgDelayActive.
NEW_SCHED_RAW="$(probe_scheduler_json "$NEW_PORT" "$KEY")"
[[ -n "$NEW_SCHED_RAW" ]] || abort_new_container "New slot /api/routing/scheduler did not respond"
NEW_LIFECYCLE="$(python3 -c 'import json,sys; print(json.dumps(json.loads(sys.argv[1]).get("data",{}).get("lifecycle")))' "$NEW_SCHED_RAW" 2>/dev/null || echo "null")"
log "New slot scheduler OK; lifecycle=$NEW_LIFECYCLE"

# Step A: Tell old slot to enter drain mode (stop starting new background writers) BEFORE Nginx cutover.
OLD_DRAIN_API_SUPPORTED=0
if [[ -n "$OLD_CONTAINER" ]]; then
  drain_code="$(post_drain_api "$OLD_PORT" "$KEY" '{"draining":true}')"
  if [[ "$drain_code" == "200" ]]; then
    OLD_DRAIN_API_SUPPORTED=1
    log "Old slot ($OLD_CONTAINER) entered draining=true (HTTP 200)"
  else
    log "Old slot ($OLD_CONTAINER) /api/routing/drain returned HTTP $drain_code (expected on legacy image; continuing)"
  fi
fi

# Step B: Atomic Nginx upstream switch + test + reload.
BACKUP_INC="$(mktemp /tmp/a2a-upstream-bak.XXXXXX)"
cp "$UPSTREAM_INC" "$BACKUP_INC"
TMP_INC="$(dirname "$UPSTREAM_INC")/.a2a-active-upstream.inc.tmp.$$"
printf 'server 127.0.0.1:%s;\n' "$NEW_PORT" > "$TMP_INC"
mv "$TMP_INC" "$UPSTREAM_INC"

if ! nginx -t >/dev/null 2>&1; then
  log "ERROR: nginx -t failed! Restoring previous upstream immediately."
  mv "$BACKUP_INC" "$UPSTREAM_INC"
  if [[ "$OLD_DRAIN_API_SUPPORTED" -eq 1 ]]; then
    post_drain_api "$OLD_PORT" "$KEY" '{"draining":false}' >/dev/null || true
  fi
  abort_new_container "nginx -t validation failed"
fi

if ! nginx -s reload; then
  log "ERROR: nginx -s reload failed! Restoring previous upstream immediately."
  mv "$BACKUP_INC" "$UPSTREAM_INC"
  nginx -s reload || true
  if [[ "$OLD_DRAIN_API_SUPPORTED" -eq 1 ]]; then
    post_drain_api "$OLD_PORT" "$KEY" '{"draining":false}' >/dev/null || true
  fi
  abort_new_container "nginx -s reload failed"
fi
rm -f "$BACKUP_INC"
log "Nginx reloaded atomically: active upstream is now 127.0.0.1:$NEW_PORT ($NEW_CONTAINER)"

# Immediate post-cutover facade check.
facade_code="$(curl -sS --max-time 4 -o /dev/null -w '%{http_code}' "${FACADE_URL}/health" 2>/dev/null || echo 000)"
log "Facade check ${FACADE_URL}/health -> HTTP $facade_code"

# Step C: Passively drain old slot until total_inflight == 0 (2 consecutive quiet polls).
if [[ -n "$OLD_CONTAINER" ]]; then
  log "Draining old slot $OLD_CONTAINER (port $OLD_PORT, timeout=${DRAIN_TIMEOUT_SECS}s) ..."
  DRAIN_DEADLINE=$(( $(date +%s) + DRAIN_TIMEOUT_SECS ))
  QUIET_STREAK=0
  while (( $(date +%s) < DRAIN_DEADLINE )); do
    inf="$(probe_inflight "$OLD_PORT" "$KEY")"
    tcp_est="$(ss -tn state established "( sport = :$OLD_PORT )" | tail -n +2 | wc -l | tr -d ' ')"
    log "  draining $OLD_CONTAINER: total_inflight=$inf, established_tcp=$tcp_est"
    if [[ "$inf" == "0" ]]; then
      QUIET_STREAK=$(( QUIET_STREAK + 1 ))
      if (( QUIET_STREAK >= 2 )); then
        log "Old slot $OLD_CONTAINER drained cleanly to 0 inflight!"
        break
      fi
    else
      QUIET_STREAK=0
    fi
    sleep 2
  done

  if (( QUIET_STREAK < 2 )); then
    log "WARNING: Drain timeout (${DRAIN_TIMEOUT_SECS}s) reached; issuing graceful docker stop -t $STOP_TIMEOUT_SECS $OLD_CONTAINER"
  else
    log "Stopping drained container $OLD_CONTAINER (kept stopped for --rollback) ..."
  fi
  docker stop -t "$STOP_TIMEOUT_SECS" "$OLD_CONTAINER" >/dev/null

  # Verify old container is genuinely stopped before releasing new slot's background writers.
  if container_running "$OLD_CONTAINER"; then
    die "Old container $OLD_CONTAINER is still running after docker stop! Leaving new slot bg delay active."
  fi
  log "Confirmed $OLD_CONTAINER is stopped."
fi

# Step D: Release background-writer delay on new active slot now that old slot is confirmed exited.
rel_code="$(post_drain_api "$NEW_PORT" "$KEY" '{"releaseBgDelay":true}')"
if [[ "$rel_code" == "200" ]]; then
  log "Released background-writer delay on $NEW_CONTAINER (HTTP 200); single-writer ownership transferred cleanly."
else
  log "Notice: /api/routing/drain releaseBgDelay returned HTTP $rel_code (background writers will start automatically when timer expires)"
fi

log "Blue-Green cutover COMPLETE. Current status:"
show_status
