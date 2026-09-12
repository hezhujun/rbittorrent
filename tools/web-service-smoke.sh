#!/bin/sh
set -eu

project_directory=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
temporary_directory=$(mktemp -d "${TMPDIR:-/tmp}/rbittorrent-web-smoke.XXXXXX")
download_directory="$temporary_directory/downloads"
service_log="$temporary_directory/service.log"
web_log="$temporary_directory/web.log"
response_body="$temporary_directory/response.json"
task_id=270e7f772a34ab06c6804006965aa61215f48349
v2_task_id=
service_pid=
web_pid=

cleanup() {
  if [ -n "$web_pid" ]; then
    kill "$web_pid" 2>/dev/null || true
    wait "$web_pid" 2>/dev/null || true
  fi
  if [ -n "$service_pid" ]; then
    kill "$service_pid" 2>/dev/null || true
    wait "$service_pid" 2>/dev/null || true
  fi
  rm -rf -- "$temporary_directory"
}
trap cleanup EXIT INT TERM

fail() {
  message=$1
  printf '%s\n' "web-service smoke failed: $message" >&2
  printf '%s\n' '--- service log ---' >&2
  tail -40 "$service_log" >&2 || true
  printf '%s\n' '--- web log ---' >&2
  tail -40 "$web_log" >&2 || true
  exit 1
}

wait_for_url() {
  url=$1
  attempts=0
  while [ "$attempts" -lt 60 ]; do
    if curl --fail --silent --output /dev/null --max-time 2 "$url"; then
      return 0
    fi
    attempts=$((attempts + 1))
    sleep 0.25
  done
  return 1
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || fail "required command is missing: $1"
}

require_free_port() {
  port=$1
  node -e '
    const server = require("node:net").createServer();
    server.once("error", () => process.exit(1));
    server.listen({ host: "127.0.0.1", port: Number(process.argv[1]), exclusive: true }, () => {
      server.close();
    });
  ' "$port" || fail "127.0.0.1:$port is already in use"
}

start_service() {
  "$project_directory/target/debug/rbittorrent-service" \
    --listen 127.0.0.1:3000 \
    --dht-listen 127.0.0.1:0 \
    --dht-bootstrap 127.0.0.1:9 \
    --download-directory "$download_directory" >>"$service_log" 2>&1 &
  service_pid=$!
  wait_for_url http://127.0.0.1:3000/api/v1/health || fail 'service did not become ready'
}

stop_service() {
  kill -INT "$service_pid" 2>/dev/null || fail 'service process was not running'
  wait "$service_pid" || fail 'service did not stop cleanly'
  service_pid=
}

cd "$project_directory"
: >"$service_log"
: >"$web_log"
for required_command in cargo curl node npm; do
  require_command "$required_command"
done
require_free_port 3000
require_free_port 5173
cargo build --bin rbittorrent-service >>"$service_log" 2>&1 || fail 'service build failed'
start_service

(cd web && npm run dev) >"$web_log" 2>&1 &
web_pid=$!
wait_for_url http://127.0.0.1:5173/ || fail 'web server did not become ready'
curl --fail --silent --show-error --max-time 5 \
  http://127.0.0.1:5173/ >"$response_body" || fail 'web page request failed'
grep -F 'aria-label="Mobile console pages"' "$response_body" >/dev/null || \
  fail 'mobile page navigation is missing'
for page in 'href="/"' 'href="/discovery"' 'href="/settings"'; do
  grep -F "$page" "$response_body" >/dev/null || \
    fail "navigation link is missing: $page"
done
curl --fail --silent --show-error --max-time 5 \
  http://127.0.0.1:5173/discovery >"$response_body" || fail 'discovery page request failed'
grep -F 'id="discovery-title"' "$response_body" >/dev/null || fail 'discovery page content missing'
curl --fail --silent --show-error --max-time 5 \
  http://127.0.0.1:5173/settings >"$response_body" || fail 'settings page request failed'
grep -F 'id="service-settings"' "$response_body" >/dev/null || fail 'settings page content missing'

curl --fail --silent --max-time 5 http://127.0.0.1:5173/api/v1/discovery >"$response_body" || fail 'discovery proxy failed'
grep -F '"items":[]' "$response_body" >/dev/null || fail 'discovery catalogue was not empty'
status=$(curl --silent --output "$response_body" --write-out '%{http_code}' --max-time 5 --request PUT --header 'Content-Type: application/json' --data '{"enabled":false}' http://127.0.0.1:5173/api/v1/discovery/status)
[ "$status" = 204 ] || fail 'discovery pause failed'

status=$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --max-time 10 --request PUT --header 'Content-Type: application/json' \
  --data '{"publicTrackers":[" https://tracker.example/announce ","udp://tracker.example:6969/announce","https://tracker.example/announce"],"autoResumeInterrupted":true}' \
  http://127.0.0.1:5173/api/v1/settings)
[ "$status" = 200 ] || fail "public tracker settings update returned HTTP $status"
grep -F '"publicTrackers":["https://tracker.example/announce","udp://tracker.example:6969/announce"]' "$response_body" >/dev/null || \
  fail 'public tracker settings were not normalized'
grep -F '"autoResumeInterrupted":true' "$response_body" >/dev/null || \
  fail 'automatic interrupted task recovery was not enabled'

stop_service
start_service
curl --fail --silent --max-time 5 http://127.0.0.1:5173/api/v1/discovery/status >"$response_body" || fail 'discovery status after restart failed'
grep -F '"enabled":false' "$response_body" >/dev/null || fail 'discovery pause was not persisted'
curl --fail --silent --show-error --max-time 5 \
  http://127.0.0.1:5173/api/v1/settings >"$response_body" || \
  fail 'restored settings request failed'
grep -F '"publicTrackers":["https://tracker.example/announce","udp://tracker.example:6969/announce"]' "$response_body" >/dev/null || \
  fail 'public tracker settings were not restored after service restart'
grep -F '"autoResumeInterrupted":true' "$response_body" >/dev/null || \
  fail 'automatic interrupted task recovery setting was not restored'

for batch_action in stop restart; do
  status=$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
    --max-time 10 --request POST --header 'Content-Type: application/json' \
    "http://127.0.0.1:5173/api/v1/torrents/$batch_action")
  [ "$status" = 204 ] || fail "empty batch $batch_action returned HTTP $status"
done

status=$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --max-time 10 --request POST \
  http://127.0.0.1:5173/api/v1/torrents/stop)
[ "$status" = 415 ] || fail "batch stop without JSON Content-Type returned HTTP $status"
grep -F '"code":"unsupported_media_type"' "$response_body" >/dev/null || \
  fail 'batch stop without JSON Content-Type did not return the structured error code'

printf '%s\n' 'd8:announce27:http://127.0.0.1:1/announce4:infod6:lengthi0e4:name9:empty.bin12:piece lengthi16384e6:pieces0:ee' >"$temporary_directory/invalid.torrent"
status=$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --max-time 10 --request POST --header 'Content-Type: application/x-bittorrent' \
  --data-binary "@$temporary_directory/invalid.torrent" \
  http://127.0.0.1:5173/api/v1/torrents/upload)
[ "$status" = 400 ] || fail "invalid upload returned HTTP $status"
grep -F '"code":"invalid_torrent_file"' "$response_body" >/dev/null || \
  fail 'invalid upload did not return the structured error code'

status=$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --max-time 40 --request POST --header 'Content-Type: application/x-bittorrent' \
  --data-binary @tools/bep03-lab/bep03-fixture.torrent \
  http://127.0.0.1:5173/api/v1/torrents/upload)
[ "$status" = 201 ] || fail "valid upload returned HTTP $status"
grep -F "\"id\":\"$task_id\"" "$response_body" >/dev/null || \
  fail 'valid upload returned an unexpected task id'

attempts=0
while [ "$attempts" -lt 60 ]; do
  curl --fail --silent --show-error --max-time 5 \
    http://127.0.0.1:5173/api/v1/torrents >"$response_body" || fail 'task list request failed'
  if grep -F '"status":"failed"' "$response_body" >/dev/null; then
    break
  fi
  attempts=$((attempts + 1))
  sleep 0.25
done
[ "$attempts" -lt 60 ] || fail 'uploaded fixture did not enter failed state'

stop_service
start_service
curl --fail --silent --show-error --max-time 5 \
  http://127.0.0.1:5173/api/v1/torrents >"$response_body" || fail 'restored v1 list request failed'
grep -F "\"id\":\"$task_id\"" "$response_body" >/dev/null || \
  fail 'v1 task was not restored after service restart'
grep -F '"status":"stopped"' "$response_body" >/dev/null || \
  fail 'restored v1 task is not stopped'

status=$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --max-time 10 --request DELETE \
  "http://127.0.0.1:5173/api/v1/torrents/$task_id")
[ "$status" = 204 ] || fail "remove returned HTTP $status"

curl --fail --silent --show-error --max-time 5 \
  http://127.0.0.1:5173/api/v1/torrents >"$response_body" || fail 'final list request failed'
[ "$(tr -d '[:space:]' <"$response_body")" = '[]' ] || fail 'task list is not empty after remove'
[ "$(tr -d '[:space:]' <"$download_directory/.rbittorrent/files.json")" = '{}' ] || \
  fail 'v1 manifest is not empty after remove'
[ "$(tr -d '[:space:]' <"$download_directory/.rbittorrent/managed-sources.json")" = '{}' ] || \
  fail 'managed source registry is not empty after remove'

v2_task_id=$(node tools/web-smoke-v2-fixture.mjs "$temporary_directory/v2.torrent")
status=$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --max-time 40 --request POST --header 'Content-Type: application/x-bittorrent' \
  --data-binary "@$temporary_directory/v2.torrent" \
  http://127.0.0.1:5173/api/v1/torrents/upload)
[ "$status" = 201 ] || fail "pure v2 upload returned HTTP $status"
grep -F "\"id\":\"$v2_task_id\"" "$response_body" >/dev/null || \
  fail 'pure v2 upload returned an unexpected task id'
[ "${#v2_task_id}" = 64 ] || fail 'pure v2 task id is not 64 hexadecimal characters'
case "$v2_task_id" in
  *[!0-9a-f]*) fail 'pure v2 task id is not lowercase hexadecimal' ;;
esac

attempts=0
while [ "$attempts" -lt 60 ]; do
  curl --fail --silent --show-error --max-time 5 \
    http://127.0.0.1:5173/api/v1/torrents >"$response_body" || fail 'pure v2 list request failed'
  if grep -F '"status":"failed"' "$response_body" >/dev/null; then
    break
  fi
  attempts=$((attempts + 1))
  sleep 0.25
done
[ "$attempts" -lt 60 ] || fail 'pure v2 fixture did not enter failed state'
[ -f "$download_directory/.rbittorrent/$v2_task_id.v2.json" ] || \
  fail 'pure v2 checkpoint was not created'

stop_service
start_service
curl --fail --silent --show-error --max-time 5 \
  http://127.0.0.1:5173/api/v1/torrents >"$response_body" || fail 'restored v2 list request failed'
grep -F "\"id\":\"$v2_task_id\"" "$response_body" >/dev/null || \
  fail 'pure v2 task was not restored after service restart'
grep -F '"status":"stopped"' "$response_body" >/dev/null || \
  fail 'restored pure v2 task is not stopped'

status=$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --max-time 10 --request DELETE \
  "http://127.0.0.1:5173/api/v1/torrents/$v2_task_id")
[ "$status" = 204 ] || fail "pure v2 remove returned HTTP $status"
[ ! -e "$download_directory/.rbittorrent/$v2_task_id.v2.json" ] || \
  fail 'pure v2 checkpoint still exists after remove'

curl --fail --silent --show-error --max-time 5 \
  http://127.0.0.1:5173/api/v1/torrents >"$response_body" || fail 'final v2 list request failed'
[ "$(tr -d '[:space:]' <"$response_body")" = '[]' ] || \
  fail 'task list is not empty after pure v2 remove'

printf '%s\n' 'web-service smoke passed'
