#!/usr/bin/env bash
# Starts a Hive Metastore in Docker, runs the live tests against it and
# tears it down again, once per Hive version.
#
#   scripts/live_test.sh                  # Hive 4.0.1
#   scripts/live_test.sh 3.1.3 4.0.1 4.2.1
#
# The metastore listens on 127.0.0.1:${HMS_PORT:-19083}; the compose
# project is "hmsmcp".
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
port="${HMS_PORT:-19083}"
compose=(docker compose -p hmsmcp -f "$root/docker/compose.yml")
versions=("$@")
[ ${#versions[@]} -eq 0 ] && versions=(4.0.1)

down() { "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true; }
trap down EXIT

status=0
for version in "${versions[@]}"; do
  platform=""
  # The 3.x images are published for linux/amd64 only.
  [[ "$version" == 3.* ]] && platform="linux/amd64"
  echo "==> Hive Metastore $version"
  down
  if ! HIVE_VERSION="$version" HIVE_PLATFORM="$platform" HMS_PORT="$port" \
      "${compose[@]}" up -d --wait --wait-timeout 300; then
    "${compose[@]}" logs --tail 80
    status=1
    continue
  fi
  if ! (cd "$root" && HMS_URI="thrift://127.0.0.1:$port" uv run pytest -m live tests/test_live.py -v); then
    status=1
  fi
done
exit $status
