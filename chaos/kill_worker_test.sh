#!/usr/bin/env bash
# Run only against the repository's single-worker local Docker Compose fixture.
set -euo pipefail
cd "$(dirname "$0")/.."
source ./fixtures.sh
node chaos/kill_worker.mjs
