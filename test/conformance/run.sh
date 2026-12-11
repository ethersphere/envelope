#!/usr/bin/env bash
# Copyright 2026 The Swarm Authors. All rights reserved.
# Use of this source code is governed by a BSD-style
# license that can be found in the LICENSE file.
#
# Start an isolated node with the envelope, run the conformance suite against
# one of its APIs, and stop the node.
#
#   test/conformance/run.sh bee        # the suite against bee's own API
#   test/conformance/run.sh envelope   # the suite against the envelope API
#
# The node is ultra-light with no bootnode: no peers, no chain, no stamps. It
# lists one CORS origin (CORS_ALLOWED_ORIGIN, default https://allowed.example),
# which the CORS tests use through BEE_CORS_ALLOWED_ORIGIN. Its
# ports differ from the defaults, so a node you already run is not disturbed.
# Needs the binary from `make binary` (or ENVELOPE_BIN).
set -euo pipefail

target=${1:?usage: $0 bee|envelope}
bin=${ENVELOPE_BIN:-dist/envelope}
bee_addr=${BEE_ADDR:-127.0.0.1:21633}
env_addr=${ENVELOPE_ADDR:-127.0.0.1:21733}
p2p_addr=${P2P_ADDR:-127.0.0.1:21634}
workdir=${WORKDIR:-$(mktemp -d)}
cors_origin=${CORS_ALLOWED_ORIGIN:-https://allowed.example}
log=${NODE_LOG:-$workdir/node.log}
# Remove what the run leaves behind, but keep the log for inspection.
cleanup() {
	rm -rf "$workdir/data"
	[ -n "${WORKDIR:-}" ] || [ "$(dirname "$log")" = "$workdir" ] || rmdir "$workdir" 2>/dev/null || true
}

case $target in
bee) url=http://$bee_addr ;;
envelope) url=http://$env_addr ;;
*)
	echo "unknown target $target: want bee or envelope" >&2
	exit 2
	;;
esac

[ -x "$bin" ] || {
	echo "$bin not found: run make binary first" >&2
	exit 2
}

"$bin" start \
	--data-dir "$workdir/data" --password conformance \
	--node-mode ultra-light --bootnode "" \
	--api-addr "$bee_addr" --p2p-addr "$p2p_addr" \
	--envelope-api-addr "$env_addr" \
	--cors-allowed-origins "$cors_origin" \
	--verbosity debug >"$log" 2>&1 &
node=$!
trap 'kill $node 2>/dev/null; wait $node 2>/dev/null || true; cleanup' EXIT

echo "node log: $log"
for _ in $(seq 1 120); do
	if curl -sf "http://$bee_addr/readiness" >/dev/null && curl -sf "http://$env_addr/health" >/dev/null; then
		break
	fi
	if ! kill -0 $node 2>/dev/null; then
		echo "node exited before it was ready:" >&2
		tail -n 50 "$log" >&2
		exit 1
	fi
	sleep 1
done
curl -sf "http://$env_addr/health" >/dev/null || {
	echo "node not ready after 120s:" >&2
	tail -n 50 "$log" >&2
	exit 1
}

echo "running the conformance suite against $target ($url)"
BEE_API_URL=$url BEE_CORS_ALLOWED_ORIGIN=$cors_origin make test-conformance
