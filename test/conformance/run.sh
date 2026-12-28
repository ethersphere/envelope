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
#   test/conformance/run.sh envelope-split
#                                      # the suite against an envelope that
#                                      # runs as its own process, next to a
#                                      # bee node (BEE_BIN) it calls over the
#                                      # chunk RPC
#   HOLD=1 test/conformance/run.sh envelope
#                                      # start the same node, print its
#                                      # endpoints, and keep it up for manual
#                                      # tests until Ctrl-C (make dev-node)
#
# By default the node is ultra-light with no bootnode: no peers, no chain, no
# stamps, so the tests that upload skip.
#
# With GETH set to a geth binary, the node also gets a postage batch and a
# funded account, and the tests that upload and buy batches run too. The
# script starts a geth dev chain, deploys the real BZZ token and PostageStamp
# contract with ./devchain (bee's testnet bytecode), funds the node's address
# with ETH and BZZ, deploys a stub contract that answers every call with
# zeros (no stake) for staking, and starts a light node on a made-up network
# that uses them. The upload batch comes from a postage snapshot written by
# ./gensnap for this node's key, so the node owns it and it never expires; it
# is not on the contract, so only uploads use it. Nothing leaves the
# machine: no real chain, funds or keys.
#
# The node lists one CORS origin (CORS_ALLOWED_ORIGIN, default
# https://allowed.example), which the CORS tests use through
# BEE_CORS_ALLOWED_ORIGIN. Its ports differ from the defaults, so a node you
# already run is not disturbed. Needs the binary from `make binary` (or
# ENVELOPE_BIN).
set -euo pipefail

target=${1:?usage: $0 bee|envelope|envelope-split}
bin=${ENVELOPE_BIN:-dist/envelope}
bee_bin=${BEE_BIN:-../bee/dist/bee}
bee_addr=${BEE_ADDR:-127.0.0.1:21633}
env_addr=${ENVELOPE_ADDR:-127.0.0.1:21733}
p2p_addr=${P2P_ADDR:-127.0.0.1:21634}
workdir=${WORKDIR:-$(mktemp -d)}
cors_origin=${CORS_ALLOWED_ORIGIN:-https://allowed.example}
log=${NODE_LOG:-$workdir/node.log}
geth=${GETH:-}
geth_addr=${GETH_ADDR:-127.0.0.1:21545}
geth_log=${GETH_LOG:-$workdir/geth.log}
password=conformance
# Remove what the run leaves behind, but keep the log for inspection.
cleanup() {
	rm -rf "$workdir/data" "$workdir/chain" "$workdir/snapshot.ndjson"
	[ -n "${WORKDIR:-}" ] || rmdir "$workdir" 2>/dev/null || true
}

case $target in
bee) url=http://$bee_addr ;;
envelope | envelope-split) url=http://$env_addr ;;
*)
	echo "unknown target $target: want bee, envelope or envelope-split" >&2
	exit 2
	;;
esac

if [ "$target" = envelope-split ]; then
	[ -x "$bee_bin" ] || {
		echo "$bee_bin not found: run make binary in the bee repository first" >&2
		exit 2
	}
fi
[ -x "$bin" ] || {
	echo "$bin not found: run make binary first" >&2
	exit 2
}

node=
api= # the envelope process, for envelope-split
chain=
stop() {
	# Either may have exited already, so neither kill nor wait may fail here.
	[ -z "$api" ] || { kill "$api" 2>/dev/null || true; wait "$api" 2>/dev/null || true; }
	[ -z "$node" ] || { kill "$node" 2>/dev/null || true; wait "$node" 2>/dev/null || true; }
	[ -z "$chain" ] || { kill "$chain" 2>/dev/null || true; wait "$chain" 2>/dev/null || true; }
	cleanup
}
trap stop EXIT

# rpc METHOD PARAMS prints the response of a JSON-RPC call to the dev chain.
rpc() {
	curl -sf -X POST -H 'Content-Type: application/json' \
		--data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$1\",\"params\":$2}" \
		"http://$geth_addr" || true
}

# result prints the hex result of a response on stdin, or the first element
# of an array result.
result() {
	grep -o '"result":\[\{0,1\}"0x[0-9a-fA-F]*"' | grep -o '0x[0-9a-fA-F]*' || true
}

# block prints the dev chain's block number in decimal.
block() {
	local hex
	hex=$(rpc eth_blockNumber '[]' | result)
	echo $((${hex:-0}))
}

# wait_for TRIES DESCRIPTION COMMAND... retries COMMAND once a second.
wait_for() {
	local tries=$1 what=$2
	shift 2
	for _ in $(seq 1 "$tries"); do
		"$@" && return 0
		sleep 1
	done
	echo "timed out waiting for $what" >&2
	return 1
}

# Init code that deploys the stub: its runtime code, 0x6104006000f3, returns
# 1024 zero bytes for any call, enough for every view bee calls at startup.
stub_initcode=0x656104006000f36000526006601af3
# The snapshot's last log is at start block + 21 (see ./gensnap); bee refuses
# to start if its synced block is ahead of the chain.
snapshot_block=22

# The binary that makes the data dir is the one that runs the node.
init_bin=$bin
[ "$target" != envelope-split ] || init_bin=$bee_bin

mode_flags=(--node-mode ultra-light)
if [ -n "$geth" ]; then
	"$geth" --dev --dev.period 1 --datadir "$workdir/chain" --ipcdisable \
		--http --http.addr "${geth_addr%:*}" --http.port "${geth_addr##*:}" --http.api eth,net,web3 \
		--port 0 --nodiscover >"$geth_log" 2>&1 &
	chain=$!
	echo "chain log: $geth_log"
	chain_up() { [ -n "$(rpc eth_blockNumber '[]' | result)" ]; }
	wait_for 30 "the dev chain" chain_up

	from=$(rpc eth_accounts '[]' | result)
	tx=$(rpc eth_sendTransaction "[{\"from\":\"$from\",\"data\":\"$stub_initcode\",\"gas\":\"0x30000\"}]" | result)
	[ -n "$tx" ] || {
		echo "could not deploy the stub contract" >&2
		exit 1
	}
	stub_receipt() {
		stub=$(rpc eth_getTransactionReceipt "[\"$tx\"]" | grep -o '"contractAddress":"0x[0-9a-fA-F]*"' | cut -d'"' -f4)
		[ -n "$stub" ]
	}
	wait_for 30 "the stub contract" stub_receipt
	echo "stub contract: $stub"

	"$init_bin" init --data-dir "$workdir/data" --password "$password" >/dev/null
	contracts=$(go run ./test/conformance/devchain -rpc "http://$geth_addr" \
		-data-dir "$workdir/data" -password "$password")
	token=$(echo "$contracts" | sed -n 1p)
	postage=$(echo "$contracts" | sed -n 2p)
	echo "token contract: $token"
	echo "postage contract: $postage"
	batch=$(go run ./test/conformance/gensnap -data-dir "$workdir/data" -password "$password" \
		-contract "$postage" -start-block 1 -out "$workdir/snapshot.ndjson")
	echo "batch: $batch"
	export BEE_BATCH_ID=$batch
	export BEE_CHAIN_WRITES=1
	# For tests that act on the chain as someone else (a top up by another
	# account, a price change): the dev chain and its contracts.
	export BEE_DEV_CHAIN_RPC=http://$geth_addr
	export BEE_POSTAGE_ADDRESS=$postage
	export BEE_BZZ_TOKEN_ADDRESS=$token
	chain_at_snapshot() { [ "$(block)" -ge "$snapshot_block" ]; }
	wait_for 60 "block $snapshot_block" chain_at_snapshot

	mode_flags=(
		--node-mode light --swap-enable=false
		--mainnet=false --network-id 4020
		--blockchain-rpc-endpoint "http://$geth_addr"
		--block-time 1
		--bzz-token-address "$token" --staking-address "$stub"
		--postage-stamp-address "$postage" --postage-stamp-start-block 1
		--postage-snapshot-file "$workdir/snapshot.ndjson"
	)
fi

if [ "$target" = envelope-split ]; then
	# Two processes: the bee node, which serves the chunk RPC on a socket,
	# and the envelope, which calls it there.
	socket=$workdir/chunk.sock
	api_log=${API_LOG:-$workdir/envelope.log}
	"$bee_bin" start \
		--data-dir "$workdir/data" --password "$password" \
		"${mode_flags[@]}" --bootnode "" \
		--api-addr "$bee_addr" --p2p-addr "$p2p_addr" \
		--chunk-socket "$socket" \
		--cors-allowed-origins "$cors_origin" \
		--verbosity debug >"$log" 2>&1 &
	node=$!
else
	"$bin" start \
		--data-dir "$workdir/data" --password "$password" \
		"${mode_flags[@]}" --bootnode "" \
		--api-addr "$bee_addr" --p2p-addr "$p2p_addr" \
		--envelope-api-addr "$env_addr" \
		--cors-allowed-origins "$cors_origin" \
		--verbosity debug >"$log" 2>&1 &
	node=$!
fi

echo "node log: $log"
node_up() {
	curl -sf "http://$bee_addr/readiness" >/dev/null || return 1
	[ "$target" != envelope-split ] || [ -S "$socket" ]
}
for _ in $(seq 1 120); do
	if node_up && { [ "$target" = envelope-split ] || curl -sf "http://$env_addr/health" >/dev/null; }; then
		break
	fi
	if ! kill -0 "$node" 2>/dev/null; then
		echo "node exited before it was ready:" >&2
		tail -n 50 "$log" >&2
		exit 1
	fi
	sleep 1
done
node_up || {
	echo "node not ready after 120s:" >&2
	tail -n 50 "$log" >&2
	exit 1
}

if [ "$target" = envelope-split ]; then
	"$bin" serve \
		--chunk-socket "$socket" --api-addr "$bee_addr" \
		--envelope-api-addr "$env_addr" \
		--cors-allowed-origins "$cors_origin" \
		--verbosity debug >"$api_log" 2>&1 &
	api=$!
	echo "envelope log: $api_log"
fi
envelope_up() { curl -sf "http://$env_addr/health" >/dev/null; }
wait_for 30 "the envelope API" envelope_up || {
	[ -z "$api" ] || tail -n 50 "$api_log" >&2
	exit 1
}

if [ -n "${HOLD:-}" ]; then
	echo
	echo "node is up; Ctrl-C stops it and removes its data"
	echo "  bee api:      http://$bee_addr"
	echo "  envelope api: http://$env_addr"
	echo "  node log:     $log"
	[ -z "$api" ] || echo "  envelope log: $api_log"
	if [ -n "$geth" ]; then
		echo "  dev chain:    http://$geth_addr (log: $geth_log)"
		echo "  bzz token:    $token"
		echo "  postage:      $postage"
		echo "  upload batch: $batch (snapshot only, not on the contract)"
	fi
	wait "$node"
	exit 0
fi

echo "running the conformance suite against $target ($url)"
BEE_API_URL=$url BEE_CORS_ALLOWED_ORIGIN=$cors_origin make test-conformance

# The split run: the envelope serves only the routes that need the node's
# chunk service, and forwards the rest to bee, which stamps what it gets. So
# the log check asks only for those routes, in the envelope's own log, and
# reports how many forwarded requests bee stamped instead of failing.
if [ "$target" = envelope-split ]; then
	if [ -n "$geth" ]; then
		missing=0
		for route in \
			"GET /bytes/" "HEAD /bytes/" "GET /bzz/" "GET /feeds/" \
			"GET /chunks/" "GET /soc/" "POST /chunks"; do
			method=${route%% *}
			path=${route#* }
			if ! grep -aqE "\"msg\"=\"envelope api access\".*\"method\"=\"$method\" \"host\"=\"[^\"]*\" \"uri\"=\"(/v1)?$path" "$api_log"; then
				echo "not served by the envelope: $route" >&2
				missing=1
			fi
		done
		if [ "$missing" -ne 0 ]; then
			echo "the envelope forwarded routes it should serve itself (envelope log: $api_log)" >&2
			exit 1
		fi
		echo "the envelope served its chunk routes itself"
		echo "requests bee stamped for the envelope: $(grep -ac '"msg"="api stamping with the node key"' "$log" || true)"
	fi
	exit 0
fi

# The suite passes whether the envelope serves a route or forwards it to bee,
# so check that the routes it serves in-process were served there. The
# envelope logs only the requests it serves itself ("envelope api access");
# forwarded ones are in bee's log only. Each route below must be in the
# envelope's log at least once. Some requests to them are still forwarded
# (variants the envelope leaves to bee), so bee's log is not checked. Only
# with GETH: without a batch the tests that reach most of these routes skip.
if [ "$target" = envelope ] && [ -n "$geth" ]; then
	missing=0
	for route in \
		"GET /bytes/" "HEAD /bytes/" "POST /bytes" \
		"GET /bzz/" "POST /bzz" "POST /feeds/" "GET /feeds/" \
		"GET /chunks/" "GET /chunks/stream" "POST /chunks" \
		"POST /soc/" \
		"GET /stamps" "PATCH /stamps/" "POST /stamps/" "GET /batches" \
		"POST /envelope/" \
		"GET /tags" "POST /tags" "PATCH /tags/" "DELETE /tags/" \
		"GET /stewardship/" "PUT /stewardship/" \
		"POST /pins/" "GET /pins" "DELETE /pins/" \
		"POST /pss/send/"; do
		method=${route%% *}
		path=${route#* }
		if ! grep -aqE "\"msg\"=\"envelope api access\".*\"method\"=\"$method\" \"host\"=\"[^\"]*\" \"uri\"=\"(/v1)?$path" "$log"; then
			echo "not served by the envelope: $route" >&2
			missing=1
		fi
	done
	if [ "$missing" -ne 0 ]; then
		echo "the envelope forwarded routes it should serve in-process (node log: $log)" >&2
		exit 1
	fi
	echo "the envelope served its in-process routes itself"

	# Every bee route that stamps is served by the envelope, which stamps
	# itself, so a request through the envelope must never reach bee's
	# stamping. Bee's API logs this line when it stamps with the node key;
	# in this run, its API only sees what the envelope forwards.
	stamped='"msg"="api stamping with the node key"'
	if grep -aq "$stamped" "$log"; then
		echo "bee's API stamped requests the envelope forwarded (node log: $log):" >&2
		grep -a "$stamped" "$log" | head -n 20 >&2
		exit 1
	fi
	echo "no request through the envelope reached bee's stamping"
fi
