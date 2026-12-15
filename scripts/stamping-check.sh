#!/usr/bin/env bash
# Copyright 2026 The Swarm Authors. All rights reserved.
# Use of this source code is governed by a BSD-style
# license that can be found in the LICENSE file.
#
# Check the envelope's stamping by hand against a running node: the stamp
# reads, buying a batch, its label and /batches, a stamp signed by the envelope (POST
# /envelope/{address}), a chunk upload stamped by the envelope, a top up and
# a dilute. Each step checks the answer, and that bee's API (the same node's
# stamping state) agrees with the envelope's. Use it against `make dev-node`
# (GETH set: dev chain with the real postage contract) or a testnet node; see
# docs/run-and-test.md.
#
#   scripts/stamping-check.sh                       # reads only, no transactions
#   BUY=1 scripts/stamping-check.sh                 # buy a batch, then check it
#   BATCH=<id> TOPUP=100 DILUTE=1 scripts/stamping-check.sh
#
# Settings (environment):
#   ENVELOPE  envelope API (default http://127.0.0.1:1733)
#   BEE       bee API of the same node (default http://127.0.0.1:1633)
#   BATCH     batch to use; a batch bought by this run is used when empty
#   BUY       1: buy a batch (AMOUNT per chunk, DEPTH, label stamping-check,
#             mutable). Costs AMOUNT * 2^DEPTH PLUR of BZZ plus gas.
#   AMOUNT    per-chunk amount for BUY; required unless the chain price is 0
#   DEPTH     depth for BUY (default 17, the smallest bee accepts)
#   UPLOAD    1: upload a chunk with the batch, 0: skip; default: only when
#             the node has peers (a direct upload waits for a peer to take
#             the chunk; without one it gives up after 2 minutes)
#   TOPUP     per-chunk amount to top up the batch with (default 0: skip)
#   DILUTE    1: dilute the batch by one depth (default 0: skip)
#   YES       1: don't ask before each transaction
#   WAIT      seconds to wait for the chain listener (default 600)
#   NODE_LOG  the node's log (debug level): when set, checks the envelope
#             opened the node's stamping state, and lists the requests the
#             envelope served itself ("envelope api access")
#
# Needs curl and python3.
set -euo pipefail

env_url=${ENVELOPE:-http://127.0.0.1:1733}
bee_url=${BEE:-http://127.0.0.1:1633}
batch=${BATCH:-}
buy=${BUY:-0}
amount=${AMOUNT:-}
depth=${DEPTH:-17}
upload=${UPLOAD:-auto}
topup=${TOPUP:-0}
dilute=${DILUTE:-0}
yes=${YES:-0}
wait_s=${WAIT:-600}
log=${NODE_LOG:-}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

step() { printf '\n== %s\n' "$*"; }
ok() { printf '   ok: %s\n' "$*"; }
die() {
	printf '   FAIL: %s\n' "$*" >&2
	exit 1
}

# call METHOD URL [curl args...] stores the body in $tmp/body and prints the
# status code.
call() {
	local method=$1 url=$2
	shift 2
	curl -s -o "$tmp/body" -w '%{http_code}' -X "$method" "$@" "$url"
}

# field NAME prints a top-level field of the JSON in $tmp/body (booleans as
# true/false, missing as empty).
field() {
	python3 -c 'import sys,json
v=json.load(open(sys.argv[1])).get(sys.argv[2])
print("" if v is None else json.dumps(v).strip("\""))' "$tmp/body" "$1"
}

confirm() {
	[ "$yes" = 1 ] && return 0
	local answer
	read -r -p "   $* [y/N] " answer
	[ "$answer" = y ] || [ "$answer" = Y ] || die "not confirmed"
}

# wait_stamp WHAT PYTHON_CONDITION polls GET /stamps/$batch on the envelope
# until the condition on the response s holds.
wait_stamp() {
	local what=$1 cond=$2 deadline=$((SECONDS + wait_s))
	while :; do
		if [ "$(call GET "$env_url/stamps/$batch")" = 200 ] &&
			python3 -c "import sys,json; s=json.load(open(sys.argv[1])); sys.exit(0 if ($cond) else 1)" "$tmp/body"; then
			ok "$what"
			return 0
		fi
		[ $SECONDS -lt $deadline ] || die "$what: not after ${wait_s}s; last answer: $(cat "$tmp/body")"
		sleep 2
	done
}

# same_stamp compares the batch's stamp read on both ports.
same_stamp() {
	call GET "$env_url/stamps/$batch" >/dev/null
	cp "$tmp/body" "$tmp/env"
	call GET "$bee_url/stamps/$batch" >/dev/null
	python3 - "$tmp/env" "$tmp/body" <<'EOF' || die "bee and the envelope disagree on the batch"
import json, sys
a, b = (json.load(open(p)) for p in sys.argv[1:])
# The TTL moves with every block, so it can differ by a block between calls.
a.pop("batchTTL", None), b.pop("batchTTL", None)
if a != b:
    print("   envelope:", a, "\n   bee:     ", b)
    sys.exit(1)
EOF
	ok "bee's API gives the same batch (one stamping state)"
}

step "envelope at $env_url, bee at $bee_url"
[ "$(curl -s "$env_url/envelope/ping")" = pong ] || die "the envelope doesn't answer /envelope/ping"
ok "envelope answers"
if [ -n "$log" ]; then
	grep -q '"envelope opened the stamping state"' "$log" || die "$log has no \"envelope opened the stamping state\": bee opened the stamping state itself"
	ok "the envelope opened the node's stamping state (log)"
fi

step "stamp reads: GET /stamps on both ports"
[ "$(call GET "$env_url/stamps")" = 200 ] || die "GET /stamps: $(cat "$tmp/body")"
python3 -c 'import json,sys; print("\n".join(sorted(s["batchID"] for s in json.load(open(sys.argv[1]))["stamps"])))' "$tmp/body" >"$tmp/env-ids"
call GET "$bee_url/stamps" >/dev/null
python3 -c 'import json,sys; print("\n".join(sorted(s["batchID"] for s in json.load(open(sys.argv[1]))["stamps"])))' "$tmp/body" >"$tmp/bee-ids"
cmp -s "$tmp/env-ids" "$tmp/bee-ids" || die "the ports list different batches: envelope $(paste -sd, "$tmp/env-ids"), bee $(paste -sd, "$tmp/bee-ids")"
ok "same $(wc -l <"$tmp/env-ids") batch(es) on both ports"

if [ "$buy" = 1 ]; then
	step "buy a batch through the envelope: POST /stamps/{amount}/$depth"
	call GET "$bee_url/chainstate" >/dev/null
	price=$(field currentPrice)
	if [ -z "$amount" ]; then
		[ "$price" = 0 ] || die "set AMOUNT (current price $price PLUR per chunk per block)"
		amount=1000
	fi
	cost=$(python3 -c "print($amount * 2**$depth)")
	echo "   amount $amount per chunk, depth $depth: $cost PLUR ($(python3 -c "print($cost / 1e16)") BZZ) plus gas"
	confirm "send the buy transaction?"
	status=$(call POST "$env_url/stamps/$amount/$depth?label=stamping-check" -H "Immutable: false")
	[ "$status" = 201 ] || die "buy: $status $(cat "$tmp/body")"
	batch=$(field batchID)
	ok "bought $batch, tx $(field txHash)"
	wait_stamp "the node's listener sees the batch" 's["exists"] and s["label"] == "stamping-check"'
	wait_stamp "the batch is usable (10 blocks after the buy)" 's["usable"]'
fi

[ -n "$batch" ] || {
	echo
	echo "no BATCH and no BUY=1: stopping after the reads"
	exit 0
}

step "batch $batch"
[ "$(call GET "$env_url/stamps/$batch")" = 200 ] || die "GET /stamps/$batch: $(cat "$tmp/body")"
echo "   depth $(field depth), utilization $(field utilization), usable $(field usable), TTL $(field batchTTL)s"
usable=$(field usable)
old_label=$(field label)
same_stamp

step "label the batch through the envelope: PATCH /stamps/$batch"
new_label="stamping-check $(date +%s)"
[ "$(call PATCH "$env_url/stamps/$batch" -H "Content-Type: application/json" --data "{\"label\":\"$new_label\"}")" = 200 ] || die "PATCH /stamps/$batch: $(cat "$tmp/body")"
call GET "$bee_url/stamps/$batch" >/dev/null
[ "$(field label)" = "$new_label" ] || die "bee gives label \"$(field label)\", want \"$new_label\""
ok "bee gives the new label (one stamping state)"
if [ -n "$old_label" ]; then
	[ "$(call PATCH "$env_url/stamps/$batch" -H "Content-Type: application/json" --data "$(python3 -c 'import json,sys; print(json.dumps({"label": sys.argv[1]}))' "$old_label")")" = 200 ] || die "PATCH back to \"$old_label\": $(cat "$tmp/body")"
	ok "label set back to \"$old_label\""
fi
[ "$(call GET "$env_url/batches/$batch")" = 200 ] || die "GET /batches/$batch: $(cat "$tmp/body")"
cp "$tmp/body" "$tmp/env-batch"
call GET "$bee_url/batches/$batch" >/dev/null
python3 -c 'import json,sys; a,b=(json.load(open(f)) for f in sys.argv[1:]); a.pop("batchTTL"); b.pop("batchTTL"); sys.exit(a!=b)' "$tmp/env-batch" "$tmp/body" || die "GET /batches/$batch differs: envelope $(cat "$tmp/env-batch"), bee $(cat "$tmp/body")"
ok "GET /batches/$batch agrees on both ports"

if [ "$usable" = true ]; then
	step "sign a stamp through the envelope: POST /envelope/{address}, then the same on bee"
	# A random address: one bucket slot of the batch per run.
	addr=$(python3 -c 'import os; print(os.urandom(32).hex())')
	[ "$(call POST "$env_url/envelope/$addr" -H "Swarm-Postage-Batch-Id: $batch")" = 201 ] || die "POST /envelope/$addr: $(cat "$tmp/body")"
	env_index=$(field index)
	issuer=$(field issuer)
	call GET "$bee_url/addresses" >/dev/null
	[ "$(echo "$issuer" | tr A-F a-f)" = "$(field ethereum | tr A-F a-f)" ] || die "issuer $issuer is not the node's $(field ethereum)"
	ok "signed: index $env_index, issuer $issuer (the node)"
	[ "$(call POST "$bee_url/envelope/$addr" -H "Swarm-Postage-Batch-Id: $batch")" = 201 ] || die "bee POST /envelope/$addr: $(cat "$tmp/body")"
	[ "$(field index)" = "$env_index" ] || die "bee signed index $(field index), the envelope $env_index: two stamping states"
	ok "bee signs the same address with the same index (one stamping state)"
fi

if [ "$upload" = auto ]; then
	call GET "$bee_url/topology" >/dev/null
	upload=$([ "$(field connected)" -gt 0 ] 2>/dev/null && echo 1 || echo 0)
	[ "$upload" = 1 ] || echo "   (no peers: skipping the upload; UPLOAD=1 forces it)"
fi
if [ "$upload" = 1 ]; then
	step "upload a chunk the envelope stamps: POST /chunks with Swarm-Postage-Batch-Id"
	python3 -c 'import os,sys,struct; d=os.urandom(64); open(sys.argv[1],"wb").write(struct.pack("<Q",len(d))+d)' "$tmp/chunk"
	# A direct upload waits for the push to a peer: give up after 2 minutes.
	status=$(call POST "$env_url/chunks" -m 120 -H "Swarm-Postage-Batch-Id: $batch" -H "Content-Type: application/octet-stream" --data-binary "@$tmp/chunk" || true)
	[ "$status" = 201 ] || die "upload: ${status:-no answer in 120s} $(cat "$tmp/body" 2>/dev/null)"
	ref=$(field reference)
	ok "uploaded $ref"
	[ "$(call GET "$env_url/chunks/$ref")" = 200 ] && cmp -s "$tmp/body" "$tmp/chunk" || die "GET /chunks/$ref doesn't give the chunk back"
	ok "the chunk reads back"
	call GET "$env_url/stamps/$batch/buckets" >/dev/null
	used=$(python3 -c 'import json,sys; print(sum(b["collisions"] for b in json.load(open(sys.argv[1]))["buckets"]))' "$tmp/body")
	[ "$used" -ge 1 ] || die "no bucket counts the chunk"
	ok "the batch's buckets count $used chunk(s)"
	same_stamp
fi

if [ "$topup" != 0 ]; then
	step "top up through the envelope: PATCH /stamps/topup/$batch/$topup"
	[ "$(call GET "$env_url/batches/$batch")" = 200 ] || die "GET /batches/$batch: $(cat "$tmp/body")"
	before=$(field value)
	call GET "$env_url/stamps/$batch" >/dev/null
	d=$(field depth)
	echo "   $topup per chunk at depth $d: $(python3 -c "print($topup * 2**$d)") PLUR plus gas"
	confirm "send the top-up transaction?"
	status=$(call PATCH "$env_url/stamps/topup/$batch/$topup")
	[ "$status" = 202 ] || die "top up: $status $(cat "$tmp/body")"
	ok "sent, tx $(field txHash)"
	deadline=$((SECONDS + wait_s))
	until [ "$(call GET "$env_url/batches/$batch")" = 200 ] && [ "$(python3 -c "print(int('$(field value)') > int('$before'))")" = True ]; do
		[ $SECONDS -lt $deadline ] || die "batch value still $before after ${wait_s}s"
		sleep 2
	done
	ok "batch value $before -> $(field value)"
fi

if [ "$dilute" = 1 ]; then
	call GET "$env_url/stamps/$batch" >/dev/null
	d=$(field depth)
	step "dilute through the envelope: PATCH /stamps/dilute/$batch/$((d + 1))"
	echo "   halves the batch's TTL; only the batch owner (this node) can do it; costs gas"
	confirm "send the dilute transaction?"
	status=$(call PATCH "$env_url/stamps/dilute/$batch/$((d + 1))")
	[ "$status" = 202 ] || die "dilute: $status $(cat "$tmp/body")"
	ok "sent, tx $(field txHash)"
	wait_stamp "the node's listener sees depth $((d + 1))" "s['depth'] == $((d + 1))"
	same_stamp
fi

if [ -n "$log" ]; then
	step "requests the envelope served itself (from $log)"
	grep '"envelope api access"' "$log" | grep -E '"uri"="/(stamps|batches|chunks|envelope/[0-9a-f])' |
		grep -oE '"method"="[A-Z]+"|"uri"="[^"]*"|"status"=[0-9]+' | paste - - - |
		sed -E 's/"(method|uri|status)"=//g; s/"//g' | sort | uniq -c
	echo "   (count, method, path, status; requests bee answered are logged as \"api access\")"
fi

echo
echo "all checks passed"
