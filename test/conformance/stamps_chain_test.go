// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rpc"
	sabi "github.com/ethersphere/go-storage-incentives-abi/abi"
)

// The dev chain and its contracts, set by run.sh with GETH, for tests that
// act on the chain as someone other than the node.
const (
	envDevChainRPC  = "BEE_DEV_CHAIN_RPC"
	envPostageAddr  = "BEE_POSTAGE_ADDRESS"
	envBZZTokenAddr = "BEE_BZZ_TOKEN_ADDRESS"
)

// devChain sends transactions from the dev chain's unlocked account, which
// is not the node's: it holds BZZ and the postage price oracle role.
type devChain struct {
	c                  *rpc.Client
	from               common.Address
	postage, token     common.Address
	postageABI, bzzABI abi.ABI
}

func newDevChain(t *testing.T) *devChain {
	t.Helper()
	url := os.Getenv(envDevChainRPC)
	if url == "" {
		t.Skipf("%s not set: the test acts on the node's dev chain (run.sh with GETH)", envDevChainRPC)
	}
	c, err := rpc.DialContext(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	var accounts []common.Address
	if err := c.CallContext(t.Context(), &accounts, "eth_accounts"); err != nil || len(accounts) == 0 {
		t.Fatalf("dev account: %v %v", accounts, err)
	}
	postageABI, err := abi.JSON(strings.NewReader(sabi.TestnetPostageStampABI))
	if err != nil {
		t.Fatal(err)
	}
	bzzABI, err := abi.JSON(strings.NewReader(sabi.TestnetBzzTokenABI))
	if err != nil {
		t.Fatal(err)
	}
	return &devChain{
		c: c, from: accounts[0],
		postage: common.HexToAddress(os.Getenv(envPostageAddr)), token: common.HexToAddress(os.Getenv(envBZZTokenAddr)),
		postageABI: postageABI, bzzABI: bzzABI,
	}
}

// send sends a contract call from the dev account and waits until it is
// mined successfully.
func (d *devChain) send(t *testing.T, to common.Address, a abi.ABI, method string, args ...any) {
	t.Helper()
	data, err := a.Pack(method, args...)
	if err != nil {
		t.Fatalf("pack %s: %v", method, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var hash common.Hash
	if err := d.c.CallContext(ctx, &hash, "eth_sendTransaction", map[string]any{"from": d.from, "to": to, "data": hexutil.Bytes(data)}); err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	for {
		var r *types.Receipt
		if err := d.c.CallContext(ctx, &r, "eth_getTransactionReceipt", hash); err != nil {
			t.Fatalf("%s receipt: %v", method, err)
		}
		if r != nil {
			if r.Status != types.ReceiptStatusSuccessful {
				t.Fatalf("%s: transaction %s reverted", method, hash)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: not mined: %v", method, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// waitStamp polls GET /stamps/{id} until ok holds for the status and body.
func waitStamp(t *testing.T, what, id string, ok func(status int, s map[string]any) bool) {
	t.Helper()
	base := target(t)
	deadline := time.Now().Add(90 * time.Second)
	for {
		resp := do(t, base, request{method: http.MethodGet, path: "/stamps/" + id})
		var s map[string]any
		_ = json.Unmarshal([]byte(resp.body), &s)
		if ok(resp.status, s) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: last GET /stamps/%s: status %d, body %s", what, id, resp.status, resp.body)
		}
		time.Sleep(time.Second)
	}
}

// TestBatchOutsideChanges checks that changes to the node's batch that the
// node didn't make reach the stamp reads through the node's chain listener:
// a top up by another account raises the batch's amount, and once the price
// has paid out the batch's balance the batch expires and its issuer is gone.
// It changes the chain's price, so it puts the price back to 0 when it ends;
// batches bought later start from the payout so far and don't expire.
func TestBatchOutsideChanges(t *testing.T) {
	if os.Getenv(envChainWrites) == "" {
		t.Skipf("%s not set: buying a batch needs the postage contract and a funded node", envChainWrites)
	}
	chain := newDevChain(t)
	base := target(t)

	resp := do(t, base, request{method: http.MethodPost, path: "/stamps/1000/17?label=outside"})
	var created struct {
		BatchID string `json:"batchID"`
	}
	if resp.status != http.StatusCreated || json.Unmarshal([]byte(resp.body), &created) != nil {
		t.Fatalf("buy: status %d, body %s", resp.status, resp.body)
	}
	id := created.BatchID
	waitStamp(t, "bought batch usable", id, func(status int, s map[string]any) bool {
		return status == http.StatusOK && s["usable"] == true && fmt.Sprint(s["amount"]) == "1000"
	})

	// Another account (the dev account) tops the batch up by 500 per chunk.
	batchID, err := hex.DecodeString(id)
	if err != nil {
		t.Fatal(err)
	}
	chain.send(t, chain.token, chain.bzzABI, "approve", chain.postage, new(big.Int).Lsh(big.NewInt(500), 17))
	chain.send(t, chain.postage, chain.postageABI, "topUp", common.BytesToHash(batchID), big.NewInt(500))
	waitStamp(t, "top up by another account", id, func(status int, s map[string]any) bool {
		return status == http.StatusOK && fmt.Sprint(s["amount"]) == "1500"
	})

	// A price of 100 per chunk per block pays out the batch's 1500 in 15
	// blocks. The upload batch (2^72 per chunk) is not affected.
	t.Cleanup(func() { chain.send(t, chain.postage, chain.postageABI, "setPrice", big.NewInt(0)) })
	chain.send(t, chain.postage, chain.postageABI, "setPrice", big.NewInt(100))
	waitStamp(t, "batch expired", id, func(status int, s map[string]any) bool {
		return status == http.StatusNotFound && s["message"] == "issuer does not exist"
	})
	resp = do(t, base, request{method: http.MethodGet, path: "/stamps"})
	if resp.status != http.StatusOK || strings.Contains(resp.body, id) {
		t.Fatalf("GET /stamps after expiry: status %d, still lists %s: %s", resp.status, id, resp.body)
	}
}
