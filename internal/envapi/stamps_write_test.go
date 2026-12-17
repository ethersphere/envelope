// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	chaincfg "github.com/ethersphere/bee/v2/pkg/config"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/postage/postagecontract"
	contractmock "github.com/ethersphere/bee/v2/pkg/postage/postagecontract/mock"
	"github.com/ethersphere/bee/v2/pkg/sctx"
	"github.com/ethersphere/bee/v2/pkg/transaction"
	transactionmock "github.com/ethersphere/bee/v2/pkg/transaction/mock"
	"github.com/ethersphere/bee/v2/pkg/util/abiutil"
	"golang.org/x/sync/semaphore"
)

// contractCall is what the contract mock saw.
type contractCall struct {
	method    string
	amount    *big.Int
	depth     uint8
	batchID   []byte
	immutable bool
	label     string
	gasPrice  *big.Int
	gasLimit  uint64
	priority  int
}

func recordGas(c *contractCall, ctx context.Context) {
	c.gasPrice, c.gasLimit, c.priority = sctx.GetGasPrice(ctx), sctx.GetGasLimit(ctx), sctx.GetFeePriority(ctx)
}

var (
	testTxHash     = common.HexToHash("c3a7")
	testNewBatchID = bytes.Repeat([]byte{0xb1}, 32)
)

// recordingContract is a contract mock that records the call and answers
// with err, or with testTxHash (and testNewBatchID for a create).
func recordingContract(call *contractCall, err error) postagecontract.Interface {
	return contractmock.New(
		contractmock.WithCreateBatchFunc(func(ctx context.Context, amount *big.Int, depth uint8, immutable bool, label string) (common.Hash, []byte, error) {
			*call = contractCall{method: "create", amount: amount, depth: depth, immutable: immutable, label: label}
			recordGas(call, ctx)
			if err != nil {
				return common.Hash{}, nil, err
			}
			return testTxHash, testNewBatchID, nil
		}),
		contractmock.WithTopUpBatchFunc(func(ctx context.Context, id []byte, amount *big.Int) (common.Hash, error) {
			*call = contractCall{method: "topup", batchID: id, amount: amount}
			recordGas(call, ctx)
			if err != nil {
				return common.Hash{}, err
			}
			return testTxHash, nil
		}),
		contractmock.WithDiluteBatchFunc(func(ctx context.Context, id []byte, depth uint8) (common.Hash, error) {
			*call = contractCall{method: "dilute", batchID: id, depth: depth}
			recordGas(call, ctx)
			if err != nil {
				return common.Hash{}, err
			}
			return testTxHash, nil
		}),
	)
}

// batchEnv runs the envelope with st and, when contract is non-nil, batch
// writes sent through it with Fee-Priority bounds low..aggressive.
func batchEnv(t *testing.T, st *node.Stamping, contract postagecontract.Interface) (string, *fakeBee, *batchWrites) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, stamping: st}
	if contract != nil {
		api.batches = &batchWrites{
			contract: contract,
			min:      transaction.FeePriorityLow,
			max:      transaction.FeePriorityAggressive,
			writes:   semaphore.NewWeighted(1),
		}
	}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee, api.batches
}

func doRequest(t *testing.T, method, url string, header http.Header) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), method, url, nil)
	for k, v := range header {
		req.Header[k] = v
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, b
}

func TestBatchWritesInProcess(t *testing.T) {
	id := usableBatch().id
	hexID := hex.EncodeToString(id)

	tests := []struct {
		name   string
		method string
		path   string
		header http.Header
		status int
		want   contractCall
		wantID []byte
	}{
		{
			name: "create", method: http.MethodPost, path: "/stamps/1000/20?label=mine",
			status: http.StatusCreated, wantID: testNewBatchID,
			want: contractCall{method: "create", amount: big.NewInt(1000), depth: 20, immutable: true, label: "mine"},
		},
		{
			name: "create mutable with gas", method: http.MethodPost, path: "/stamps/1000/17",
			header: http.Header{"Immutable": {"false"}, "Gas-Price": {"7"}, "Gas-Limit": {"300000"}},
			status: http.StatusCreated, wantID: testNewBatchID,
			want: contractCall{method: "create", amount: big.NewInt(1000), depth: 17, gasPrice: big.NewInt(7), gasLimit: 300000},
		},
		{
			name: "topup", method: http.MethodPatch, path: "/stamps/topup/" + hexID + "/123456789012345678901234567890",
			header: http.Header{"Fee-Priority": {"aggressive"}},
			status: http.StatusAccepted, wantID: id,
			want: contractCall{method: "topup", batchID: id, amount: mustBig(t, "123456789012345678901234567890"), priority: transaction.FeePriorityAggressive},
		},
		{
			name: "dilute", method: http.MethodPatch, path: "/stamps/dilute/" + hexID + "/21",
			status: http.StatusAccepted, wantID: id,
			want: contractCall{method: "dilute", batchID: id, depth: 21},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			var call contractCall
			env, bee, _ := batchEnv(t, e.stamping, recordingContract(&call, nil))

			resp, body := doRequest(t, tc.method, env+tc.path, tc.header)
			if resp.StatusCode != tc.status {
				t.Fatalf("status %d %s, want %d", resp.StatusCode, body, tc.status)
			}
			if bee.method != "" {
				t.Fatalf("bee api called: %s %s", bee.method, bee.path)
			}
			var got struct {
				BatchID string `json:"batchID"`
				TxHash  string `json:"txHash"`
			}
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatalf("body %q: %v", body, err)
			}
			if got.BatchID != hex.EncodeToString(tc.wantID) || got.TxHash != testTxHash.String() {
				t.Fatalf("body %s", body)
			}
			if !sameCall(call, tc.want) {
				t.Fatalf("contract call %+v, want %+v", call, tc.want)
			}
		})
	}
}

func mustBig(t *testing.T, s string) *big.Int {
	t.Helper()
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		t.Fatalf("bad number %q", s)
	}
	return v
}

func sameCall(a, b contractCall) bool {
	eqBig := func(x, y *big.Int) bool { return (x == nil) == (y == nil) && (x == nil || x.Cmp(y) == 0) }
	return a.method == b.method && eqBig(a.amount, b.amount) && a.depth == b.depth &&
		bytes.Equal(a.batchID, b.batchID) && a.immutable == b.immutable && a.label == b.label &&
		eqBig(a.gasPrice, b.gasPrice) && a.gasLimit == b.gasLimit && a.priority == b.priority
}

func TestBatchWriteErrors(t *testing.T) {
	hexID := hex.EncodeToString(usableBatch().id)
	create := [2]string{http.MethodPost, "/stamps/1000/20"}
	topup := [2]string{http.MethodPatch, "/stamps/topup/" + hexID + "/10"}
	dilute := [2]string{http.MethodPatch, "/stamps/dilute/" + hexID + "/21"}

	tests := []struct {
		name    string
		route   [2]string
		err     error
		status  int
		message string
	}{
		{"create no chain backend", create, postagecontract.ErrChainDisabled, http.StatusMethodNotAllowed, "no chain backend"},
		{"create out of funds", create, fmt.Errorf("wrapped: %w", postagecontract.ErrInsufficientFunds), http.StatusBadRequest, "out of funds"},
		{"create invalid depth", create, postagecontract.ErrInvalidDepth, http.StatusBadRequest, "invalid depth"},
		{"create validity", create, postagecontract.ErrInsufficientValidity, http.StatusBadRequest, "insufficient amount for 24h minimum validity"},
		{"create other", create, errors.New("rpc down"), http.StatusInternalServerError, "cannot create batch"},
		{"topup out of funds", topup, postagecontract.ErrInsufficientFunds, http.StatusPaymentRequired, "out of funds"},
		{"topup not implemented", topup, postagecontract.ErrNotImplemented, http.StatusNotImplemented, "Not Implemented"},
		{"topup other", topup, errors.New("rpc down"), http.StatusInternalServerError, "cannot topup batch"},
		{"dilute invalid depth", dilute, postagecontract.ErrInvalidDepth, http.StatusBadRequest, "invalid depth"},
		{"dilute not implemented", dilute, postagecontract.ErrNotImplemented, http.StatusNotImplemented, "Not Implemented"},
		{"dilute other", dilute, errors.New("rpc down"), http.StatusInternalServerError, "cannot dilute batch"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			var call contractCall
			env, _, _ := batchEnv(t, e.stamping, recordingContract(&call, tc.err))
			resp, body := doRequest(t, tc.route[0], env+tc.route[1], nil)
			wantError(t, resp, body, tc.status, tc.message)
		})
	}

	timeouts := []struct {
		name   string
		err    error
		txHash string
	}{
		{"receipt timeout", transaction.NewReceiptTimeout(testTxHash), testTxHash.String()},
		{"approval timeout", fmt.Errorf("approve: %w", transaction.NewApprovalTimeout()), ""},
	}
	for _, tc := range timeouts {
		for _, route := range [][2]string{create, topup, dilute} {
			t.Run(tc.name+" "+route[1], func(t *testing.T) {
				e := newStampingEnv(t, usableBatch())
				var call contractCall
				env, _, _ := batchEnv(t, e.stamping, recordingContract(&call, tc.err))
				resp, body := doRequest(t, route[0], env+route[1], nil)
				var got struct {
					Code    int    `json:"code"`
					Message string `json:"message"`
					TxHash  string `json:"txHash"`
				}
				if err := json.Unmarshal(body, &got); err != nil {
					t.Fatalf("body %q: %v", body, err)
				}
				var timeout *transaction.ReceiptTimeoutError
				_ = errors.As(tc.err, &timeout)
				if resp.StatusCode != http.StatusGatewayTimeout || got.Code != http.StatusGatewayTimeout ||
					got.Message != timeout.Message() || got.TxHash != tc.txHash {
					t.Fatalf("got %d %s", resp.StatusCode, body)
				}
				if tc.txHash == "" && strings.Contains(string(body), "txHash") {
					t.Fatalf("empty txHash not omitted: %s", body)
				}
			})
		}
	}
}

func TestBatchWritesUnavailable(t *testing.T) {
	create := "/stamps/1000/20"

	tests := []struct {
		name    string
		setup   func(e *stampingEnv, b *batchWrites)
		status  int
		message string
	}{
		{"chain disabled", func(e *stampingEnv, _ *batchWrites) { e.stamping.Contract = nil }, http.StatusForbidden, "Chain is disabled. This endpoint is unavailable."},
		{"another write running", func(_ *stampingEnv, b *batchWrites) { b.writes.TryAcquire(1) }, http.StatusTooManyRequests, "simultaneous on-chain operations not supported"},
		{"syncing", func(e *stampingEnv, _ *batchWrites) {
			e.stamping.SyncStatus = func() (bool, error) { return false, nil }
		}, http.StatusServiceUnavailable, "syncing in progress"},
		{"sync failed", func(e *stampingEnv, _ *batchWrites) {
			e.stamping.SyncStatus = func() (bool, error) { return false, errors.New("rpc down") }
		}, http.StatusServiceUnavailable, "syncing failed"},
		// Bee checks the semaphore before the sync.
		{"busy while syncing", func(e *stampingEnv, b *batchWrites) {
			e.stamping.SyncStatus = func() (bool, error) { return false, nil }
			b.writes.TryAcquire(1)
		}, http.StatusTooManyRequests, "simultaneous on-chain operations not supported"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			var call contractCall
			env, bee, b := batchEnv(t, e.stamping, recordingContract(&call, nil))
			tc.setup(e, b)
			resp, body := doRequest(t, http.MethodPost, env+create, nil)
			wantError(t, resp, body, tc.status, tc.message)
			if bee.method != "" || call.method != "" {
				t.Fatalf("bee api called (%s %s) or contract called (%s)", bee.method, bee.path, call.method)
			}
		})
	}

	t.Run("token released after a write", func(t *testing.T) {
		e := newStampingEnv(t, usableBatch())
		var call contractCall
		env, _, _ := batchEnv(t, e.stamping, recordingContract(&call, errors.New("rpc down")))
		for range 2 {
			resp, body := doRequest(t, http.MethodPost, env+create, nil)
			wantError(t, resp, body, http.StatusInternalServerError, "cannot create batch")
		}
	})
}

func TestBatchWritesFallBackToBee(t *testing.T) {
	hexID := hex.EncodeToString(usableBatch().id)
	tests := []struct {
		name   string
		method string
		path   string
		header http.Header
	}{
		{"amount not a number", http.MethodPost, "/stamps/abc/20", nil},
		{"amount zero", http.MethodPost, "/stamps/0/20", nil},
		{"amount signed", http.MethodPost, "/stamps/+5/20", nil},
		{"depth below 17", http.MethodPost, "/stamps/1000/16", nil},
		{"depth too large", http.MethodPost, "/stamps/1000/256", nil},
		{"immutable not a bool", http.MethodPost, "/stamps/1000/20", http.Header{"Immutable": {"maybe"}}},
		{"gas price negative", http.MethodPost, "/stamps/1000/20", http.Header{"Gas-Price": {"-1"}}},
		{"gas price too high", http.MethodPost, "/stamps/1000/20", http.Header{"Gas-Price": {"1000000000001"}}},
		{"gas price not a number", http.MethodPost, "/stamps/1000/20", http.Header{"Gas-Price": {"x"}}},
		{"gas limit not a number", http.MethodPost, "/stamps/1000/20", http.Header{"Gas-Limit": {"x"}}},
		{"fee priority unknown", http.MethodPost, "/stamps/1000/20", http.Header{"Fee-Priority": {"urgent"}}},
		{"fee priority with gas price", http.MethodPost, "/stamps/1000/20", http.Header{"Fee-Priority": {"low"}, "Gas-Price": {"1"}}},
		{"topup bad batch id", http.MethodPatch, "/stamps/topup/abcd/10", nil},
		{"topup bad amount", http.MethodPatch, "/stamps/topup/" + hexID + "/-1", nil},
		{"dilute bad batch id", http.MethodPatch, "/stamps/dilute/zz/21", nil},
		{"dilute depth zero", http.MethodPatch, "/stamps/dilute/" + hexID + "/0", nil},
		{"label update, short batch id", http.MethodPatch, "/stamps/abcd", nil},
		{"topup with POST", http.MethodPost, "/stamps/topup/" + hexID + "/10", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			var call contractCall
			env, bee, _ := batchEnv(t, e.stamping, recordingContract(&call, nil))
			resp, body := doRequest(t, tc.method, env+tc.path, tc.header)
			if resp.Header.Get("X-From-Bee") != "yes" || bee.method != tc.method {
				t.Fatalf("not proxied: %d %s", resp.StatusCode, body)
			}
			if call.method != "" {
				t.Fatalf("contract called: %+v", call)
			}
		})
	}

	t.Run("fee priority outside the node's bounds", func(t *testing.T) {
		e := newStampingEnv(t, usableBatch())
		var call contractCall
		env, bee, b := batchEnv(t, e.stamping, recordingContract(&call, nil))
		b.min, b.max = transaction.FeePriorityMarket, transaction.FeePriorityMarket
		for _, p := range []string{"low", "aggressive"} {
			bee.method = ""
			resp, _ := doRequest(t, http.MethodPost, env+"/stamps/1000/20", http.Header{"Fee-Priority": {p}})
			if resp.Header.Get("X-From-Bee") != "yes" || call.method != "" {
				t.Fatalf("%s: not proxied", p)
			}
		}
	})

	for _, st := range []struct {
		name string
		st   func(t *testing.T) *node.Stamping
	}{
		{"no node", func(*testing.T) *node.Stamping { return nil }},
		{"no chain", func(t *testing.T) *node.Stamping {
			t.Helper()
			st := newStampingEnv(t, usableBatch()).stamping
			st.Contract = nil
			return st
		}},
		{"no contract client", func(t *testing.T) *node.Stamping {
			t.Helper()
			st := newStampingEnv(t, usableBatch()).stamping
			st.Contract = &node.PostageContract{Writes: semaphore.NewWeighted(1)}
			return st
		}},
		{"no batch write lock", func(t *testing.T) *node.Stamping {
			t.Helper()
			st := newStampingEnv(t, usableBatch()).stamping
			st.Contract = &node.PostageContract{Client: contractmock.New()}
			return st
		}},
	} {
		t.Run(st.name, func(t *testing.T) {
			s := st.st(t)
			if newBatchWrites(s) != nil {
				t.Fatal("batch writes without a postage contract")
			}
			env, bee, _ := batchEnv(t, s, nil)
			resp, body := doRequest(t, http.MethodPost, env+"/stamps/1000/20", nil)
			if resp.Header.Get("X-From-Bee") != "yes" || bee.method != http.MethodPost {
				t.Fatalf("not proxied: %d %s", resp.StatusCode, body)
			}
		})
	}
}

// TestBatchCreateAddsIssuer buys a batch through bee's postage contract
// client on a mock transaction service, as the envelope does on a node with
// a chain, and checks that the new batch is in the node's stamp issuers,
// where uploads and the stamp reads find it.
func TestBatchCreateAddsIssuer(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	postageABI := abiutil.MustParseABI(chaincfg.Testnet.PostageStampABI)
	postageAddr := common.HexToAddress("ffff")
	bzzAddr := common.HexToAddress("eeee")
	owner := common.HexToAddress("abcd")
	approveTx, createTx := common.HexToHash("abb0"), testTxHash
	const depth, blockNumber = 20, 4242

	createdLog := func() *types.Log {
		event := postageABI.Events["BatchCreated"]
		data, err := event.Inputs.NonIndexed().Pack(big.NewInt(0), big.NewInt(1000), owner, uint8(depth), postagecontract.BucketDepth, true)
		if err != nil {
			t.Fatal(err)
		}
		return &types.Log{Address: postageAddr, Data: data, BlockNumber: blockNumber, Topics: []common.Hash{event.ID, common.BytesToHash(testNewBatchID)}}
	}
	call := func(method string) []byte {
		data, err := postageABI.Pack(method)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	var sentGasPrices []*big.Int
	tx := transactionmock.New(
		transactionmock.WithCallFunc(func(_ context.Context, req *transaction.TxRequest) ([]byte, error) {
			switch {
			case *req.To == bzzAddr: // balanceOf
				return new(big.Int).Lsh(big.NewInt(1), 64).FillBytes(make([]byte, 32)), nil
			case bytes.Equal(req.Data, call("lastPrice")):
				return big.NewInt(2).FillBytes(make([]byte, 32)), nil
			case bytes.Equal(req.Data, call("minimumValidityBlocks")):
				return big.NewInt(25).FillBytes(make([]byte, 32)), nil
			case bytes.Equal(req.Data, call("expiredBatchesExist")):
				return make([]byte, 32), nil
			}
			return nil, fmt.Errorf("unexpected call %x", req.Data)
		}),
		transactionmock.WithSendFunc(func(ctx context.Context, req *transaction.TxRequest, _ int) (common.Hash, error) {
			sentGasPrices = append(sentGasPrices, sctx.GetGasPrice(ctx))
			switch *req.To {
			case bzzAddr:
				return approveTx, nil
			case postageAddr:
				return createTx, nil
			}
			return common.Hash{}, errors.New("sent to wrong contract")
		}),
		transactionmock.WithWaitForReceiptFunc(func(_ context.Context, h common.Hash) (*types.Receipt, error) {
			switch h {
			case approveTx:
				return &types.Receipt{Status: 1}, nil
			case createTx:
				return &types.Receipt{Status: 1, TxHash: createTx, Logs: []*types.Log{createdLog()}}, nil
			}
			return nil, errors.New("unknown tx")
		}),
	)
	// The node's client, as bee builds it in NewBee.
	client := postagecontract.New(owner, postageAddr, postageABI, bzzAddr, tx, e.stamping.Issuers, e.stamping.Batches, true, 0)
	e.stamping.Contract = &node.PostageContract{
		Client:         client,
		MinFeePriority: transaction.FeePriorityLow, MaxFeePriority: transaction.FeePriorityAggressive,
		Writes: semaphore.NewWeighted(1),
	}

	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, stamping: e.stamping, batches: newBatchWrites(e.stamping)}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)

	resp, body := doRequest(t, http.MethodPost, env.URL+"/stamps/1000/20?label=bought", http.Header{"Gas-Price": {"9"}})
	if resp.StatusCode != http.StatusCreated || bee.method != "" {
		t.Fatalf("got %d %s (bee called: %q)", resp.StatusCode, body, bee.method)
	}
	want := fmt.Sprintf(`{"batchID":%q,"txHash":%q}`, hex.EncodeToString(testNewBatchID), createTx.String())
	if got := string(bytes.TrimSpace(body)); got != want {
		t.Fatalf("body %s, want %s", got, want)
	}
	for i, p := range sentGasPrices {
		if p == nil || p.Int64() != 9 {
			t.Fatalf("send %d: gas price %v, want 9", i, p)
		}
	}

	var issuer *postage.StampIssuer
	for _, si := range e.stamping.Issuers.StampIssuers() {
		if bytes.Equal(si.ID(), testNewBatchID) {
			issuer = si
		}
	}
	if issuer == nil {
		t.Fatal("new batch not in the stamp issuers")
	}
	if issuer.Label() != "bought" || issuer.Depth() != depth || issuer.BucketDepth() != postagecontract.BucketDepth ||
		issuer.BlockNumber() != blockNumber || !issuer.ImmutableFlag() || issuer.Amount().Int64() != 1000 {
		t.Fatalf("issuer label %q depth %d bucket depth %d block %d immutable %v amount %v",
			issuer.Label(), issuer.Depth(), issuer.BucketDepth(), issuer.BlockNumber(), issuer.ImmutableFlag(), issuer.Amount())
	}
}

// TestBatchWritesShareNodeLock checks that the envelope takes the node's
// batch write lock, the one bee's API takes: while bee holds it, the
// envelope's batch writes answer 429, as bee's would.
func TestBatchWritesShareNodeLock(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	nodeLock := semaphore.NewWeighted(1)
	e.stamping.Contract = &node.PostageContract{
		Client:         contractmock.New(),
		MinFeePriority: transaction.FeePriorityLow, MaxFeePriority: transaction.FeePriorityAggressive,
		Writes: nodeLock,
	}
	bw := newBatchWrites(e.stamping)
	if bw == nil || bw.writes != nodeLock {
		t.Fatal("batch writes don't use the node's lock")
	}
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	env := httptest.NewServer((&Api{beeURL: beeURL, stamping: e.stamping, batches: bw}).newRouter())
	t.Cleanup(env.Close)

	if !nodeLock.TryAcquire(1) { // a write running through bee's API
		t.Fatal("lock already held")
	}
	defer nodeLock.Release(1)
	for _, w := range []struct{ method, path string }{
		{http.MethodPost, "/stamps/1000/20"},
		{http.MethodPatch, "/stamps/topup/" + hex.EncodeToString(usableBatch().id) + "/10"},
		{http.MethodPatch, "/stamps/dilute/" + hex.EncodeToString(usableBatch().id) + "/21"},
	} {
		resp, body := doRequest(t, w.method, env.URL+w.path, nil)
		wantError(t, resp, body, http.StatusTooManyRequests, "simultaneous on-chain operations not supported")
	}
	if bee.method != "" {
		t.Fatalf("bee got %s %s; want nothing", bee.method, bee.path)
	}
}
