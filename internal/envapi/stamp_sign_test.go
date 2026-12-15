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
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// postStampSign sends POST /envelope/{address} with the batch ID header, when
// batchID isn't nil, and returns the status, body and whether bee answered.
func postStampSign(t *testing.T, env, address string, batchID *string) (int, []byte, bool) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, env+"/envelope/"+address, nil)
	if err != nil {
		t.Fatal(err)
	}
	if batchID != nil {
		req.Header.Set("Swarm-Postage-Batch-Id", *batchID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body, resp.Header.Get("X-From-Bee") == "yes"
}

// signedStamp decodes a 201 body into a stamp of batchID and the issuer.
func signedStamp(t *testing.T, body, batchID []byte) (*postage.Stamp, string) {
	t.Helper()
	var got stampSignResponse
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("body %q: %v", body, err)
	}
	field := func(name, s string, n int) []byte {
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != n {
			t.Fatalf("%s = %q, want %d bytes of hex", name, s, n)
		}
		return b
	}
	return postage.NewStamp(batchID,
		field("index", got.Index, postage.IndexSize),
		field("timestamp", got.Timestamp, 8),
		field("signature", got.Signature, 65)), got.Issuer
}

// TestStampSignByEnvelope checks that POST /envelope/{address} signs a valid
// stamp for the address with the node's batch and key, without bee, and that
// signing the same address again keeps its index, as with bee.
func TestStampSignByEnvelope(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	env, bee := stampEnv(t, nil, e.stamping)
	id := hex.EncodeToString(e.batch.id)
	addr := swarm.MustParseHexAddress(strings.Repeat("ab", 32))

	var first *postage.Stamp
	for i := range 2 {
		status, body, fromBee := postStampSign(t, env, addr.String(), &id)
		if status != http.StatusCreated || fromBee {
			t.Fatalf("status = %d (from bee %v) %s, want the envelope's 201", status, fromBee, body)
		}
		stamp, issuer := signedStamp(t, body, e.batch.id)
		if want := ethHex(e.owner); !strings.EqualFold(issuer, want) {
			t.Fatalf("issuer = %s, want %s", issuer, want)
		}
		if err := stamp.Valid(addr, e.owner, e.batch.depth, e.batch.bucketDepth, e.batch.immutable); err != nil {
			t.Fatalf("stamp not valid for %s: %v", addr, err)
		}
		if i == 0 {
			first = stamp
		} else if !bytes.Equal(stamp.Index(), first.Index()) {
			t.Fatalf("index = %x on the second signing, want %x", stamp.Index(), first.Index())
		}
	}
	if bee.method != "" {
		t.Fatalf("bee got %s %s; want nothing", bee.method, bee.path)
	}
	if n := savedStamps(t, e); n != 1 {
		t.Fatalf("saved issuer has %d stamps, want 1", n)
	}
}

// savedStamps closes the env's issuers, which saves the ones marked for
// saving, and returns the number of stamps the batch's issuer has in the
// store.
func savedStamps(t *testing.T, e *stampingEnv) uint32 {
	t.Helper()
	if err := e.closeIssuers(); err != nil {
		t.Fatal(err)
	}
	reopened, err := postage.NewService(log.Noop, e.stamping.Stamps, e.stamping.Batches, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	issuer, _, err := reopened.GetStampIssuer(e.batch.id)
	if err != nil {
		t.Fatal(err)
	}
	var n uint32
	for _, c := range issuer.Buckets() {
		n += c
	}
	return n
}

// TestStampSignNextIndex checks that another address in the same bucket takes
// the next index.
func TestStampSignNextIndex(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	env, _ := stampEnv(t, nil, e.stamping)
	id := hex.EncodeToString(e.batch.id)
	var first *postage.Stamp
	for _, a := range []string{strings.Repeat("ab", 32), "abab" + strings.Repeat("00", 30)} {
		status, body, _ := postStampSign(t, env, a, &id)
		if status != http.StatusCreated {
			t.Fatalf("status = %d %s, want 201", status, body)
		}
		stamp, _ := signedStamp(t, body, e.batch.id)
		if first == nil {
			first = stamp
			continue
		}
		if bytes.Equal(stamp.Index(), first.Index()) {
			t.Fatalf("index %x reused for another address", stamp.Index())
		}
	}
}

// ethHex is the 0x-prefixed hex of an Ethereum address.
func ethHex(b []byte) string { return "0x" + hex.EncodeToString(b) }

// TestStampSignErrors checks bee's statuses and messages for batches the
// envelope can't sign with.
func TestStampSignErrors(t *testing.T) {
	unknown := usableBatch()
	tooNew := usableBatch()
	tooNew.blockNumber = 95 // bee waits 10 blocks; the chain is at 100
	notOnChain := usableBatch()
	notOnChain.onChain = false
	lookupFails := usableBatch()
	lookupFails.existsErr = errors.New("batch store down")

	tests := []struct {
		name    string
		batch   testBatch
		header  string // batch ID sent; the env's batch when empty
		status  int
		message string
	}{
		{"unknown batch", unknown, hex.EncodeToString(bytes.Repeat([]byte{0xcc}, 32)), http.StatusNotFound, "batch with id not found"},
		{"batch too new", tooNew, "", http.StatusUnprocessableEntity, "batch not usable yet or does not exist"},
		{"batch not on chain", notOnChain, "", http.StatusUnprocessableEntity, "batch not usable yet or does not exist"},
		{"batch lookup fails", lookupFails, "", http.StatusInternalServerError, "Internal Server Error"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			env, bee := stampEnv(t, nil, e.stamping)
			id := tc.header
			if id == "" {
				id = hex.EncodeToString(e.batch.id)
			}
			status, body, _ := postStampSign(t, env, strings.Repeat("ab", 32), &id)
			checkJSONError(t, status, body, tc.status, tc.message)
			if bee.method != "" {
				t.Fatalf("bee got %s %s; want nothing", bee.method, bee.path)
			}
		})
	}
}

func checkJSONError(t *testing.T, status int, body []byte, wantStatus int, wantMessage string) {
	t.Helper()
	var got struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("body %q: %v", body, err)
	}
	if status != wantStatus || got.Code != wantStatus || got.Message != wantMessage {
		t.Fatalf("got %d %s, want %d %q", status, body, wantStatus, wantMessage)
	}
}

// TestStampSignBatchFull checks bee's 402 when the address's bucket is full.
func TestStampSignBatchFull(t *testing.T) {
	b := usableBatch()
	// Two buckets of two slots each; the addresses below all fall in bucket 0.
	b.depth, b.bucketDepth, b.immutable = 2, 1, true
	e := newStampingEnv(t, b)
	env, _ := stampEnv(t, nil, e.stamping)
	id := hex.EncodeToString(b.id)

	for i := range 3 {
		addr := strings.Repeat("00", 31) + hex.EncodeToString([]byte{byte(i)})
		status, body, _ := postStampSign(t, env, addr, &id)
		if i < 2 {
			if status != http.StatusCreated {
				t.Fatalf("address %d: status = %d %s, want 201", i, status, body)
			}
			continue
		}
		checkJSONError(t, status, body, http.StatusPaymentRequired, "batch is overissued")
	}
}

// TestStampSignFallsBackToBee checks the requests the envelope leaves to bee:
// no stamping state, and an address or batch ID that isn't 32-byte hex. Bee
// answers those with its own validation errors.
func TestStampSignFallsBackToBee(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	id := hex.EncodeToString(e.batch.id)
	addr := strings.Repeat("ab", 32)
	ptr := func(s string) *string { return &s }

	tests := []struct {
		name     string
		stamping bool
		address  string
		batchID  *string
	}{
		{"no stamping state", false, addr, &id},
		{"address not hex", true, "zz" + addr[2:], &id},
		{"short address", true, "abcd", &id},
		{"ping", true, "ping", &id},
		{"no batch id", true, addr, nil},
		{"empty batch id", true, addr, ptr("")},
		{"batch id not hex", true, addr, ptr("zz")},
		{"short batch id", true, addr, ptr("abcd")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := e.stamping
			if !tc.stamping {
				st = nil
			}
			env, bee := stampEnv(t, nil, st)
			status, body, fromBee := postStampSign(t, env, tc.address, tc.batchID)
			if status != http.StatusCreated || !fromBee {
				t.Fatalf("status = %d (from bee %v) %s, want bee's 201", status, fromBee, body)
			}
			if bee.method != http.MethodPost || bee.path != "/envelope/"+tc.address {
				t.Fatalf("bee got %s %s, want POST /envelope/%s", bee.method, bee.path, tc.address)
			}
		})
	}
}

// TestEnvelopePingOnlyGet checks that GET and HEAD /envelope/ping are the
// envelope's and other methods reach bee.
func TestEnvelopePingOnlyGet(t *testing.T) {
	env, bee := stampEnv(t, nil, nil)
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete} {
		req, _ := http.NewRequestWithContext(context.Background(), method, env+"/envelope/ping", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		own := method == http.MethodGet || method == http.MethodHead
		if fromBee := resp.Header.Get("X-From-Bee") == "yes"; fromBee == own {
			t.Fatalf("%s /envelope/ping: from bee = %v, want %v", method, fromBee, !own)
		}
	}
	if bee.method != http.MethodDelete {
		t.Fatalf("bee's last request = %s, want DELETE", bee.method)
	}
}
