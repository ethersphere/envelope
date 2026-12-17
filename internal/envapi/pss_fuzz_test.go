// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/pss"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// FuzzInProcessPSSSend feeds POST /pss/send/{topic}/{targets} requests to
// inProcessPSSSend, which reads the method, path, query, batch header and
// body length of every PSS send before bee sees them. When it takes one, it
// must be one bee takes too, parsed the same: a POST of a path without
// escapes, targets that are each one to three bytes of hex, the recipient
// given (a key bee parses) or the topic's key, a 32-byte hex batch ID and a
// body within bee's limit.
func FuzzInProcessPSSSend(f *testing.F) {
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		f.Fatal(err)
	}
	pub := hex.EncodeToString(crypto.EncodeSecp256k1PublicKey(&key.PublicKey))
	batch := strings.Repeat("ba", 32)
	// method, topic, targets, raw query, batch header, content length
	f.Add("POST", "topic", "ab", "", batch, int64(5))
	f.Add("POST", "topic", "ab,cdef,012345", "recipient="+pub, batch, int64(4096))
	f.Add("POST", "topic", "ab,", "", batch, int64(4097))
	f.Add("POST", "t", "abcdef01", "recipient=", batch, int64(-1))
	f.Add("POST", "a%2Fb", "xyz", "recipient=xyz", "abcd", int64(0))
	f.Add("PUT", "", "AB", "recipient="+pub+"&recipient=xyz", batch+"00", int64(0))

	api := &Api{stamping: &node.Stamping{}, rpc: &fakeChunks{}, overlay: swarm.NewAddress(bytes.Repeat([]byte{1}, 32)), stabilized: func() bool { return true }}
	f.Fuzz(func(t *testing.T, method, topic, targets, rawQuery, batchID string, contentLength int64) {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/pss/send/t/ab", nil)
		r.Method = method
		r.URL.RawQuery = rawQuery
		r.URL.RawPath = "/pss/send/" + topic + "/" + targets
		r.ContentLength = contentLength
		r.SetPathValue("topic", topic)
		r.SetPathValue("targets", targets)
		r.Header.Set(beeapi.SwarmPostageBatchIdHeader, batchID)

		req, ok := api.inProcessPSSSend(r)
		if !ok {
			return
		}
		if method != http.MethodPost || contentLength > pssBodyLimit || strings.Contains(r.URL.EscapedPath(), "%") {
			t.Fatalf("took %s with content length %d, path %q", method, contentLength, r.URL.EscapedPath())
		}
		if req.topic != pss.NewTopic(topic) {
			t.Fatalf("topic %x, want %x", req.topic, pss.NewTopic(topic))
		}
		parts := strings.Split(targets, ",")
		if len(parts) != len(req.targets) {
			t.Fatalf("took %d targets from %q", len(req.targets), targets)
		}
		for i, p := range parts {
			b, err := hex.DecodeString(p)
			if err != nil || len(b) == 0 || len(b) > pssMaxTargetLen || !bytes.Equal(b, req.targets[i]) {
				t.Fatalf("took target %q as %x", p, req.targets[i])
			}
		}
		if v, ok := r.URL.Query()["recipient"]; ok {
			want, err := pss.ParseRecipient(v[0])
			if v[0] == "" || err != nil || !want.Equal(req.recipient) {
				t.Fatalf("took recipient %q", v[0])
			}
		} else if !crypto.Secp256k1PrivateKeyFromBytes(req.topic[:]).PublicKey.Equal(req.recipient) {
			t.Fatal("recipient is not the topic's key")
		}
		b, err := hex.DecodeString(batchID)
		if err != nil || len(b) != swarm.HashSize || !bytes.Equal(b, req.batchID) {
			t.Fatalf("took batch ID %q", batchID)
		}
	})
}
