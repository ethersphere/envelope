// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/accesscontrol"
	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/pss"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// FuzzInProcessBytesGetACT feeds GET /bytes/{address} requests with ACT
// headers to inProcessBytesGet. When it takes one, every ACT header sent
// parses as bee parses it; with a publisher and a history it is an ACT
// download of the hex reference, of any length, with those values and the
// timestamp sent (latest if none); otherwise a plain download of a
// non-empty reference of 32 or 64 bytes.
func FuzzInProcessBytesGetACT(f *testing.F) {
	ref := strings.Repeat("ab", 32)
	actRef := ref + ref + strings.Repeat("cd", 16) + "10"

	// address, publisher, send it, history, send it, timestamp, send it
	f.Add(actRef, testPublisher, true, ref, true, "", false)                   // taken, ACT
	f.Add(actRef, testPublisher, true, ref, true, "1700000000", true)          // timestamp
	f.Add(actRef, testPublisher, true, ref, true, "-1", true)                  // negative timestamp
	f.Add(actRef, testPublisher, true, ref, true, "now", true)                 // bad timestamp
	f.Add(actRef, testPublisher, true, ref, true, "", true)                    // empty timestamp
	f.Add(actRef, "02ab", true, ref, true, "", false)                          // bad publisher
	f.Add(actRef, testPublisher[2:], true, ref, true, "", false)               // uncompressed prefix missing
	f.Add(actRef, testPublisher, true, "zz", true, "", false)                  // bad history
	f.Add(actRef, testPublisher, true, "", true, "", false)                    // empty history
	f.Add(actRef, testPublisher, true, ref, false, "", false)                  // no history: plain, 81 bytes
	f.Add(ref, testPublisher, true, "", false, "", false)                      // publisher only: plain
	f.Add(ref, "", false, ref, true, "1", true)                                // history only: plain
	f.Add(strings.Repeat("00", 32), testPublisher, true, ref, true, "", false) // zero reference with ACT
	f.Add("", testPublisher, true, ref, true, "", false)                       // empty reference with ACT

	access, _ := newAccess(f)
	api := &Api{chunks: &fakeChunks{}, access: access}
	f.Fuzz(func(t *testing.T, address, publisher string, sendPublisher bool, history string, sendHistory bool, timestamp string, sendTimestamp bool) {
		if !isValidHeaderValue(publisher) || !isValidHeaderValue(history) || !isValidHeaderValue(timestamp) {
			return
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bytes/x", nil)
		r.SetPathValue("address", address)
		if sendPublisher {
			r.Header.Set(beeapi.SwarmActPublisherHeader, publisher)
		}
		if sendHistory {
			r.Header.Set(beeapi.SwarmActHistoryAddressHeader, history)
		}
		if sendTimestamp {
			r.Header.Set(beeapi.SwarmActTimestampHeader, timestamp)
		}

		req, ok := api.inProcessBytesGet(r)
		if !ok {
			return
		}
		want, err := hex.DecodeString(address)
		if err != nil || !bytes.Equal(req.address.Bytes(), want) {
			t.Fatalf("took address %q as %s", address, req.address)
		}
		wantTimestamp := accesscontrol.LatestTimestamp
		if sendTimestamp {
			if wantTimestamp, err = strconv.ParseInt(timestamp, 10, 64); err != nil {
				t.Fatalf("took Swarm-Act-Timestamp %q, which bee refuses", timestamp)
			}
		}
		var wantPublisher []byte
		if sendPublisher {
			k, err := pss.ParseRecipient(publisher)
			if err != nil {
				t.Fatalf("took Swarm-Act-Publisher %q, which bee refuses", publisher)
			}
			wantPublisher = crypto.EncodeSecp256k1PublicKey(k)
		}
		var wantHistory swarm.Address
		if sendHistory {
			if wantHistory, err = swarm.ParseHexAddress(history); err != nil {
				t.Fatalf("took Swarm-Act-History-Address %q, which bee refuses", history)
			}
		}

		if !sendPublisher || !sendHistory {
			if req.act != nil {
				t.Fatalf("took an ACT download without a publisher and a history")
			}
			if (len(want) != swarm.HashSize && len(want) != 2*swarm.HashSize) || swarm.NewAddress(want[:swarm.HashSize]).IsZero() {
				t.Fatalf("took the plain download of %q", address)
			}
			return
		}
		if req.act == nil {
			t.Fatalf("took a download with a publisher and a history as plain")
		}
		if got := crypto.EncodeSecp256k1PublicKey(req.act.publisher); !bytes.Equal(got, wantPublisher) {
			t.Fatalf("took publisher %q as %x", publisher, got)
		}
		if !req.act.history.Equal(wantHistory) {
			t.Fatalf("took history %q as %s", history, req.act.history)
		}
		if req.act.timestamp != wantTimestamp {
			t.Fatalf("took timestamp %d, want %d", req.act.timestamp, wantTimestamp)
		}
	})
}
