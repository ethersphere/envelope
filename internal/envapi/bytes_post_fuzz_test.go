// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/node"
)

// FuzzInProcessBytesPost feeds POST /bytes headers to inProcessBytesPost,
// which decides from them alone whether the envelope uploads the data or bee
// does. It must leave the body unread. When it takes the upload, the request
// must have a batch ID and no ACT, every header it read must parse as bee
// parses it, and the upload must be stored (deferred, bee's default, or
// pinned) under the requested tag, or direct when bee would push it directly.
func FuzzInProcessBytesPost(f *testing.F) {
	batch := strings.Repeat("ab", 32)
	addr := strings.Repeat("cd", 32)
	// A header is sent only when its value doesn't start with "-".
	// batch, deferred, pin, act, encrypt, tag, history, level
	f.Add(batch, "false", "-", "-", "-", "-", "-", "-")     // direct: in-process
	f.Add(batch, "-", "-", "-", "-", "-", "-", "-")         // deferred by default: stored
	f.Add(batch, "true", "-", "-", "-", "-", "-", "-")      // deferred: stored
	f.Add(batch, "-", "-", "-", "-", "42", "-", "-")        // deferred with a tag: stored
	f.Add(batch, "0", "false", "0", "true", "7", addr, "4") // every header, in-process
	f.Add(batch, "false", "true", "-", "-", "-", "-", "-")  // pinned: stored
	f.Add(batch, "false", "-", "true", "-", "-", "-", "-")  // ACT: bee's
	f.Add(batch, "false", "-", "-", "x", "-", "-", "-")     // encrypt malformed
	f.Add(batch, "false", "-", "-", "-", "18446744073709551616", "-", "-")
	f.Add(batch, "false", "-", "-", "-", "-", "zz", "-")
	f.Add(batch, "false", "-", "-", "-", "-", "-", "5")
	f.Add(batch, "false", "-", "-", "-", "-", "-", "256")
	f.Add(batch, "", "-", "-", "-", "-", "-", "-")
	f.Add("", "false", "-", "-", "-", "-", "-", "-")
	f.Add("abc", "false", "-", "-", "-", "-", "-", "-")
	f.Add("ab", "false", "-", "-", "-", "-", "-", "-")
	f.Add("-", "false", "-", "-", "-", "-", "-", "-")

	api := &Api{chunks: &fakeChunks{}, stamping: &node.Stamping{}, uploads: newUploadStore(f)}
	body := []byte("fuzz body")
	f.Fuzz(func(t *testing.T, batchH, deferredH, pinH, actH, encryptH, tagH, historyH, levelH string) {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/bytes", bytes.NewReader(body))
		sent := map[string]string{}
		for name, v := range map[string]string{
			beeapi.SwarmPostageBatchIdHeader:    batchH,
			beeapi.SwarmDeferredUploadHeader:    deferredH,
			beeapi.SwarmPinHeader:               pinH,
			beeapi.SwarmActHeader:               actH,
			beeapi.SwarmEncryptHeader:           encryptH,
			beeapi.SwarmTagHeader:               tagH,
			beeapi.SwarmActHistoryAddressHeader: historyH,
			beeapi.SwarmRedundancyLevelHeader:   levelH,
		} {
			if strings.HasPrefix(v, "-") || !isValidHeaderValue(v) {
				continue
			}
			r.Header.Set(name, v)
			sent[name] = r.Header.Get(name)
		}

		req, ok := api.inProcessBytesPost(r)
		if rest, err := io.ReadAll(r.Body); err != nil || !bytes.Equal(rest, body) {
			t.Fatalf("body after inProcessBytesPost is %q (%v), want it unread", rest, err)
		}
		if !ok {
			return
		}

		parseBool := func(name string) (bool, bool) {
			v, present := sent[name]
			if !present {
				return false, false
			}
			b, err := strconv.ParseBool(v)
			if err != nil {
				t.Fatalf("took %s %q, which bee refuses", name, v)
			}
			return b, true
		}
		deferred, present := parseBool(beeapi.SwarmDeferredUploadHeader)
		pin, _ := parseBool(beeapi.SwarmPinHeader)
		if wantStored := deferred || !present || pin; req.stored != wantStored || req.pin != pin {
			t.Fatalf("stored %t, pin %t; want %t, %t (deferred %q, pin %q)", req.stored, req.pin, wantStored, pin,
				sent[beeapi.SwarmDeferredUploadHeader], sent[beeapi.SwarmPinHeader])
		}
		if b, _ := parseBool(beeapi.SwarmActHeader); b {
			t.Fatal("took an ACT upload")
		}
		if b, _ := parseBool(beeapi.SwarmEncryptHeader); b != req.encrypt {
			t.Fatalf("encrypt = %t, want %t", req.encrypt, b)
		}
		want, err := hex.DecodeString(sent[beeapi.SwarmPostageBatchIdHeader])
		if err != nil || len(want) == 0 || !bytes.Equal(req.batchID, want) {
			t.Fatalf("took batch header %q as batch %x", sent[beeapi.SwarmPostageBatchIdHeader], req.batchID)
		}
		var wantTag uint64
		if v, present := sent[beeapi.SwarmTagHeader]; present {
			tag, err := strconv.ParseUint(v, 10, 64)
			if err != nil {
				t.Fatalf("took tag %q, which bee refuses", v)
			}
			if req.stored {
				wantTag = tag
			}
		}
		if req.tag != wantTag {
			t.Fatalf("tag %d, want %d", req.tag, wantTag)
		}
		if !req.rLevel.Validate() {
			t.Fatalf("took redundancy level %d", req.rLevel)
		}
		if _, present := sent[beeapi.SwarmRedundancyLevelHeader]; !present && req.rLevel != redundancy.DefaultUploadLevel {
			t.Fatalf("redundancy level %d without the header, want bee's default", req.rLevel)
		}
	})
}
