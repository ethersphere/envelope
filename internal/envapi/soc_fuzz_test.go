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
	"net/url"
	"strconv"
	"strings"
	"testing"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// FuzzInProcessSOCUpload feeds POST /soc/{owner}/{id} requests to
// inProcessSOCUpload, which reads the path, the sig query, the headers and the
// body of every SOC upload before bee sees them. Whatever it decides, bee must
// still be able to read the body as it came. When it takes the upload, it must
// have one stamp source, headers that parse as bee parses them, be stored
// exactly when bee stores it (deferred or pinned, where deferred is the
// header's value or, without it, a tag above 0), and be a valid SOC at the
// address bee computes from the path.
func FuzzInProcessSOCUpload(f *testing.F) {
	s := newTestSOC(f, "fuzz soc payload")
	batch := strings.Repeat("ab", 32)
	long := make([]byte, swarm.ChunkWithSpanSize+1)

	// owner, id, sig, batch ID, deferred value, send deferred, tag, pin, body
	// (a tag is sent as "1", a pin as "true")
	f.Add(s.owner, s.id, s.sig, batch, "", false, false, false, s.body)            // taken
	f.Add(s.owner, s.id, s.sig, batch, "false", true, false, false, s.body)        // deferred false: taken
	f.Add(s.owner, s.id, s.sig, batch, "true", true, false, false, s.body)         // deferred: stored
	f.Add(s.owner, s.id, s.sig, batch, "x", true, false, false, s.body)            // deferred not a bool
	f.Add(s.owner, s.id, s.sig, batch, "", false, true, false, s.body)             // tag: stored
	f.Add(s.owner, s.id, s.sig, batch, "false", true, true, false, s.body)         // tag, deferred false: direct
	f.Add(s.owner, s.id, s.sig, batch, "", false, false, true, s.body)             // pin: stored
	f.Add(s.owner, s.id, s.sig, batch, "false", true, false, true, s.body)         // pin, deferred false: stored
	f.Add(s.owner, s.id, s.sig, "", "", false, false, false, s.body)               // empty batch ID
	f.Add("zz", s.id, s.sig, batch, "", false, false, false, s.body)               // owner not hex
	f.Add(s.owner[2:], s.id, s.sig, batch, "", false, false, false, s.body)        // owner short
	f.Add(s.owner, s.id+"00", s.sig, batch, "", false, false, false, s.body)       // id long
	f.Add(s.owner, s.id, s.sig[2:], batch, "", false, false, false, s.body)        // sig short
	f.Add(s.owner, s.id, "", batch, "", false, false, false, s.body)               // no sig
	f.Add(s.owner, s.id, s.sig, batch, "", false, false, false, s.body[:7])        // body shorter than a span
	f.Add(s.owner, s.id, s.sig, batch, "", false, false, false, s.body[:8])        // span only
	f.Add(s.owner, s.id, s.sig, batch, "", false, false, false, long)              // body one byte too long
	f.Add(s.owner, s.id, s.sig, batch, "", false, false, false, append(s.body, 0)) // body changed

	api := &Api{chunks: &fakeChunks{}, stamping: &node.Stamping{}, uploads: newUploadStore(f)}
	f.Fuzz(func(t *testing.T, owner, id, sig, batchHeader, deferred string, sendDeferred, tag, pin bool, body []byte) {
		if !isValidHeaderValue(batchHeader) || !isValidHeaderValue(deferred) {
			return
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/soc/x/y?sig="+url.QueryEscape(sig), bytes.NewReader(body))
		r.SetPathValue("owner", owner)
		r.SetPathValue("id", id)
		r.Header.Set(beeapi.SwarmPostageBatchIdHeader, batchHeader)
		if sendDeferred {
			r.Header.Set(beeapi.SwarmDeferredUploadHeader, deferred)
		}
		if tag {
			r.Header.Set(beeapi.SwarmTagHeader, "1")
		}
		if pin {
			r.Header.Set(beeapi.SwarmPinHeader, "true")
		}

		up, ok := api.inProcessSOCUpload(r)

		rest, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body after inProcessSOCUpload: %v", err)
		}
		if !bytes.Equal(rest, body) {
			t.Fatalf("body after inProcessSOCUpload is %d bytes, want the %d bytes sent", len(rest), len(body))
		}
		if !ok {
			return
		}
		isDeferred := tag
		if sendDeferred {
			d, err := strconv.ParseBool(deferred)
			if err != nil {
				t.Fatalf("took an upload with deferred %q, which bee refuses", deferred)
			}
			isDeferred = d
		}
		var wantTag uint64
		if tag && (isDeferred || pin) {
			wantTag = 1
		}
		if up.stored != (isDeferred || pin) || up.pin != pin || up.tag != wantTag {
			t.Fatalf("took tag %t, pin %t, deferred %q (sent %t) as stored %t, pin %t, tag %d", tag, pin, deferred, sendDeferred, up.stored, up.pin, up.tag)
		}
		if want, err := hex.DecodeString(batchHeader); err != nil || !bytes.Equal(up.batchID, want) || up.stamp != nil {
			t.Fatalf("took batch header %q as batch %x, stamp %x", batchHeader, up.batchID, up.stamp)
		}
		ownerBytes, _ := hex.DecodeString(owner)
		idBytes, _ := hex.DecodeString(id)
		want, err := soc.CreateAddress(idBytes, ownerBytes)
		if err != nil || !up.addr.Equal(want) {
			t.Fatalf("took an upload at %s, want the address of owner %q and id %q", up.addr, owner, id)
		}
		if !soc.Valid(swarm.NewChunk(up.addr, up.data)) {
			t.Fatal("took an upload that is not a valid SOC")
		}
		if n := len(up.data); n > swarm.SocMaxChunkSize {
			t.Fatalf("took an upload of %d bytes", n)
		}
	})
}
