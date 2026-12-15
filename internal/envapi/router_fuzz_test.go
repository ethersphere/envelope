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
	"strings"
	"testing"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// FuzzInProcessUpload feeds POST /chunks requests to inProcessUpload, which
// reads the body and headers of every chunk upload before bee sees them.
// Whatever it decides, bee must still be able to read the body as it came. When
// it takes the upload, the request must be one the envelope may push itself:
// no tag, and either a caller's stamp or a batch ID for the envelope to stamp
// with, not both.
func FuzzInProcessUpload(f *testing.F) {
	payload := []byte("fuzz chunk payload")
	ch, err := cac.New(payload)
	if err != nil {
		f.Fatal(err)
	}
	stamp, err := postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65)).MarshalBinary()
	if err != nil {
		f.Fatal(err)
	}
	validStamp := hex.EncodeToString(stamp)
	validBatch := strings.Repeat("ab", 32)

	// stamp header, batch header, whether each is sent, tag, body
	f.Add(validStamp, "", true, false, false, ch.Data())                             // caller's stamp: in-process
	f.Add("", validBatch, false, true, false, ch.Data())                             // batch ID: stamped in-process
	f.Add(validStamp, validBatch, true, true, false, ch.Data())                      // both: bee's
	f.Add(validStamp, "", true, false, true, ch.Data())                              // tagged stamp: bee's
	f.Add("", validBatch, false, true, true, ch.Data())                              // tagged batch: bee's
	f.Add("", "", false, false, false, ch.Data())                                    // neither
	f.Add("", "", true, false, false, ch.Data())                                     // empty stamp
	f.Add("", "", false, true, false, ch.Data())                                     // empty batch ID
	f.Add("zz", "", true, false, false, ch.Data())                                   // stamp not hex
	f.Add("", "zz", false, true, false, ch.Data())                                   // batch ID not hex
	f.Add("", "abc", false, true, false, ch.Data())                                  // batch ID odd length
	f.Add("", "ab", false, true, false, ch.Data())                                   // batch ID one byte
	f.Add(validStamp[:len(validStamp)-2], "", true, false, false, ch.Data())         // stamp one byte short
	f.Add(validStamp, "", true, false, false, []byte{})                              // empty body
	f.Add(validStamp, "", true, false, false, make([]byte, swarm.SpanSize-1))        // shorter than a span
	f.Add("", validBatch, false, true, false, make([]byte, swarm.SpanSize))          // span only
	f.Add(validStamp, "", true, false, false, make([]byte, swarm.ChunkWithSpanSize)) // full chunk
	f.Add("", validBatch, false, true, false, make([]byte, swarm.SocMaxChunkSize))   // largest accepted
	f.Add(validStamp, "", true, false, false, make([]byte, swarm.SocMaxChunkSize+1)) // one byte too long

	api := &Api{chunks: &fakeChunks{}, stamping: &node.Stamping{}}
	f.Fuzz(func(t *testing.T, stampHeader, batchHeader string, sendStamp, sendBatch, tagHeader bool, body []byte) {
		if !isValidHeaderValue(stampHeader) || !isValidHeaderValue(batchHeader) {
			return
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/chunks", bytes.NewReader(body))
		if sendStamp {
			r.Header.Set(beeapi.SwarmPostageStampHeader, stampHeader)
		}
		if sendBatch {
			r.Header.Set(beeapi.SwarmPostageBatchIdHeader, batchHeader)
		}
		if tagHeader {
			r.Header.Set(beeapi.SwarmTagHeader, "1")
		}

		up, ok := api.inProcessUpload(r)

		rest, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body after inProcessUpload: %v", err)
		}
		if !bytes.Equal(rest, body) {
			t.Fatalf("body after inProcessUpload is %d bytes, want the %d bytes sent", len(rest), len(body))
		}
		if !ok {
			return
		}
		if tagHeader {
			t.Fatal("took an upload with Swarm-Tag, which is bee's")
		}
		if sendStamp == sendBatch {
			t.Fatalf("took an upload with stamp header %v and batch header %v; want exactly one", sendStamp, sendBatch)
		}
		if !up.addr.IsValidNonEmpty() {
			t.Fatalf("took an upload with address %q", up.addr)
		}
		if !bytes.Equal(up.data, body) {
			t.Fatal("took an upload whose data is not the body")
		}
		if n := len(up.data); n < swarm.SpanSize || n > swarm.SocMaxChunkSize {
			t.Fatalf("took an upload of %d bytes", n)
		}
		if sendBatch {
			want, err := hex.DecodeString(batchHeader)
			if err != nil || len(want) == 0 || !bytes.Equal(up.batchID, want) || up.stamp != nil {
				t.Fatalf("took batch header %q as batch %x, stamp %x", batchHeader, up.batchID, up.stamp)
			}
			return
		}
		if up.batchID != nil {
			t.Fatal("took a caller-stamped upload with a batch ID")
		}
		if err := new(postage.Stamp).UnmarshalBinary(up.stamp); err != nil {
			t.Fatalf("took an upload with a stamp that does not unmarshal: %v", err)
		}
		if want, _ := hex.DecodeString(stampHeader); !bytes.Equal(up.stamp, want) {
			t.Fatal("took an upload whose stamp is not the header's")
		}
	})
}

// FuzzChunkAddress checks that chunkAddress never panics, and that an address
// it returns is a valid one, equal to the content address for a CAC.
func FuzzChunkAddress(f *testing.F) {
	ch, err := cac.New([]byte("fuzz chunk payload"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(ch.Data())
	f.Add([]byte{})
	f.Add(make([]byte, swarm.SpanSize))
	f.Add(make([]byte, swarm.ChunkWithSpanSize))
	f.Add(make([]byte, swarm.ChunkWithSpanSize+1))
	f.Add(make([]byte, swarm.SocMaxChunkSize))

	f.Fuzz(func(t *testing.T, data []byte) {
		addr, err := chunkAddress(data)
		if err != nil {
			return
		}
		if !addr.IsValidNonEmpty() {
			t.Fatalf("address %q for %d bytes of data", addr, len(data))
		}
		if c, err := cac.NewWithDataSpan(data); err == nil && !c.Address().Equal(addr) {
			t.Fatalf("address %s, want the CAC address %s", addr, c.Address())
		}
	})
}

// FuzzOrigin checks the origin rules on arbitrary Origin, Host and
// Sec-Fetch-Site values: no panics, a case-insensitive and symmetric origin
// comparison, and a listed origin that is always allowed.
func FuzzOrigin(f *testing.F) {
	f.Add("https://allowed.example", "https://allowed.example", "127.0.0.1:1733", "cross-site", true)
	f.Add("https://other.example", "https://allowed.example", "127.0.0.1:1733", "same-site", true)
	f.Add("http://127.0.0.1:1733", "", "127.0.0.1:1733", "", true)
	f.Add("HTTP://LOCALHOST:1733", "", "localhost:1733", "", true)
	f.Add("null", "*", "127.0.0.1:1733", "none", false)
	f.Add("", "", "", "", true)
	f.Add("://\x00", "\xff", "[::1", "same-origin", true)

	f.Fuzz(func(t *testing.T, origin, allowed, host, fetchSite string, write bool) {
		if equalASCIIFold(origin, allowed) != equalASCIIFold(allowed, origin) {
			t.Fatalf("equalASCIIFold(%q, %q) is not symmetric", origin, allowed)
		}
		if !equalASCIIFold(origin, asciiUpper(origin)) {
			t.Fatalf("equalASCIIFold(%q, %q) = false, want true", origin, asciiUpper(origin))
		}
		for _, v := range []string{origin, host, fetchSite} {
			if !isValidHeaderValue(v) {
				return
			}
		}

		method := http.MethodGet
		if write {
			method = http.MethodPost
		}
		r := httptest.NewRequestWithContext(t.Context(), method, "/chunks", nil)
		r.Host = host
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		if fetchSite != "" {
			r.Header.Set("Sec-Fetch-Site", fetchSite)
		}
		var allowedOrigins []string
		if allowed != "" {
			allowedOrigins = []string{allowed}
		}

		forbidden := isForbiddenCrossOriginRequest(r, allowedOrigins)
		permitted := checkOrigin(r, allowedOrigins)
		if !write && forbidden {
			t.Fatalf("a GET is forbidden (origin %q, host %q)", origin, host)
		}
		if origin != "" && origin == allowed && allowed != "*" && (forbidden || !permitted) {
			t.Fatalf("listed origin %q: forbidden %t, checkOrigin %t", origin, forbidden, permitted)
		}
	})
}

// asciiUpper upper-cases ASCII letters only, as origin comparison folds them.
func asciiUpper(s string) string {
	return strings.Map(func(r rune) rune {
		if 'a' <= r && r <= 'z' {
			return r - 'a' + 'A'
		}
		return r
	}, s)
}

// isValidHeaderValue reports whether s can be sent as a header value, so a
// fuzzed value tests the handler and not net/http's header validation.
func isValidHeaderValue(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 && c != '\t' || c == 0x7f {
			return false
		}
	}
	return true
}
