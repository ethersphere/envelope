// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Copied from github.com/ethersphere/bee/v2 at bee commit b485410b20180e5bee522d1c3a5a7d460008fe40.

package jsonhttp_test

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ethersphere/envelope/pkg/jsonhttp"
)

// TestRespondEncodeError guards against Respond panicking when the response
// value cannot be encoded as JSON.
func TestRespondEncodeError(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		response any
	}{
		{name: "unsupported value", response: struct{ Value float64 }{Value: math.NaN()}},
		{name: "unsupported type", response: map[bool]string{true: ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			w := httptest.NewRecorder()
			jsonhttp.Respond(w, http.StatusNotFound, tc.response)

			if w.Code != http.StatusInternalServerError {
				t.Fatalf("got status %d, want %d", w.Code, http.StatusInternalServerError)
			}
			var got jsonhttp.StatusResponse
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatalf("decode body %q: %v", w.Body.String(), err)
			}
			if got.Code != http.StatusInternalServerError {
				t.Fatalf("got body code %d, want %d", got.Code, http.StatusInternalServerError)
			}
			if !strings.Contains(got.Message, "json: unsupported") {
				t.Fatalf("got message %q, want the encoding error", got.Message)
			}
		})
	}
}
