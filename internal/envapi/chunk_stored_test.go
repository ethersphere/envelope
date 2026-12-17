// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	testingc "github.com/ethersphere/bee/v2/pkg/storage/testing"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// callerStamp returns a serialized stamp for ch made with st's batch and key,
// as a client signs one with POST /envelope/{address}.
func callerStamp(t *testing.T, st *stampingEnv, ch swarm.Chunk) string {
	t.Helper()
	stamp, err := (&Api{stamping: st.stamping}).stampChunk(st.batch.id, ch.Address(), ch.Data())
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(stamp)
}

// storedResult is what a stored chunk upload answered.
type storedResult struct {
	status  int
	header  http.Header
	body    []byte
	ref     swarm.Address
	message string
}

func postStored(t *testing.T, env, path string, body []byte, header map[string]string) storedResult {
	t.Helper()
	resp, b := postSOC(t, env, path, body, header)
	var got struct {
		Reference swarm.Address `json:"reference"`
		Message   string        `json:"message"`
	}
	_ = json.Unmarshal(b, &got)
	return storedResult{status: resp.StatusCode, header: resp.Header, body: b, ref: got.Reference, message: got.Message}
}

// checkStored checks a stored chunk upload's answer and the upload store: 201
// with the chunk's reference, Swarm-Tag naming tag (any new one when tag is
// 0), nothing proxied or pushed directly, the chunk in the store, a tag that
// counts one chunk and keeps root, and the pin. It returns the tag.
func checkStored(t *testing.T, got storedResult, bee *fakeBee, chunks *fakeChunks, db *storer.DB, ch swarm.Chunk, tag uint64, root swarm.Address, pin bool) uint64 {
	t.Helper()
	if got.status != http.StatusCreated || !got.ref.Equal(ch.Address()) {
		t.Fatalf("got %d %s, want 201 with reference %s", got.status, got.body, ch.Address())
	}
	if bee.method != "" || len(chunks.uploads) != 0 {
		t.Fatalf("bee got %q, node pushed %d chunks; want the upload stored in-process", bee.method, len(chunks.uploads))
	}
	if v := got.header.Get("Access-Control-Expose-Headers"); v != "Swarm-Tag" {
		t.Fatalf("Access-Control-Expose-Headers = %q, want Swarm-Tag", v)
	}
	gotTag, err := strconv.ParseUint(got.header.Get("Swarm-Tag"), 10, 64)
	if err != nil || gotTag == 0 || (tag != 0 && gotTag != tag) {
		t.Fatalf("Swarm-Tag = %q, want a tag (%d if given)", got.header.Get("Swarm-Tag"), tag)
	}
	stored, err := db.ChunkStore().Get(t.Context(), ch.Address())
	if err != nil || !bytes.Equal(stored.Data(), ch.Data()) {
		t.Fatalf("chunk %s not in the upload store as sent (%v)", ch.Address(), err)
	}
	s, err := db.Session(gotTag)
	if err != nil {
		t.Fatal(err)
	}
	if s.Split != 1 || !s.Address.Equal(root) {
		t.Fatalf("tag split %d, address %s; want 1, %s", s.Split, s.Address, root)
	}
	if has, err := db.HasPin(ch.Address()); err != nil || has != pin {
		t.Fatalf("pinned %t (%v), want %t", has, err, pin)
	}
	return gotTag
}

// newTag makes a tag in db, as POST /tags does.
func newTag(t *testing.T, db *storer.DB) uint64 {
	t.Helper()
	s, err := db.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	return s.TagID
}

// TestChunkPostStored checks that POST /chunks with a tag puts the chunk in
// the node's upload store under that tag, stamped with the node's batch or
// with the caller's stamp, as bee does; Swarm-Pin is ignored on this route,
// as in bee, and tag 0 is a direct upload.
func TestChunkPostStored(t *testing.T) {
	cacChunk, err := cac.New([]byte("tagged chunk"))
	if err != nil {
		t.Fatal(err)
	}
	socChunk := testingc.GenerateTestRandomSoChunk(t, testingc.GenerateTestRandomChunk())

	for _, tc := range []struct {
		name   string
		chunk  swarm.Chunk
		caller bool     // the caller's stamp instead of a batch ID
		header []string // besides the stamp and the tag
	}{
		{name: "cac, batch id", chunk: cacChunk},
		{name: "cac, caller's stamp", chunk: cacChunk, caller: true},
		{name: "soc, batch id", chunk: socChunk},
		{name: "soc, caller's stamp", chunk: socChunk, caller: true},
		{name: "pin ignored", chunk: cacChunk, header: []string{"Swarm-Pin", "true"}},
		{name: "deferred false ignored", chunk: cacChunk, header: []string{"Swarm-Deferred-Upload", "false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{}
			db := newUploadStore(t)
			env, bee := storedEnv(t, e, chunks, db)
			tag := newTag(t, db)

			header := map[string]string{"Swarm-Tag": strconv.FormatUint(tag, 10)}
			if tc.caller {
				header["Swarm-Postage-Stamp"] = callerStamp(t, e, tc.chunk)
			} else {
				header["Swarm-Postage-Batch-Id"] = hex.EncodeToString(e.batch.id)
			}
			for i := 0; i+1 < len(tc.header); i += 2 {
				header[tc.header[i]] = tc.header[i+1]
			}
			got := postStored(t, env, "/chunks", tc.chunk.Data(), header)
			// bee's POST /chunks saves the zero address on the tag.
			checkStored(t, got, bee, chunks, db, tc.chunk, tag, swarm.ZeroAddress, false)
			// The envelope signed one stamp: for the caller in callerStamp, or
			// for the upload.
			if n := savedStamps(t, e); n != 1 {
				t.Fatalf("saved issuer has %d stamps, want 1", n)
			}
		})
	}

	t.Run("tag 0 is direct", func(t *testing.T) {
		e := newStampingEnv(t, usableBatch())
		chunks := &fakeChunks{}
		db := newUploadStore(t)
		env, bee := storedEnv(t, e, chunks, db)
		got := postStored(t, env, "/chunks", cacChunk.Data(), map[string]string{
			"Swarm-Tag": "0", "Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id),
		})
		if got.status != http.StatusCreated || bee.method != "" || len(chunks.uploads) != 1 || got.header.Get("Swarm-Tag") != "" {
			t.Fatalf("got %d %s, bee %q, %d pushed, Swarm-Tag %q; want 201, one push, no tag",
				got.status, got.body, bee.method, len(chunks.uploads), got.header.Get("Swarm-Tag"))
		}
		if has, _ := db.ChunkStore().Has(t.Context(), cacChunk.Address()); has {
			t.Fatal("a direct upload is in the upload store")
		}
	})
}

// TestSOCPostStored checks that a deferred or pinned POST /soc puts the SOC
// in the node's upload store, as bee does: Swarm-Deferred-Upload decides when
// present, otherwise a tag above 0 makes the upload deferred; a stored upload
// without a tag gets a new one, and the tag keeps the SOC's address.
func TestSOCPostStored(t *testing.T) {
	s := newTestSOC(t, "stored soc")

	for _, tc := range []struct {
		name   string
		header []string // besides the stamp
		oldTag bool     // name a tag made before in Swarm-Tag
		caller bool     // the caller's stamp instead of a batch ID
		pin    bool
	}{
		{name: "deferred", header: []string{"Swarm-Deferred-Upload", "true"}},
		{name: "deferred, caller's stamp", header: []string{"Swarm-Deferred-Upload", "true"}, caller: true},
		{name: "tag means deferred", oldTag: true},
		{name: "deferred with tag", header: []string{"Swarm-Deferred-Upload", "true"}, oldTag: true},
		{name: "deferred, tag 0", header: []string{"Swarm-Deferred-Upload", "true", "Swarm-Tag", "0"}},
		{name: "pinned", header: []string{"Swarm-Pin", "true"}, pin: true},
		{name: "pinned direct", header: []string{"Swarm-Pin", "true", "Swarm-Deferred-Upload", "false"}, pin: true},
		{name: "pinned with tag", header: []string{"Swarm-Pin", "true"}, oldTag: true, pin: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{}
			db := newUploadStore(t)
			env, bee := storedEnv(t, e, chunks, db)

			header := map[string]string{}
			if tc.caller {
				header["Swarm-Postage-Stamp"] = callerStamp(t, e, s.chunk)
			} else {
				header["Swarm-Postage-Batch-Id"] = hex.EncodeToString(e.batch.id)
			}
			for i := 0; i+1 < len(tc.header); i += 2 {
				header[tc.header[i]] = tc.header[i+1]
			}
			var tag uint64
			if tc.oldTag {
				tag = newTag(t, db)
				header["Swarm-Tag"] = strconv.FormatUint(tag, 10)
			}
			got := postStored(t, env, s.path(), s.body, header)
			checkStored(t, got, bee, chunks, db, s.chunk, tag, s.chunk.Address(), tc.pin)
			if n := savedStamps(t, e); n != 1 {
				t.Fatalf("saved issuer has %d stamps, want 1", n)
			}
		})
	}

	// A tag with Swarm-Deferred-Upload: false is direct, and bee doesn't
	// look the tag up.
	t.Run("tag with deferred false is direct", func(t *testing.T) {
		e := newStampingEnv(t, usableBatch())
		chunks := &fakeChunks{}
		db := newUploadStore(t)
		env, bee := storedEnv(t, e, chunks, db)
		got := postStored(t, env, s.path(), s.body, map[string]string{
			"Swarm-Tag": "999", "Swarm-Deferred-Upload": "false", "Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id),
		})
		if got.status != http.StatusCreated || bee.method != "" || len(chunks.uploads) != 1 || got.header.Get("Swarm-Tag") != "" {
			t.Fatalf("got %d %s, bee %q, %d pushed, Swarm-Tag %q; want 201, one push, no tag",
				got.status, got.body, bee.method, len(chunks.uploads), got.header.Get("Swarm-Tag"))
		}
	})
}

// TestChunkStoredErrors checks that stored POST /chunks and POST /soc fail
// with bee's status and message, the tag before the batch, and leave nothing
// in the upload store.
func TestChunkStoredErrors(t *testing.T) {
	unknownBatch := hex.EncodeToString(bytes.Repeat([]byte{0xcc}, 32))
	s := newTestSOC(t, "stored soc error")
	cacChunk, _ := cac.New([]byte("stored chunk error"))
	badRequest := http.StatusText(http.StatusBadRequest)

	type stampKind int
	const (
		ownBatch     stampKind = iota // Swarm-Postage-Batch-Id of the env's batch
		otherBatch                    // Swarm-Postage-Batch-Id of a batch the node doesn't have
		callerOwn                     // a caller's stamp signed by the batch owner
		callerSigner                  // a caller's stamp of the batch signed by another key
	)
	tests := []struct {
		name     string
		batch    testBatch
		stamp    stampKind
		tag      string
		chunkMsg string // bee's message on POST /chunks
		socMsg   string // and on POST /soc
		status   int
	}{
		{name: "unknown tag", batch: usableBatch(), tag: "999", status: http.StatusNotFound, chunkMsg: "tag not found", socMsg: "tag not found"},
		{name: "unknown tag and batch", batch: usableBatch(), stamp: otherBatch, tag: "999", status: http.StatusNotFound, chunkMsg: "tag not found", socMsg: "tag not found"},
		{name: "unknown batch", batch: usableBatch(), stamp: otherBatch, status: http.StatusNotFound, chunkMsg: "batch with id not found", socMsg: "batch with id not found"},
		{name: "batch too new", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, onChain: true, blockNumber: 95}, status: http.StatusUnprocessableEntity, chunkMsg: msgBatchNotUsable, socMsg: msgBatchNotUsable},
		{name: "batch lookup", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, existsErr: errors.New("boom")}, status: http.StatusBadRequest, chunkMsg: "get putter failed", socMsg: badRequest},
		{name: "caller's stamp, batch not on chain", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16}, stamp: callerOwn, status: http.StatusBadRequest, chunkMsg: "invalid batch id", socMsg: "invalid batch id"},
		{name: "caller's stamp, other signer", batch: usableBatch(), stamp: callerSigner, status: http.StatusBadRequest, chunkMsg: "stamp signature is invalid", socMsg: msgChunkWriteError},
	}
	for _, route := range []string{"chunks", "soc"} {
		for _, tc := range tests {
			t.Run(route+", "+tc.name, func(t *testing.T) {
				e := newStampingEnv(t, tc.batch)
				db := newUploadStore(t)
				env, bee := storedEnv(t, e, &fakeChunks{}, db)

				ch, path, body, want := cacChunk, "/chunks", cacChunk.Data(), tc.chunkMsg
				header := map[string]string{"Swarm-Tag": strconv.FormatUint(newTag(t, db), 10)}
				if route == "soc" {
					ch, path, body, want = s.chunk, s.path(), s.body, tc.socMsg
					header["Swarm-Deferred-Upload"] = "true"
				}
				if tc.tag != "" {
					header["Swarm-Tag"] = tc.tag
				}
				switch tc.stamp {
				case ownBatch:
					header["Swarm-Postage-Batch-Id"] = hex.EncodeToString(e.batch.id)
				case otherBatch:
					header["Swarm-Postage-Batch-Id"] = unknownBatch
				case callerOwn, callerSigner:
					signer := e
					if tc.stamp == callerSigner {
						signer = newStampingEnv(t, tc.batch)
					} else {
						// The batch is not on chain, so stamp with a usable
						// twin of it that has the same key.
						twin := newStampingEnv(t, usableBatch())
						signer = &stampingEnv{stamping: twin.stamping, batch: e.batch}
						signer.stamping.Owner = e.stamping.Owner
						signer.stamping.NewStamper = newStamper(twin.stamps, e.signer)
					}
					header["Swarm-Postage-Stamp"] = callerStamp(t, signer, ch)
				}

				got := postStored(t, env, path, body, header)
				if got.status != tc.status || got.message != want {
					t.Fatalf("got %d %s, want %d %q", got.status, got.body, tc.status, want)
				}
				if bee.method != "" {
					t.Fatalf("bee got %s %s, want the upload served in-process", bee.method, bee.path)
				}
				if has, _ := db.ChunkStore().Has(t.Context(), ch.Address()); has {
					t.Fatalf("chunk %s of the failed upload left in the store", ch.Address())
				}
			})
		}
	}
}

// TestChunkStoredBatchFull checks that a stored chunk that overfills its
// bucket fails as bee's does (402 on POST /chunks, 400 on POST /soc) and is
// not left in the upload store.
func TestChunkStoredBatchFull(t *testing.T) {
	b := usableBatch()
	// Two buckets of two slots each: five chunks overfill one of them.
	b.depth, b.bucketDepth, b.immutable = 2, 1, true
	e := newStampingEnv(t, b)
	db := newUploadStore(t)
	env, _ := storedEnv(t, e, &fakeChunks{}, db)
	tag := strconv.FormatUint(newTag(t, db), 10)
	batch := hex.EncodeToString(b.id)

	full := false
	for i := range 5 {
		ch, _ := cac.New([]byte{byte(i)})
		got := postStored(t, env, "/chunks", ch.Data(), map[string]string{"Swarm-Tag": tag, "Swarm-Postage-Batch-Id": batch})
		if got.status == http.StatusCreated {
			continue
		}
		if got.status != http.StatusPaymentRequired || got.message != "batch is overissued" {
			t.Fatalf("got %d %s, want 402 \"batch is overissued\"", got.status, got.body)
		}
		if has, _ := db.ChunkStore().Has(t.Context(), ch.Address()); has {
			t.Fatalf("refused chunk %s left in the store", ch.Address())
		}
		full = true
	}
	if !full {
		t.Fatal("no upload was refused; want a full bucket")
	}

	// The SOC's bucket may still have room: fill until it doesn't.
	for i := range 5 {
		s := newTestSOC(t, "full soc "+strconv.Itoa(i))
		got := postStored(t, env, s.path(), s.body, map[string]string{"Swarm-Tag": tag, "Swarm-Postage-Batch-Id": batch})
		if got.status == http.StatusCreated {
			continue
		}
		if got.status != http.StatusBadRequest || got.message != msgChunkWriteError {
			t.Fatalf("soc: got %d %s, want 400 %q", got.status, got.body, msgChunkWriteError)
		}
		return
	}
	t.Fatal("no soc upload was refused; want a full bucket")
}

// TestChunkStoredRouting checks which tagged chunk and stored SOC uploads
// the envelope serves itself and which go to bee: headers bee would refuse,
// stored uploads when the node has no upload store, and a caller's stamp on a
// stored upload when the envelope has no stamping state to look the batch up
// in. Direct uploads still need only the node service.
func TestChunkStoredRouting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	s := newTestSOC(t, "routing soc")
	ch, _ := cac.New([]byte("routing chunk"))
	batch := hex.EncodeToString(e.batch.id)
	stamp := callerStamp(t, e, ch)

	for _, tc := range []struct {
		name       string
		route      string // "chunks" or "soc"
		header     []string
		noUploads  bool
		noStamping bool
		toBee      bool
	}{
		{name: "tag", route: "chunks", header: []string{"Swarm-Tag", "1"}},
		{name: "tag not a number", route: "chunks", header: []string{"Swarm-Tag", "x"}, toBee: true},
		{name: "tag negative", route: "chunks", header: []string{"Swarm-Tag", "-1"}, toBee: true},
		{name: "tag empty", route: "chunks", header: []string{"Swarm-Tag", ""}, toBee: true},
		{name: "tag too large", route: "chunks", header: []string{"Swarm-Tag", "18446744073709551616"}, toBee: true},
		{name: "tag, no upload store", route: "chunks", header: []string{"Swarm-Tag", "1"}, noUploads: true, toBee: true},
		{name: "no tag, no upload store", route: "chunks", noUploads: true},
		{name: "tag 0, no upload store", route: "chunks", header: []string{"Swarm-Tag", "0"}, noUploads: true},
		{name: "tag, caller's stamp, no stamping state", route: "chunks", header: []string{"Swarm-Tag", "1", "Swarm-Postage-Stamp", stamp}, noStamping: true, toBee: true},
		{name: "no tag, caller's stamp, no stamping state", route: "chunks", header: []string{"Swarm-Postage-Stamp", stamp}, noStamping: true},
		{name: "deferred", route: "soc", header: []string{"Swarm-Deferred-Upload", "true"}},
		{name: "pin", route: "soc", header: []string{"Swarm-Pin", "true"}},
		{name: "tag", route: "soc", header: []string{"Swarm-Tag", "1"}},
		{name: "pin not a bool", route: "soc", header: []string{"Swarm-Pin", "maybe"}, toBee: true},
		{name: "deferred not a bool", route: "soc", header: []string{"Swarm-Deferred-Upload", "maybe"}, toBee: true},
		{name: "tag not a number", route: "soc", header: []string{"Swarm-Tag", "x"}, toBee: true},
		{name: "tag not a number, direct", route: "soc", header: []string{"Swarm-Tag", "x", "Swarm-Deferred-Upload", "false"}, toBee: true},
		{name: "deferred, no upload store", route: "soc", header: []string{"Swarm-Deferred-Upload", "true"}, noUploads: true, toBee: true},
		{name: "pin, no upload store", route: "soc", header: []string{"Swarm-Pin", "true"}, noUploads: true, toBee: true},
		{name: "direct, no upload store", route: "soc", noUploads: true},
		{name: "deferred, caller's stamp, no stamping state", route: "soc", header: []string{"Swarm-Deferred-Upload", "true", "Swarm-Postage-Stamp", stamp}, noStamping: true, toBee: true},
	} {
		t.Run(tc.route+", "+tc.name, func(t *testing.T) {
			var db *storer.DB
			if !tc.noUploads {
				db = newUploadStore(t)
				// Tag 1 exists, so a stored upload naming it is served.
				if tag := newTag(t, db); tag != 1 {
					t.Fatalf("first tag is %d, want 1", tag)
				}
			}
			st := &stampingEnv{stamping: e.stamping, batch: e.batch}
			if tc.noStamping {
				st.stamping = nil
			}
			env, bee := storedEnv(t, st, &fakeChunks{}, db)

			header := map[string]string{}
			hasStamp := false
			for i := 0; i+1 < len(tc.header); i += 2 {
				header[tc.header[i]] = tc.header[i+1]
				hasStamp = hasStamp || tc.header[i] == "Swarm-Postage-Stamp"
			}
			if !hasStamp {
				header["Swarm-Postage-Batch-Id"] = batch
			}
			path, body := "/chunks", ch.Data()
			if tc.route == "soc" {
				path, body = s.path(), s.body
				if hasStamp {
					header["Swarm-Postage-Stamp"] = callerStamp(t, e, s.chunk)
				}
			}
			got := postStored(t, env, path, body, header)
			if toBee := bee.method != ""; toBee != tc.toBee {
				t.Fatalf("went to bee: %t, want %t (got %d %s)", toBee, tc.toBee, got.status, got.body)
			}
			if !tc.toBee && got.status != http.StatusCreated {
				t.Fatalf("got %d %s, want 201", got.status, got.body)
			}
			if tc.toBee && bee.body != string(body) {
				t.Fatal("bee did not get the body as sent")
			}
		})
	}
}
