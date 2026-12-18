// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/accesscontrol"
	"github.com/ethersphere/bee/v2/pkg/file/joiner"
	"github.com/ethersphere/bee/v2/pkg/file/loadsave"
	"github.com/ethersphere/bee/v2/pkg/file/pipeline"
	"github.com/ethersphere/bee/v2/pkg/file/pipeline/builder"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/manifest"
	"github.com/ethersphere/bee/v2/pkg/manifest/mantaray"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// postBzz posts body to POST /bzz (or another path) with the headers. A
// header set to "" is sent empty; Content-Type is sent only when given.
func postBzz(t *testing.T, url string, body []byte, header map[string]string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, b
}

// bzzFileOffline uploads data as bee's POST /bzz does for a single file,
// with bee's pipeline and manifest packages and without the envelope, and
// returns the reference and every chunk: the file's and the manifest's.
func bzzFileOffline(t *testing.T, data []byte, name, contentType string, encrypt bool, rLevel redundancy.Level) (swarm.Address, map[string][]byte) {
	t.Helper()
	ctx := t.Context()
	c := &chunkCollector{}
	file, err := builder.FeedPipeline(ctx, builder.NewPipelineBuilder(ctx, c, encrypt, rLevel), bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if name == "" {
		name = file.String()
	}
	ls := loadsave.New(nil, nil, func() pipeline.Interface { return builder.NewPipelineBuilder(ctx, c, encrypt, rLevel) }, rLevel)
	m, err := manifest.NewDefaultManifest(ls, encrypt)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Add(ctx, manifest.RootPath, manifest.NewEntry(swarm.ZeroAddress, map[string]string{manifest.WebsiteIndexDocumentSuffixKey: name})); err != nil {
		t.Fatal(err)
	}
	if err := m.Add(ctx, name, manifest.NewEntry(file, map[string]string{manifest.EntryMetadataContentTypeKey: contentType, manifest.EntryMetadataFilenameKey: name})); err != nil {
		t.Fatal(err)
	}
	ref, err := m.Store(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return ref, c.chunks
}

// readBzzFile reads a single-file upload back from getter as bee's GET /bzz
// would find it: the root entry's index document names the file, whose
// entry has its metadata and the reference of its data.
func readBzzFile(t *testing.T, getter storage.Getter, ref swarm.Address, rLevel redundancy.Level) (name string, metadata map[string]string, data []byte) {
	t.Helper()
	ctx := t.Context()
	m, err := manifest.NewDefaultManifestReference(ref, loadsave.NewReadonly(getter, discardPutter{}, rLevel))
	if err != nil {
		t.Fatal(err)
	}
	root, err := m.Lookup(ctx, manifest.RootPath)
	if err != nil {
		t.Fatalf("lookup root: %v", err)
	}
	name = root.Metadata()[manifest.WebsiteIndexDocumentSuffixKey]
	entry, err := m.Lookup(ctx, name)
	if err != nil {
		t.Fatalf("lookup %q: %v", name, err)
	}
	reader, _, err := joiner.New(ctx, getter, discardPutter{}, entry.Reference(), rLevel)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	data, err = io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return name, entry.Metadata(), data
}

// bzzReference decodes the reference of a 201 answer.
func bzzReference(t *testing.T, status int, body []byte) swarm.Address {
	t.Helper()
	var got struct {
		Reference swarm.Address `json:"reference"`
	}
	if status != http.StatusCreated || json.Unmarshal(body, &got) != nil {
		t.Fatalf("got %d %s, want 201 with a reference", status, body)
	}
	return got.Reference
}

// TestBzzPostFileMatchesBee checks that the envelope gives the references
// bee's own tests expect from its POST /bzz for a single file (bee's
// pkg/api/bzz_test.go, TestBzzFiles: deferred uploads at the default
// redundancy level), with bee's headers, and that the upload reads back.
func TestBzzPostFileMatchesBee(t *testing.T) {
	simpleData := []byte("this is a simple text")
	sampleHTML := "<!DOCTYPE html>\n\t\t<html>\n\t\t<body>\n\n\t\t<h1>My First Heading</h1>\n\n\t\t<p>My first paragraph.</p>\n\n\t\t</body>\n\t\t</html>"
	tests := []struct {
		name, fileName, contentType, want string
		data                              []byte
	}{
		{"check-content-type-detection", "my-pictures.jpeg", "image/jpeg; charset=utf-8", "4f9146b3813ccbd7ce45a18be23763d7e436ab7a3982ef39961c6f3cd4da1dcf", simpleData},
		{"upload-then-download-and-check-data", "sample.html", "text/html; charset=utf-8", "36e6c1bbdfee6ac21485d5f970479fd1df458d36df9ef4e8179708ed46da557f", []byte(sampleHTML)},
		{"upload-then-download-with-targets", "simple_file.txt", "text/html; charset=utf-8", "65148cd89b58e91616773f5acea433f7b5a6274f2259e25f4893a332b74a7e28", simpleData},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{}
			db := newUploadStore(t)
			env, bee := storedEnv(t, e, chunks, db)
			status, header, body := postBzz(t, env+"/bzz?name="+tc.fileName, tc.data, map[string]string{
				"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id),
				"Swarm-Deferred-Upload":  "true",
				"Content-Type":           tc.contentType,
			})
			ref := bzzReference(t, status, body)
			if bee.method != "" || len(chunks.uploads) != 0 {
				t.Fatalf("bee got %q, node pushed %d chunks; want the upload stored in-process", bee.method, len(chunks.uploads))
			}
			if ref.String() != tc.want {
				t.Fatalf("reference %s, want bee's %s", ref, tc.want)
			}
			if v := header.Get("ETag"); v != strconv.Quote(tc.want) {
				t.Fatalf("ETag = %s, want %q", v, tc.want)
			}
			if v := header.Get("Access-Control-Expose-Headers"); v != "Swarm-Tag" {
				t.Fatalf("Access-Control-Expose-Headers = %q, want Swarm-Tag", v)
			}
			tag, err := strconv.ParseUint(header.Get("Swarm-Tag"), 10, 64)
			if err != nil || tag == 0 {
				t.Fatalf("Swarm-Tag = %q, want a tag", header.Get("Swarm-Tag"))
			}
			if s, err := db.Session(tag); err != nil || !s.Address.Equal(ref) {
				t.Fatalf("tag %d names %s (%v), want %s", tag, s.Address, err, ref)
			}

			name, md, data := readBzzFile(t, db.ChunkStore(), ref, redundancy.DefaultUploadLevel)
			if name != tc.fileName || md["Filename"] != tc.fileName || md["Content-Type"] != tc.contentType || !bytes.Equal(data, tc.data) {
				t.Fatalf("read back %q %v %q, want %q, %q, the data", name, md, data, tc.fileName, tc.contentType)
			}
		})
	}
}

// TestBzzPostFileDirect checks that a direct single-file POST /bzz pushes
// exactly the chunks bee's POST /bzz makes, the file's and the manifest's,
// each with a valid stamp of the node's batch in its own slot, and answers
// with bee's reference; and that the file reads back from the pushed
// chunks under its name.
func TestBzzPostFileDirect(t *testing.T) {
	type tc struct {
		size    int
		name    string // "" names the file by its reference
		encrypt bool
		level   string // "" sends none: bee's default
	}
	tests := make([]tc, 0, 9)
	for _, size := range []int{0, 1, swarm.ChunkSize + 1, swarm.ChunkSize*swarm.Branches + 1} {
		tests = append(tests, tc{size: size, name: "file.bin"})
	}
	tests = append(tests,
		tc{size: 5000, name: ""},
		tc{size: 5000, name: "dir/file.bin"},
		tc{size: 5000, name: "file.bin", encrypt: true},
		tc{size: 5000, name: "file.bin", level: "0"},
		tc{size: 5000, name: "file.bin", level: "4"},
	)
	for _, tc := range tests {
		t.Run(fmt.Sprintf("size=%d/name=%q/encrypt=%t/level=%q", tc.size, tc.name, tc.encrypt, tc.level), func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{}
			env, bee := stampEnv(t, chunks, e.stamping)

			data := make([]byte, tc.size)
			_, _ = rand.Read(data)
			header := directUpload(e.batch.id, "Content-Type", "application/x-test", "Swarm-Encrypt", strconv.FormatBool(tc.encrypt))
			level := redundancy.DefaultUploadLevel
			if tc.level != "" {
				header["Swarm-Redundancy-Level"] = tc.level
				n, _ := strconv.Atoi(tc.level)
				level = redundancy.Level(n)
			}
			url := env + "/bzz"
			if tc.name != "" {
				url += "?name=" + tc.name
			}
			status, respHeader, body := postBzz(t, url, data, header)
			ref := bzzReference(t, status, body)
			if bee.method != "" {
				t.Fatalf("bee got %s %s, want the upload served in-process", bee.method, bee.path)
			}
			if respHeader.Get("Swarm-Tag") != "" {
				t.Fatalf("Swarm-Tag = %q on a direct upload, want none", respHeader.Get("Swarm-Tag"))
			}
			if v := respHeader.Get("ETag"); v != strconv.Quote(ref.String()) {
				t.Fatalf("ETag = %s, want the quoted reference", v)
			}

			wantRef, wantChunks := bzzFileOffline(t, data, tc.name, "application/x-test", tc.encrypt, level)
			if len(chunks.uploads) != len(wantChunks) {
				t.Fatalf("node got %d chunks, want bee's %d", len(chunks.uploads), len(wantChunks))
			}
			if tc.encrypt {
				// Encryption keys are random: the size, then the read back below.
				if len(ref.Bytes()) != 2*swarm.HashSize {
					t.Fatalf("reference %s, want an encrypted one", ref)
				}
			} else {
				if !ref.Equal(wantRef) {
					t.Fatalf("reference %s, want bee's %s", ref, wantRef)
				}
				for _, up := range chunks.uploads {
					if want, ok := wantChunks[up.addr.String()]; !ok || !bytes.Equal(up.data, want) {
						t.Fatalf("node got chunk %s that bee's POST /bzz doesn't make", up.addr)
					}
				}
			}

			chunks.chunks = map[string][]byte{}
			slots := map[string]bool{}
			for _, up := range chunks.uploads {
				stamp := e.checkStamp(t, up, up.addr)
				if slots[string(stamp.Index())] {
					t.Fatalf("stamp index %x used twice", stamp.Index())
				}
				slots[string(stamp.Index())] = true
				chunks.chunks[up.addr.String()] = up.data
			}
			wantName := tc.name
			if wantName == "" {
				// Named by the file's reference.
				fileRef, _ := splitOffline(t, data, tc.encrypt, level)
				wantName = fileRef.String()
				if tc.encrypt {
					wantName = "" // random: any name the manifest has
				}
			}
			name, md, got := readBzzFile(t, rpcChunkGetter{rpc: chunks}, ref, level)
			if wantName != "" && name != wantName || md["Filename"] != name || md["Content-Type"] != "application/x-test" || !bytes.Equal(got, data) {
				t.Fatalf("read back %q %v and %d bytes, want %q, the content type and the %d bytes", name, md, len(got), wantName, len(data))
			}
		})
	}
}

// TestBzzPostFileSniffsContentType checks that a file sent without a
// Content-Type, or with an empty or blank one, gets the content type bee
// detects from its start, as bee's POST /bzz does.
func TestBzzPostFileSniffsContentType(t *testing.T) {
	html := []byte("<!DOCTYPE html><html><body>hi</body></html>")
	long := append([]byte("%PDF-"), bytes.Repeat([]byte{'x'}, 3*contentTypeSniffLen)...)
	tests := []struct {
		name        string
		contentType *string // nil sends none
		data        []byte
		want        string
	}{
		{"none, html", nil, html, "text/html; charset=utf-8"},
		{"empty, html", new(""), html, "text/html; charset=utf-8"},
		{"blank, html", new("  "), html, "text/html; charset=utf-8"},
		{"none, longer than the sniff", nil, long, "application/pdf"},
		{"none, empty file", nil, nil, "text/plain; charset=utf-8"},
		{"given, trimmed", new("  text/x-mine  "), html, "text/x-mine"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{}
			env, _ := stampEnv(t, chunks, e.stamping)
			header := directUpload(e.batch.id)
			if tc.contentType != nil {
				header["Content-Type"] = *tc.contentType
			}
			status, _, body := postBzz(t, env+"/bzz?name=f", tc.data, header)
			ref := bzzReference(t, status, body)
			wantRef, _ := bzzFileOffline(t, tc.data, "f", tc.want, false, redundancy.DefaultUploadLevel)
			if !ref.Equal(wantRef) {
				t.Fatalf("reference %s, want bee's %s for content type %q", ref, wantRef, tc.want)
			}
			chunks.chunks = map[string][]byte{}
			for _, up := range chunks.uploads {
				chunks.chunks[up.addr.String()] = up.data
			}
			_, md, got := readBzzFile(t, rpcChunkGetter{rpc: chunks}, ref, redundancy.DefaultUploadLevel)
			if md["Content-Type"] != tc.want || !bytes.Equal(got, tc.data) {
				t.Fatalf("content type %q and %d bytes, want %q and the %d sent", md["Content-Type"], len(got), tc.want, len(tc.data))
			}
		})
	}
}

// TestBzzPostV1 checks that POST /v1/bzz is served in-process too.
func TestBzzPostV1(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := &fakeChunks{}
	env, bee := stampEnv(t, chunks, e.stamping)
	status, _, body := postBzz(t, env+"/v1/bzz?name=v1", []byte("v1"), directUpload(e.batch.id))
	if status != http.StatusCreated || bee.method != "" || len(chunks.uploads) == 0 {
		t.Fatalf("got %d %s, bee %q, %d pushes; want 201 served in-process", status, body, bee.method, len(chunks.uploads))
	}
}

// TestBzzPostRouting checks which POST /bzz requests the envelope serves
// itself and which go to bee: the single files whose upload headers POST
// /bytes would serve, whose Swarm-Collection parses and whose name bee
// accepts. Directories, ACT without the node's access control and requests
// bee refuses (a name longer than a manifest path too) go to bee.
func TestBzzPostRouting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	tests := []struct {
		name      string
		query     string
		header    map[string]string
		inProcess bool
	}{
		{name: "file", header: directUpload(e.batch.id), inProcess: true},
		{name: "named", query: "?name=a.txt", header: directUpload(e.batch.id), inProcess: true},
		{name: "named with a path", query: "?name=a/b.txt", header: directUpload(e.batch.id), inProcess: true},
		{name: "empty name", query: "?name=", header: directUpload(e.batch.id), inProcess: true},
		{name: "collection false", header: directUpload(e.batch.id, "Swarm-Collection", "false"), inProcess: true},
		{name: "tar without collection", header: directUpload(e.batch.id, "Content-Type", "application/x-tar"), inProcess: true},
		{name: "unparsable content type", header: directUpload(e.batch.id, "Content-Type", "multipart/form-data; boundary"), inProcess: true},
		{name: "index document ignored", header: directUpload(e.batch.id, "Swarm-Index-Document", "a/b"), inProcess: true},
		{name: "collection", header: directUpload(e.batch.id, "Swarm-Collection", "true", "Content-Type", "application/x-tar")},
		{name: "collection malformed", header: directUpload(e.batch.id, "Swarm-Collection", "x")},
		{name: "multipart", header: directUpload(e.batch.id, "Content-Type", "multipart/form-data; boundary=x")},
		{name: "multipart, blank around", header: directUpload(e.batch.id, "Content-Type", "  Multipart/Form-Data; boundary=x ")},
		{name: "name with a leading slash", query: "?name=/a.txt", header: directUpload(e.batch.id)},
		{name: "longest name", query: "?name=" + strings.Repeat("a", mantaray.MaxPathLength), header: directUpload(e.batch.id), inProcess: true},
		{name: "name too long", query: "?name=" + strings.Repeat("a", mantaray.MaxPathLength+1), header: directUpload(e.batch.id)},
		{name: "act without access control", header: directUpload(e.batch.id, "Swarm-Act", "true")},
		{name: "pin malformed", header: directUpload(e.batch.id, "Swarm-Pin", "x")},
		{name: "level too high", header: directUpload(e.batch.id, "Swarm-Redundancy-Level", "5")},
		{name: "no batch", header: map[string]string{"Swarm-Deferred-Upload": "false"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks := &fakeChunks{}
			env, bee := stampEnv(t, chunks, e.stamping)
			status, _, body := postBzz(t, env+"/bzz"+tc.query, []byte("routing"), tc.header)
			if tc.inProcess {
				if status != http.StatusCreated || bee.method != "" {
					t.Fatalf("got %d %s, bee %q; want 201 served in-process", status, body, bee.method)
				}
				return
			}
			if bee.method != http.MethodPost || bee.path != "/bzz" || "?"+bee.query != tc.query && tc.query != "" || bee.body != "routing" {
				t.Fatalf("bee got %q %q %q %q, want the request as it came", bee.method, bee.path, bee.query, bee.body)
			}
			if len(chunks.uploads) != 0 {
				t.Fatalf("node got %d pushes for a request bee serves", len(chunks.uploads))
			}
		})
	}
}

// TestBzzPostFileErrors checks that a single-file POST /bzz the envelope
// serves fails with the status and message bee gives for the same failure,
// direct or stored, and that a failed stored upload leaves no chunk for the
// pusher.
func TestBzzPostFileErrors(t *testing.T) {
	unknown := bytes.Repeat([]byte{0xcc}, 32)
	data := make([]byte, 5*swarm.ChunkSize)
	_, _ = rand.Read(data)
	pushErr := func(code node.ChunkErrorCode, err error) error {
		return &node.ChunkError{Code: code, Err: err}
	}
	tests := []struct {
		name       string
		batch      testBatch
		batchID    []byte
		stored     bool
		tag        string
		uploadErr  error
		wantStatus int
		wantMsg    string
	}{
		{name: "unknown tag", batch: usableBatch(), stored: true, tag: "999", wantStatus: http.StatusNotFound, wantMsg: "tag not found"},
		{name: "unknown batch", batch: usableBatch(), batchID: unknown, wantStatus: http.StatusNotFound, wantMsg: "batch with id not found"},
		{name: "unknown batch, stored", batch: usableBatch(), batchID: unknown, stored: true, wantStatus: http.StatusNotFound, wantMsg: "batch with id not found"},
		{name: "batch too new", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, onChain: true, blockNumber: 95}, wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable},
		{name: "batch lookup", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, existsErr: errors.New("store down")}, wantStatus: http.StatusBadRequest, wantMsg: http.StatusText(http.StatusBadRequest)},
		{name: "batch overissued", batch: testBatch{id: usableBatch().id, depth: 2, bucketDepth: 1, immutable: true, onChain: true}, wantStatus: http.StatusPaymentRequired, wantMsg: "batch is overissued"},
		{name: "batch overissued, stored", batch: testBatch{id: usableBatch().id, depth: 2, bucketDepth: 1, immutable: true, onChain: true}, stored: true, wantStatus: http.StatusPaymentRequired, wantMsg: "batch is overissued"},
		{name: "could not sync", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorUnavailable, pusher.ErrCouldNotSync), wantStatus: http.StatusInternalServerError, wantMsg: "could not sync chunk"},
		{name: "push failed", batch: usableBatch(), uploadErr: pushErr(node.ChunkErrorInternal, errors.New("boom")), wantStatus: http.StatusInternalServerError, wantMsg: "done split failed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			chunks := &fakeChunks{uploadErr: tc.uploadErr}
			db := newUploadStore(t)
			env, bee := storedEnv(t, e, chunks, db)
			id := tc.batchID
			if id == nil {
				id = e.batch.id
			}
			header := directUpload(id, "Content-Type", "application/octet-stream")
			if tc.stored {
				delete(header, "Swarm-Deferred-Upload")
			}
			if tc.tag != "" {
				header["Swarm-Tag"] = tc.tag
			}
			status, _, body := postBzz(t, env+"/bzz?name=f", data, header)
			var got struct {
				Message string `json:"message"`
				Code    int    `json:"code"`
			}
			if err := json.Unmarshal(body, &got); err != nil || status != tc.wantStatus || got.Code != tc.wantStatus || got.Message != tc.wantMsg {
				t.Fatalf("got %d %s, want %d %q", status, body, tc.wantStatus, tc.wantMsg)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s, want the upload served in-process", bee.method, bee.path)
			}
			_, wantChunks := splitOffline(t, data, false, redundancy.DefaultUploadLevel)
			for a := range wantChunks {
				addr, _ := swarm.ParseHexAddress(a)
				if has, _ := db.ChunkStore().Has(t.Context(), addr); has {
					t.Fatalf("chunk %s of the failed upload left in the store", a)
				}
			}
		})
	}
}

// TestBzzPostSavesIssuer checks that the batch's counters are saved when a
// POST /bzz ends, whether its pushes went through or not, counting the
// manifest's chunks as well as the file's.
func TestBzzPostSavesIssuer(t *testing.T) {
	for _, uploadErr := range []error{nil, &node.ChunkError{Code: node.ChunkErrorInternal, Err: errors.New("boom")}} {
		t.Run(fmt.Sprint(uploadErr), func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{uploadErr: uploadErr}
			env, _ := stampEnv(t, chunks, e.stamping)
			data := make([]byte, 3*swarm.ChunkSize)
			_, _ = rand.Read(data)
			if status, _, body := postBzz(t, env+"/bzz?name=f", data, directUpload(e.batch.id)); (status == http.StatusCreated) != (uploadErr == nil) {
				t.Fatalf("got %d %s", status, body)
			}
			_, fileChunks := splitOffline(t, data, false, redundancy.DefaultUploadLevel)
			if n := savedStamps(t, e); int(n) != len(chunks.uploads) || int(n) <= len(fileChunks) {
				t.Fatalf("saved issuer has %d stamps, want the %d pushed, more than the file's %d", n, len(chunks.uploads), len(fileChunks))
			}
		})
	}
}

// TestNewUploadManifestLoadsNothing checks that a manifest an upload builds
// never reads a stored node: adding many paths and storing succeed with a
// loadsave whose getter always fails.
func TestNewUploadManifestLoadsNothing(t *testing.T) {
	c := &chunkCollector{}
	m, err := newUploadManifest(t.Context(), c, false, redundancy.NONE)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 300 {
		ref := swarm.RandAddress(t)
		if err := m.Add(t.Context(), fmt.Sprintf("dir%d/sub/file%d.txt", i%7, i), ref, map[string]string{"k": "v"}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}
	if _, err := m.Store(t.Context()); err != nil {
		t.Fatalf("store: %v", err)
	}
	if _, err := (noManifestLoad{}).Get(context.Background(), swarm.ZeroAddress); !errors.Is(err, errManifestLoad) {
		t.Fatalf("get = %v, want errManifestLoad", err)
	}
}

// TestBzzPostFileACT checks that an ACT POST /bzz of a single file is
// served in-process as bee serves it: the file and manifest are encrypted
// even when not asked for (Swarm-Encryption-Forced says so), the manifest's
// reference is encrypted for the node's key under a new history, which the
// response names, the ETag is the encrypted reference, and a later upload
// under that history keeps it. Both read back through an ACT GET /bzz with
// the node's key.
func TestBzzPostFileACT(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	access, key := newAccess(t)
	env, bee := actEnv(t, e, chunks, access)

	data := []byte("act file upload")
	status, header, body := postBzz(t, env+"/bzz?name=a.txt", data, directUpload(e.batch.id, "Swarm-Act", "true", "Content-Type", "text/plain"))
	ref := bzzReference(t, status, body)
	if n := len(ref.Bytes()); n != 2*swarm.HashSize+16+1 {
		t.Fatalf("reference of %d bytes, want an ACT reference of 81", n)
	}
	if header.Get("Swarm-Encryption-Forced") != "true" {
		t.Errorf("Swarm-Encryption-Forced %q, want true", header.Get("Swarm-Encryption-Forced"))
	}
	if got, want := strings.Join(header.Values("Access-Control-Expose-Headers"), ", "), "Swarm-Tag, Swarm-Act-History-Address, Swarm-Encryption-Forced"; got != want {
		t.Errorf("Access-Control-Expose-Headers %q, want %q", got, want)
	}
	if got, want := header.Get("ETag"), fmt.Sprintf("%q", ref); got != want {
		t.Errorf("ETag %s, want the encrypted reference %s", got, want)
	}
	history, err := swarm.ParseHexAddress(header.Get("Swarm-Act-History-Address"))
	if err != nil || len(history.Bytes()) != swarm.HashSize {
		t.Fatalf("history address %q, want a 32-byte reference", header.Get("Swarm-Act-History-Address"))
	}

	data2 := []byte("second version")
	status, header2, body := postBzz(t, env+"/bzz?name=b.txt", data2, directUpload(e.batch.id,
		"Swarm-Act", "true", "Swarm-Encrypt", "true", "Swarm-Act-History-Address", history.String(), "Content-Type", "text/plain"))
	ref2 := bzzReference(t, status, body)
	if header2.Get("Swarm-Encryption-Forced") != "" {
		t.Errorf("Swarm-Encryption-Forced %q on an encrypted upload, want none", header2.Get("Swarm-Encryption-Forced"))
	}
	if header2.Get("Swarm-Act-History-Address") != history.String() {
		t.Errorf("history %s after an upload under %s, want it kept", header2.Get("Swarm-Act-History-Address"), history)
	}

	act := map[string]string{"Swarm-Act-Publisher": publisherHex(&key.PublicKey), "Swarm-Act-History-Address": history.String()}
	for _, tc := range []struct {
		ref        swarm.Address
		name, data string
	}{{ref, "a.txt", string(data)}, {ref2, "b.txt", string(data2)}} {
		resp, got := bytesRequest(t, http.MethodGet, env+"/bzz/"+tc.ref.String()+"/", act)
		if resp.StatusCode != http.StatusOK || string(got) != tc.data {
			t.Fatalf("GET /bzz: status %d, %q, want 200 and %q", resp.StatusCode, got, tc.data)
		}
		if want := `inline; filename="` + tc.name + `"`; resp.Header.Get("Content-Disposition") != want {
			t.Errorf("Content-Disposition %q, want %q", resp.Header.Get("Content-Disposition"), want)
		}
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// TestBzzPostFileACTStored checks a deferred ACT POST /bzz of a single
// file: the manifest, history and trie go into the node's upload store
// under the upload's tag, and an upload under an unknown history fails with
// bee's 500 and leaves nothing for the pusher.
func TestBzzPostFileACTStored(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	db := &countingCleanups{DB: newUploadStore(t)}
	access, key := newAccess(t)
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, stamping: e.stamping, chunks: newMemChunks(), uploads: db, access: access}
	srv := httptest.NewServer(api.newRouter())
	t.Cleanup(srv.Close)
	deferred := func(extra ...string) map[string]string {
		h := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id), "Swarm-Act": "true", "Swarm-Redundancy-Level": "0"}
		for i := 0; i+1 < len(extra); i += 2 {
			h[extra[i]] = extra[i+1]
		}
		return h
	}

	data := []byte("deferred act file")
	status, header, body := postBzz(t, srv.URL+"/bzz?name=a.txt", data, deferred())
	ref := bzzReference(t, status, body)
	tag, err := strconv.ParseUint(header.Get("Swarm-Tag"), 10, 64)
	if err != nil {
		t.Fatalf("Swarm-Tag %q: %v", header.Get("Swarm-Tag"), err)
	}
	history, err := swarm.ParseHexAddress(header.Get("Swarm-Act-History-Address"))
	if err != nil {
		t.Fatal(err)
	}
	ls := loadsave.NewReadonly(db.ChunkStore(), discardPutter{}, redundancy.NONE)
	plain, err := access.DownloadHandler(t.Context(), ls, ref, &key.PublicKey, history, accesscontrol.LatestTimestamp)
	if err != nil {
		t.Fatalf("decrypt from the upload store: %v", err)
	}
	name, _, got := readBzzFile(t, db.ChunkStore(), plain, redundancy.NONE)
	if name != "a.txt" || string(got) != string(data) {
		t.Errorf("read back %q %q, want a.txt %q", name, got, data)
	}
	if s, err := db.Session(tag); err != nil || s.Split <= 1 {
		t.Errorf("tag %d: split %d (err %v), want the file, manifest and ACT chunks", tag, s.Split, err)
	}

	if n := db.cleanups.Load(); n != 0 {
		t.Fatalf("%d sessions cleaned up after an upload that went through, want none", n)
	}
	status, _, body = postBzz(t, srv.URL+"/bzz?name=b.txt", []byte("unknown history"), deferred("Swarm-Act-History-Address", swarm.RandAddress(t).String()))
	if want := fmt.Sprintf(`{"code":500,"message":%q}`, msgActUpload); status != http.StatusInternalServerError || strings.TrimSpace(string(body)) != want {
		t.Errorf("unknown history: got %d %s, want %s", status, body, want)
	}
	if n := db.cleanups.Load(); n != 1 {
		t.Errorf("%d sessions cleaned up after a failed ACT upload, want its own", n)
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// countingCleanups is the node's upload store, counting the cleanups of its
// sessions: a cleaned-up session leaves nothing for the pusher.
type countingCleanups struct {
	*storer.DB
	cleanups atomic.Int32
}

func (u *countingCleanups) Upload(ctx context.Context, pin bool, id uint64) (storer.PutterSession, error) {
	s, err := u.DB.Upload(ctx, pin, id)
	if err != nil {
		return nil, err
	}
	return countingSession{PutterSession: s, cleanups: &u.cleanups}, nil
}

type countingSession struct {
	storer.PutterSession
	cleanups *atomic.Int32
}

func (s countingSession) Cleanup() error {
	s.cleanups.Add(1)
	return s.PutterSession.Cleanup()
}
