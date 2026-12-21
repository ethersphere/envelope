// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"archive/tar"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"path"
	"strconv"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/accesscontrol"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/loadsave"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/manifest"
	"github.com/ethersphere/envelope/pkg/manifest/mantaray"
)

// dirFileSpec is a file of a directory upload, as bee's dirs_test.go
// describes one: its data, name and directory, or a path that replaces
// both, and its content type (for a multipart part).
type dirFileSpec struct {
	data        []byte
	name, dir   string
	filePath    string
	contentType string
}

func (f dirFileSpec) path() string {
	if f.filePath != "" {
		return f.filePath
	}
	return path.Join(f.dir, f.name)
}

// tarDir is bee's tarFiles: a tar archive of files, each with mode 0600.
func tarDir(t *testing.T, files []dirFileSpec) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, f := range files {
		if err := tw.WriteHeader(&tar.Header{Name: f.path(), Mode: 0o600, Size: int64(len(f.data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(f.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// multipartDir is bee's multipartFiles: a multipart/form-data body with a
// part per file, named by its path, and the Content-Type for the request.
func multipartDir(t *testing.T, files []dirFileSpec) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, f := range files {
		hdr := make(textproto.MIMEHeader)
		hdr.Set("Content-Disposition", fmt.Sprintf("form-data; name=%q", f.path()))
		if f.contentType != "" {
			hdr.Set("Content-Type", f.contentType)
		}
		if len(f.data) > 0 {
			hdr.Set("Content-Length", strconv.Itoa(len(f.data)))
		}
		part, err := mw.CreatePart(hdr)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := part.Write(f.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), fmt.Sprintf("multipart/form-data; boundary=%q", mw.Boundary())
}

// tarUpload is the header of a direct tar collection upload, with extra
// headers added.
func tarUpload(batchID []byte, extra ...string) map[string]string {
	return directUpload(batchID, append([]string{"Swarm-Collection", "true", "Content-Type", "application/x-tar"}, extra...)...)
}

// TestBzzPostDirMatchesBee checks that a directory POST /bzz served
// in-process gives the references bee's own tests expect (bee's
// pkg/api/dirs_test.go, TestDirs: the default redundancy level), as a tar
// and as a multipart body, and that every file reads back through GET /bzz
// with bee's content type, the index document serving a directory, and the
// error document a missing path.
func TestBzzPostDirMatchesBee(t *testing.T) {
	html := "text/html; charset=utf-8"
	tests := []struct {
		name             string
		ref              string // empty when encrypted
		encrypt          bool
		index, errorDoc  string
		multipart        bool
		files            []dirFileSpec
		wantIndexAt      string // a directory whose index document is served
		wantErrorDocBody string
	}{
		{name: "non-nested files without extension", ref: "f3312af64715d26b5e1a3dc90f012d2c9cc74a167899dab1d07cdee8c107f939", files: []dirFileSpec{
			{data: []byte("first file data"), name: "file1"},
			{data: []byte("second file data"), name: "file2"},
		}},
		{name: "nested files with extension", ref: "4c9c76d63856102e54092c38a7cd227d769752d768b7adc8c3542e3dd9fcf295", multipart: true, files: []dirFileSpec{
			{data: []byte("robots text"), name: "robots.txt", contentType: "text/plain; charset=utf-8"},
			{data: []byte("image 1"), name: "1.png", dir: "img", contentType: "image/png"},
			{data: []byte("image 2"), name: "2.png", dir: "img", contentType: "image/png"},
		}},
		{name: "no index filename", ref: "9e178dbd1ed4b748379e25144e28dfb29c07a4b5114896ef454480115a56b237", multipart: true, files: []dirFileSpec{
			{data: []byte("<h1>Swarm"), name: "index.html", contentType: html},
		}},
		{name: "explicit index filename", ref: "a58484e3d77bbdb40323ddc9020c6e96e5eb5deb52015d3e0f63cce629ac1aa6", index: "index.html", multipart: true, files: []dirFileSpec{
			{data: []byte("<h1>Swarm"), name: "index.html", contentType: html},
		}},
		{name: "nested index filename", ref: "3e2f008a578c435efa7a1fce146e21c4ae8c20b80fbb4c4e0c1c87ca08fef414", index: "index.html", wantIndexAt: "dir", files: []dirFileSpec{
			{data: []byte("<h1>Swarm"), name: "index.html", dir: "dir", contentType: html},
		}},
		{name: "explicit index and error filename", ref: "2cd9a6ac11eefbb71b372fb97c3ef64109c409955964a294fdc183c1014b3844", index: "index.html", errorDoc: "error.html", multipart: true, wantErrorDocBody: "<h2>404", files: []dirFileSpec{
			{data: []byte("<h1>Swarm"), name: "index.html", contentType: html},
			{data: []byte("<h2>404"), name: "error.html", contentType: html},
		}},
		{name: "invalid archive paths", ref: "133c92414c047708f3d6a8561571a0cc96512899ff0edbd9690c857f01ab6883", files: []dirFileSpec{
			{data: []byte("<h1>Swarm"), name: "index.html", filePath: "./index.html"},
			{data: []byte("body {}"), name: "app.css", filePath: "./app.css"},
			{data: []byte("User-agent: *\n\t\tDisallow: /"), name: "robots.txt", filePath: "./robots.txt"},
		}},
		{name: "encrypted", encrypt: true, files: []dirFileSpec{
			{data: []byte("<h1>Swarm"), name: "index.html", filePath: "./index.html"},
		}},
	}
	for _, tc := range tests {
		for _, mp := range []bool{false, true} {
			if mp && !tc.multipart {
				continue
			}
			t.Run(fmt.Sprintf("%s/multipart=%t", tc.name, mp), func(t *testing.T) {
				e := newStampingEnv(t, usableBatch())
				env, bee := actEnv(t, e, newMemChunks(), nil)
				var body []byte
				var header map[string]string
				if mp {
					var contentType string
					body, contentType = multipartDir(t, tc.files)
					header = directUpload(e.batch.id, "Swarm-Collection", "true", "Content-Type", contentType)
				} else {
					body = tarDir(t, tc.files)
					header = tarUpload(e.batch.id)
				}
				if tc.index != "" {
					header["Swarm-Index-Document"] = tc.index
				}
				if tc.errorDoc != "" {
					header["Swarm-Error-Document"] = tc.errorDoc
				}
				if tc.encrypt {
					header["Swarm-Encrypt"] = "true"
				}
				status, respHeader, respBody := postBzz(t, env+"/bzz", body, header)
				ref := bzzReference(t, status, respBody)
				if tc.encrypt && len(ref.Bytes()) != 2*swarm.HashSize || !tc.encrypt && ref.String() != tc.ref {
					t.Fatalf("reference %s, want %s (bee)", ref, tc.ref)
				}
				if respHeader.Get("ETag") != "" {
					t.Errorf("ETag %q, want none for a directory, as bee", respHeader.Get("ETag"))
				}
				if got := respHeader.Get("Access-Control-Expose-Headers"); got != "Swarm-Tag" {
					t.Errorf("Access-Control-Expose-Headers %q, want Swarm-Tag", got)
				}

				for _, f := range tc.files {
					p := path.Clean(f.path())
					resp, got := bytesRequest(t, http.MethodGet, env+"/bzz/"+ref.String()+"/"+p, nil)
					if resp.StatusCode != http.StatusOK || !bytes.Equal(got, f.data) {
						t.Fatalf("GET %s: %d %q, want 200 %q", p, resp.StatusCode, got, f.data)
					}
					want := f.contentType
					if !mp {
						want = map[string]string{".html": html, ".css": "text/css; charset=utf-8", ".txt": "text/plain; charset=utf-8", ".png": "image/png"}[path.Ext(p)]
					}
					if resp.Header.Get("Content-Type") != want && want != "" {
						t.Errorf("GET %s: Content-Type %q, want %q", p, resp.Header.Get("Content-Type"), want)
					}
				}
				if tc.wantIndexAt != "" {
					resp, got := bytesRequest(t, http.MethodGet, env+"/bzz/"+ref.String()+"/"+tc.wantIndexAt+"/", nil)
					if resp.StatusCode != http.StatusOK || string(got) != "<h1>Swarm" {
						t.Errorf("GET %s/: %d %q, want its index document", tc.wantIndexAt, resp.StatusCode, got)
					}
				}
				if tc.wantErrorDocBody != "" {
					resp, got := bytesRequest(t, http.MethodGet, env+"/bzz/"+ref.String()+"/_non_existent_file_path_", nil)
					if resp.StatusCode != http.StatusOK || string(got) != tc.wantErrorDocBody {
						t.Errorf("GET a missing path: %d %q, want the error document", resp.StatusCode, got)
					}
				}
				if bee.method != "" {
					t.Errorf("bee got %s %s, want the upload in-process", bee.method, bee.path)
				}
			})
		}
	}
}

// TestBzzPostDirSkips checks what bee's tar reader leaves out: entries that
// are not regular files (a directory, a link) and the "." entry.
func TestBzzPostDirSkips(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, h := range []*tar.Header{
		{Name: "./", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: "sub/", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "a.txt", Mode: 0o777},
	} {
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.WriteHeader(&tar.Header{Name: "sub/a.txt", Mode: 0o600, Size: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}

	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	env, _ := actEnv(t, e, chunks, nil)
	status, _, body := postBzz(t, env+"/bzz", buf.Bytes(), tarUpload(e.batch.id))
	ref := bzzReference(t, status, body)
	m, err := manifest.NewDefaultManifestReference(ref, loadsave.NewReadonly(chunks, discardPutter{}, redundancy.DefaultDownloadLevel))
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, p := range []string{"sub/a.txt", "link", "sub", "."} {
		if _, err := m.Lookup(t.Context(), p); err == nil {
			paths = append(paths, p)
		}
	}
	if len(paths) != 1 || paths[0] != "sub/a.txt" {
		t.Errorf("manifest has %v, want only sub/a.txt", paths)
	}
}

// TestBzzPostDirErrors checks that a directory POST /bzz the envelope serves
// fails with the status and message bee gives for the same failure, and
// that a failed stored upload is cleaned up.
func TestBzzPostDirErrors(t *testing.T) {
	site := tarDir(t, []dirFileSpec{{data: []byte("<h1>Swarm"), name: "index.html"}})
	var emptyDir bytes.Buffer
	tw := tar.NewWriter(&emptyDir)
	if err := tw.WriteHeader(&tar.Header{Name: "empty/", Mode: 0o600}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	longPath := tarDir(t, []dirFileSpec{{data: []byte("x"), filePath: strings.Repeat("a", mantaray.MaxPathLength+1)}})
	pushErr := func(code node.ChunkErrorCode, err error) error {
		return &node.ChunkError{Code: code, Err: err}
	}

	tests := []struct {
		name       string
		batch      testBatch
		body       []byte
		header     map[string]string // added to a direct tar upload
		stored     bool
		uploadErr  error
		wantStatus int
		wantMsg    string
	}{
		{name: "empty body", batch: usableBatch(), wantStatus: http.StatusBadRequest, wantMsg: msgInvalidRequest},
		{name: "not a tar", batch: usableBatch(), body: []byte("some data"), wantStatus: http.StatusInternalServerError, wantMsg: msgDirectoryStore},
		{name: "not a tar, stored", batch: usableBatch(), body: []byte("some data"), stored: true, wantStatus: http.StatusInternalServerError, wantMsg: msgDirectoryStore},
		{name: "bad tar header", batch: usableBatch(), body: bytes.Repeat([]byte("x"), 1024), wantStatus: http.StatusBadRequest, wantMsg: msgInvalidTarName},
		{name: "wrong content type", batch: usableBatch(), body: site, header: map[string]string{"Content-Type": "other"}, wantStatus: http.StatusBadRequest, wantMsg: msgInvalidContentType},
		{name: "no content type", batch: usableBatch(), body: site, header: map[string]string{"Content-Type": ""}, wantStatus: http.StatusBadRequest, wantMsg: msgInvalidContentType},
		{name: "empty directory", batch: usableBatch(), body: emptyDir.Bytes(), wantStatus: http.StatusBadRequest, wantMsg: errEmptyDir.Error()},
		{name: "path too long", batch: usableBatch(), body: longPath, wantStatus: http.StatusBadRequest, wantMsg: msgFilePathTooLong},
		{name: "index document with a slash", batch: usableBatch(), body: site, header: map[string]string{"Swarm-Index-Document": "a/index.html"}, wantStatus: http.StatusInternalServerError, wantMsg: msgDirectoryStore},
		{name: "unknown tag", batch: usableBatch(), body: site, stored: true, header: map[string]string{"Swarm-Tag": "999"}, wantStatus: http.StatusNotFound, wantMsg: "tag not found"},
		{name: "unknown batch", batch: usableBatch(), body: site, header: map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(bytes.Repeat([]byte{0xcc}, 32))}, wantStatus: http.StatusNotFound, wantMsg: "batch with id not found"},
		{name: "batch overissued", batch: testBatch{id: usableBatch().id, depth: 2, bucketDepth: 1, immutable: true, onChain: true}, body: tarDir(t, []dirFileSpec{{data: make([]byte, 5*swarm.ChunkSize), name: "big"}}), wantStatus: http.StatusPaymentRequired, wantMsg: "batch is overissued"},
		{name: "could not sync", batch: usableBatch(), body: site, uploadErr: pushErr(node.ChunkErrorUnavailable, pusher.ErrCouldNotSync), wantStatus: http.StatusInternalServerError, wantMsg: "could not sync chunk"},
		{name: "push failed", batch: usableBatch(), body: site, uploadErr: pushErr(node.ChunkErrorInternal, errors.New("boom")), wantStatus: http.StatusInternalServerError, wantMsg: msgDirectoryStore},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			chunks := &fakeChunks{uploadErr: tc.uploadErr}
			db := &countingCleanups{DB: newUploadStore(t)}
			env, bee := countingEnv(t, e, chunks, db)
			header := tarUpload(e.batch.id)
			if tc.stored {
				delete(header, "Swarm-Deferred-Upload")
			}
			for k, v := range tc.header {
				header[k] = v
			}
			status, _, body := postBzz(t, env+"/bzz", tc.body, header)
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
			if tc.stored && tc.wantStatus != http.StatusNotFound && db.cleanups.Load() != 1 {
				t.Errorf("%d sessions cleaned up, want the failed upload's", db.cleanups.Load())
			}
		})
	}
}

// countingEnv starts the envelope over an upload store that counts the
// cleanups of its sessions.
func countingEnv(t *testing.T, st *stampingEnv, chunks *fakeChunks, uploads *countingCleanups) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	env := httptest.NewServer((&Api{beeURL: beeURL, stamping: st.stamping, chunks: chunks, uploads: uploads}).newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

// TestBzzPostDirACT checks that an ACT directory POST /bzz is served
// in-process as bee serves it: encrypted even when not asked for, the
// manifest's reference encrypted for the node's key under a new history,
// no ETag, and the site reads back through an ACT GET /bzz.
func TestBzzPostDirACT(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	access, key := newAccess(t)
	env, bee := actEnv(t, e, chunks, access)

	body := tarDir(t, []dirFileSpec{
		{data: []byte("<h1>index"), name: "index.html"},
		{data: []byte("page"), name: "page.txt", dir: "sub"},
	})
	status, header, respBody := postBzz(t, env+"/bzz", body, tarUpload(e.batch.id, "Swarm-Act", "true", "Swarm-Index-Document", "index.html"))
	ref := bzzReference(t, status, respBody)
	if n := len(ref.Bytes()); n != 2*swarm.HashSize+16+1 {
		t.Fatalf("reference of %d bytes, want an ACT reference of 81", n)
	}
	if header.Get("Swarm-Encryption-Forced") != "true" || header.Get("ETag") != "" {
		t.Errorf("Swarm-Encryption-Forced %q, ETag %q; want true and none", header.Get("Swarm-Encryption-Forced"), header.Get("ETag"))
	}
	if got, want := strings.Join(header.Values("Access-Control-Expose-Headers"), ", "), "Swarm-Tag, Swarm-Act-History-Address, Swarm-Encryption-Forced"; got != want {
		t.Errorf("Access-Control-Expose-Headers %q, want %q", got, want)
	}
	history, err := swarm.ParseHexAddress(header.Get("Swarm-Act-History-Address"))
	if err != nil {
		t.Fatal(err)
	}
	ls := loadsave.NewReadonly(chunks, discardPutter{}, redundancy.DefaultDownloadLevel)
	if _, err := access.DownloadHandler(t.Context(), ls, ref, &key.PublicKey, history, accesscontrol.LatestTimestamp); err != nil {
		t.Fatalf("decrypt: %v", err)
	}

	act := map[string]string{"Swarm-Act-Publisher": publisherHex(&key.PublicKey), "Swarm-Act-History-Address": history.String()}
	for p, want := range map[string]string{"/": "<h1>index", "/sub/page.txt": "page"} {
		resp, got := bytesRequest(t, http.MethodGet, env+"/bzz/"+ref.String()+p, act)
		if resp.StatusCode != http.StatusOK || string(got) != want {
			t.Errorf("GET %s: %d %q, want 200 %q", p, resp.StatusCode, got, want)
		}
	}

	status, _, respBody = postBzz(t, env+"/bzz", body, tarUpload(e.batch.id, "Swarm-Act", "true", "Swarm-Act-History-Address", swarm.RandAddress(t).String()))
	if want := fmt.Sprintf(`{"code":500,"message":%q}`, msgActUpload); status != http.StatusInternalServerError || strings.TrimSpace(string(respBody)) != want {
		t.Errorf("unknown history: got %d %s, want %s", status, respBody, want)
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// TestBzzPostDirRouting checks which directory uploads the envelope serves
// itself: a tar or multipart body with the upload headers it serves, the
// name query parameter ignored, as bee ignores it for a directory. A
// malformed Swarm-Collection goes to bee.
func TestBzzPostDirRouting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	site := tarDir(t, []dirFileSpec{{data: []byte("x"), name: "a.txt"}})
	mp, mpType := multipartDir(t, []dirFileSpec{{data: []byte("x"), name: "a.txt", contentType: "text/plain"}})
	tests := []struct {
		name      string
		query     string
		body      []byte
		header    map[string]string
		inProcess bool
	}{
		{name: "tar collection", body: site, header: tarUpload(e.batch.id), inProcess: true},
		{name: "multipart", body: mp, header: directUpload(e.batch.id, "Content-Type", mpType), inProcess: true},
		{name: "multipart, blank around", body: mp, header: directUpload(e.batch.id, "Content-Type", "  "+strings.Replace(mpType, "multipart/form-data", "Multipart/Form-Data", 1)+" "), inProcess: true},
		{name: "name with a leading slash ignored", query: "?name=/a", body: site, header: tarUpload(e.batch.id), inProcess: true},
		{name: "collection malformed", body: site, header: tarUpload(e.batch.id, "Swarm-Collection", "x")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks := &fakeChunks{}
			env, bee := stampEnv(t, chunks, e.stamping)
			status, _, body := postBzz(t, env+"/bzz"+tc.query, tc.body, tc.header)
			if tc.inProcess {
				if status != http.StatusCreated || bee.method != "" {
					t.Fatalf("got %d %s, bee %q; want 201 served in-process", status, body, bee.method)
				}
				return
			}
			if bee.method != http.MethodPost || bee.path != "/bzz" || bee.body != string(tc.body) {
				t.Fatalf("bee got %q %q, want the request as it came", bee.method, bee.path)
			}
			if len(chunks.uploads) != 0 {
				t.Fatalf("node got %d pushes for a request bee serves", len(chunks.uploads))
			}
		})
	}
}
