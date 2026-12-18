// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/file/pipeline/builder"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/manifest/mantaray"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

const (
	// multipartFormData is the media type that makes a POST /bzz a
	// directory upload, as in bee.
	multipartFormData = "multipart/form-data"
	// contentTypeSniffLen is how much of a file without a Content-Type bee
	// reads to detect one.
	contentTypeSniffLen = 512
)

// bzzUpload is a POST /bzz request the envelope uploads itself: a single
// file or a directory, with its headers and query parsed as bee parses them.
type bzzUpload struct {
	splitUpload
	// dir is a directory upload (Swarm-Collection: true, or a
	// multipart/form-data body), served by bzzDirPostHandler.
	dir bool
	// contentType is the Content-Type, trimmed as bee trims it. When it is
	// empty, bee detects one from the start of a single file, and refuses a
	// directory.
	contentType string
	// name is the file's name, from the name query parameter. When it is
	// empty, the file is named by its reference, as in bee. A directory
	// upload has none.
	name string
}

// inProcessBzzPost reports whether a POST /bzz request is one the envelope
// uploads itself, and returns it: the upload headers bee's POST /bytes also
// reads must allow it (see inProcessSplitUpload) and Swarm-Collection must
// parse. A directory (Swarm-Collection true, or a multipart/form-data body)
// is taken as it comes: bee answers its other faults only once it has read
// its tag and batch, as the envelope does. A single file needs a name query
// parameter bee accepts: no leading slash, and no longer than a manifest
// path. Bee gets everything else, so it gives its own answer to it. Only
// the headers and query are read; the body is left for whoever serves it.
func (api *Api) inProcessBzzPost(r *http.Request) (bzzUpload, bool) {
	up, ok := api.inProcessSplitUpload(r)
	if !ok {
		return bzzUpload{}, false
	}
	collection, _, ok := headerBool(r, beeapi.SwarmCollectionHeader)
	if !ok {
		return bzzUpload{}, false
	}
	contentType := strings.TrimSpace(r.Header.Get(beeapi.ContentTypeHeader))
	mt, _, err := mime.ParseMediaType(contentType)
	if collection || err == nil && mt == multipartFormData {
		return bzzUpload{splitUpload: up, dir: true, contentType: contentType}, true
	}
	// Bee refuses a name that starts with a slash, and one longer than a
	// manifest path may be, before it reads the body.
	name := r.URL.Query().Get("name")
	if strings.HasPrefix(name, "/") || len(name) > mantaray.MaxPathLength {
		return bzzUpload{}, false
	}
	return bzzUpload{splitUpload: up, contentType: contentType, name: name}, true
}

// bzzPostHandler mirrors bee's POST /bzz for a single file: it splits the
// file with bee's pipeline, stamping each chunk with the node's stamping
// state, then stores a manifest naming it, as bee does, instead of bee's
// HTTP API: same statuses, messages, headers and response. The upload is
// direct or stored, and ends, as for POST /bytes (bytesPostHandler), with
// the same deliberate difference: a push the node refuses because the batch
// became unusable during the upload gets 422.
//
// An ACT upload encrypts the manifest's reference as bee's
// actEncryptionHandler does, once the manifest is stored: the response
// carries the encrypted reference, also as ETag, and the history address.
// The history and access control trie chunks are stamped and stored or
// pushed with the upload's own. If the encryption fails, the upload is
// dropped, as bee drops it.
func (api *Api) bzzPostHandler(w http.ResponseWriter, r *http.Request, req bzzUpload) {
	if req.encryptForced {
		w.Header().Set(beeapi.SwarmEncryptionForcedHeader, "true")
	}
	up, ok := api.openSplitUpload(w, r, req.splitUpload, "putter failed")
	if !ok {
		return
	}

	manifestReference, fail := api.storeFile(r.Context(), r.Body, req.encrypt, req.rLevel, req.contentType, req.name, up.putter)
	var (
		reference = manifestReference
		history   swarm.Address
		actErr    error
	)
	if fail == nil && req.act {
		reference, history, actErr = api.actEncrypt(r.Context(), up.putter, manifestReference, req.history, req.rLevel)
	}
	// The upload ends before the answer, whatever it is, as in
	// bytesPostHandler. Bee drops a failed upload (cleanupOnErrWriter) and
	// ends one that went through, at the manifest's reference.
	var pushErr error
	if fail != nil || actErr != nil {
		up.putter.cleanup()
	} else {
		pushErr = up.putter.done(manifestReference)
	}
	_ = up.save()
	if fail != nil {
		api.log().Debug(fail.log, "file_name", req.name, "error", fail.err)
		api.log().Error(nil, fail.log, "file_name", req.name)
		jsonhttp.Respond(w, fail.status, fail.msg)
		return
	}
	if actErr != nil {
		api.log().Debug("access control upload failed", "error", actErr)
		api.log().Error(nil, "access control upload failed")
		status, msg := actUploadError(actErr)
		jsonhttp.Respond(w, status, msg)
		return
	}
	if pushErr != nil {
		api.log().Debug("done split failed", "reference", manifestReference, "error", pushErr)
		api.log().Error(nil, "done split failed")
		status, msg := bytesPushError(pushErr)
		jsonhttp.Respond(w, status, msg)
		return
	}
	api.log().Debug("bzz uploaded", "reference", reference, "tag", up.tag, "pin", req.pin)
	api.bzzCreated(w, req.splitUpload, up.tag, reference, history, true)
}

// bzzCreated answers a POST /bzz that went through as bee does: 201 with the
// reference, also as ETag when etag is set (a single file), the tag of a
// stored upload, and for an ACT upload the history address.
func (api *Api) bzzCreated(w http.ResponseWriter, req splitUpload, tag uint64, reference, history swarm.Address, etag bool) {
	if tag != 0 {
		w.Header().Set(beeapi.SwarmTagHeader, strconv.FormatUint(tag, 10))
	}
	if etag {
		w.Header().Set(beeapi.ETagHeader, fmt.Sprintf("%q", reference.String()))
	}
	w.Header().Set(beeapi.AccessControlExposeHeaders, beeapi.SwarmTagHeader)
	if req.act {
		w.Header().Set(beeapi.SwarmActHistoryAddressHeader, history.String())
		w.Header().Add(beeapi.AccessControlExposeHeaders, beeapi.SwarmActHistoryAddressHeader)
		if req.encryptForced {
			w.Header().Add(beeapi.AccessControlExposeHeaders, beeapi.SwarmEncryptionForcedHeader)
		}
	}
	jsonhttp.Created(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: reference})
}

// uploadFailure is a failed step of a POST /bzz: what bee logs, and the
// status and message it answers with.
type uploadFailure struct {
	log    string
	status int
	msg    any // a string, or nil for the status text
	err    error
}

// storeFile does what bee's fileUploadHandler does with the body of a
// single-file POST /bzz: it splits the file into putter, detecting its
// content type first when there is none, then makes a manifest with the
// file under its name and the name as the index document, and stores the
// manifest into putter too. It returns the manifest's reference.
func (api *Api) storeFile(ctx context.Context, body io.Reader, encrypt bool, rLevel redundancy.Level, contentType, name string, putter splitPutter) (swarm.Address, *uploadFailure) {
	if contentType == "" {
		sniff := make([]byte, contentTypeSniffLen)
		n, err := io.ReadFull(body, sniff)
		sniff = sniff[:n]
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return swarm.ZeroAddress, &uploadFailure{log: "body read failed", status: http.StatusBadRequest, msg: "failed to read request body", err: err}
		}
		contentType = http.DetectContentType(sniff)
		body = io.MultiReader(bytes.NewReader(sniff), body)
	}

	file, err := builder.FeedPipeline(ctx, builder.NewPipelineBuilder(ctx, putter, encrypt, rLevel), body)
	if err != nil {
		f := &uploadFailure{log: "file store failed", status: http.StatusInternalServerError, msg: "could not store file", err: err}
		if errors.Is(err, postage.ErrBucketFull) {
			f.status, f.msg = http.StatusPaymentRequired, msgBatchOverissued
		}
		return swarm.ZeroAddress, f
	}

	// Bee names a file without a name by its reference. It checks that name
	// as it checks the query's, but a reference never starts with a slash.
	if name == "" {
		name = file.String()
	}

	m, err := newUploadManifest(ctx, putter, encrypt, rLevel)
	if err != nil {
		f := &uploadFailure{log: "create manifest failed", status: http.StatusInternalServerError, err: err}
		if errors.Is(err, errInvalidManifestType) {
			f.status, f.msg = http.StatusBadRequest, "create manifest failed"
		}
		return swarm.ZeroAddress, f
	}
	err = m.Add(ctx, manifestRootPath, swarm.ZeroAddress, map[string]string{manifestIndexDocumentKey: name})
	if err != nil {
		return swarm.ZeroAddress, &uploadFailure{log: "adding metadata to manifest failed", status: http.StatusInternalServerError, msg: "add metadata failed", err: err}
	}
	metadata := map[string]string{
		manifestContentTypeKey: contentType,
		manifestFilenameKey:    name,
	}
	if err := m.Add(ctx, name, file, metadata); err != nil {
		return swarm.ZeroAddress, &uploadFailure{log: "adding file to manifest failed", status: http.StatusInternalServerError, msg: "add file failed", err: err}
	}
	api.log().Debug("info", "encrypt", encrypt, "file_name", name, "hash", file, "metadata", metadata)

	reference, err := m.Store(ctx)
	if err != nil {
		f := &uploadFailure{log: "manifest store failed", status: http.StatusInternalServerError, msg: "manifest store failed", err: err}
		if errors.Is(err, postage.ErrBucketFull) {
			f.status, f.msg = http.StatusPaymentRequired, msgBatchOverissued
		}
		return swarm.ZeroAddress, f
	}
	api.log().Debug("store", "manifest_reference", reference)
	return reference, nil
}
