// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/file/pipeline/builder"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/manifest/mantaray"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// Bee's messages for directory uploads.
const (
	msgInvalidRequest     = "could not validate request"
	msgInvalidContentType = "invalid content-type"
	msgDirectoryStore     = "could not store directory"
	msgInvalidTarName     = "invalid filename in tar archive"
	msgFilePathTooLong    = "file path too long"

	// contentTypeTar is the media type of a tar directory upload.
	contentTypeTar = "application/x-tar"
)

var (
	// errEmptyDir is bee's error, and message, for a directory upload with
	// no file.
	errEmptyDir = errors.New("no files in root directory")
	// errIndexDocumentSlash is bee's error for an index document with a
	// slash, which it answers as any failed store.
	errIndexDocumentSlash = errors.New("index document suffix must not include slash character")
)

// bzzDirPostHandler mirrors bee's POST /bzz for a directory
// (dirUploadHandler): it reads the files of a tar or multipart/form-data
// body, splits each with bee's pipeline, stamping each chunk with the node's
// stamping state, and names them in a manifest made with bee's manifest
// package, with the index and error documents of Swarm-Index-Document and
// Swarm-Error-Document, instead of bee's HTTP API: same statuses, messages,
// headers and response. The upload is direct or stored, and ends, as for a
// single file (bzzPostHandler), with the same deliberate difference: a push
// the node refuses because the batch became unusable during the upload gets
// 422.
//
// An ACT upload encrypts the manifest's reference as for a single file.
//
// Bee answers 400 for a directory upload without a Content-Type, after its
// tag and batch checks, and leaves the upload session it opened for it; the
// envelope ends that session, which holds nothing.
func (api *Api) bzzDirPostHandler(w http.ResponseWriter, r *http.Request, req bzzUpload) {
	if req.encryptForced {
		w.Header().Set(beeapi.SwarmEncryptionForcedHeader, "true")
	}
	up, ok := api.openSplitUpload(w, r, req.splitUpload, "putter failed")
	if !ok {
		return
	}
	// drop ends an upload that failed and saves the batch's counters,
	// before the answer.
	drop := func() {
		up.putter.cleanup()
		_ = up.save()
	}

	if req.contentType == "" {
		api.log().Error(nil, "content-type required for directory upload")
		drop()
		jsonhttp.BadRequest(w, msgInvalidContentType)
		return
	}
	if r.Body == http.NoBody {
		api.log().Error(nil, "request has no body")
		drop()
		jsonhttp.BadRequest(w, msgInvalidRequest)
		return
	}
	// A parse error is left for the default case, as in bee.
	mediaType, params, _ := mime.ParseMediaType(req.contentType)
	var reader dirReader
	switch mediaType {
	case contentTypeTar:
		reader = &tarReader{r: tar.NewReader(r.Body), logger: api.log()}
	case multipartFormData:
		reader = &multipartReader{r: multipart.NewReader(r.Body, params["boundary"])}
	default:
		api.log().Error(nil, "invalid content-type for directory upload")
		drop()
		jsonhttp.BadRequest(w, msgInvalidContentType)
		return
	}

	reference, err := api.storeDir(r.Context(), req.encrypt, reader, up.putter, r.Header.Get(beeapi.SwarmIndexDocumentHeader), r.Header.Get(beeapi.SwarmErrorDocumentHeader), req.rLevel)
	if err != nil {
		api.log().Debug("store dir failed", "error", err)
		api.log().Error(nil, "store dir failed")
		drop()
		status, msg := storeDirError(err)
		jsonhttp.Respond(w, status, msg)
		return
	}

	encrypted := reference
	var history swarm.Address
	if req.act {
		encrypted, history, err = api.actEncrypt(r.Context(), up.putter, reference, req.history, req.rLevel)
		if err != nil {
			api.log().Debug("access control upload failed", "error", err)
			api.log().Error(nil, "access control upload failed")
			drop()
			status, msg := actUploadError(err)
			jsonhttp.Respond(w, status, msg)
			return
		}
	}

	pushErr := up.putter.done(reference)
	_ = up.save()
	if pushErr != nil {
		api.log().Debug("store dir failed", "error", pushErr)
		api.log().Error(nil, "store dir failed")
		status, msg := dirPushError(pushErr)
		jsonhttp.Respond(w, status, msg)
		return
	}
	api.log().Debug("bzz dir uploaded", "reference", encrypted, "tag", up.tag, "pin", req.pin)
	// Bee sets no ETag for a directory.
	api.bzzCreated(w, req.splitUpload, up.tag, encrypted, history, false)
}

// storeDirError maps a failed storeDir to bee's status and message.
func storeDirError(err error) (int, string) {
	switch {
	case errors.Is(err, postage.ErrBucketFull):
		return http.StatusPaymentRequired, msgBatchOverissued
	case errors.Is(err, errEmptyDir):
		return http.StatusBadRequest, errEmptyDir.Error()
	case errors.Is(err, tar.ErrHeader):
		return http.StatusBadRequest, msgInvalidTarName
	case errors.Is(err, mantaray.ErrPathTooLong):
		return http.StatusBadRequest, msgFilePathTooLong
	default:
		return http.StatusInternalServerError, msgDirectoryStore
	}
}

// dirPushError maps the first failed push of a directory upload to bee's
// status and message, with the deliberate difference of bytesPushError: a
// batch that became unusable during the upload gets 422.
func dirPushError(err error) (int, string) {
	if status, msg := bytesPushError(err); status != http.StatusInternalServerError || errors.Is(err, pusher.ErrCouldNotSync) {
		return status, msg
	}
	return http.StatusInternalServerError, msgDirectoryStore
}

// storeDir is bee's: it splits every file reader gives into putter, names
// each in a new manifest under its path with its name and content type,
// adds the index and error documents, and stores the manifest into putter
// too. It returns the manifest's reference.
func (api *Api) storeDir(ctx context.Context, encrypt bool, reader dirReader, putter splitPutter, indexFilename, errorFilename string, rLevel redundancy.Level) (swarm.Address, error) {
	m, err := newUploadManifest(ctx, putter, encrypt, rLevel)
	if err != nil {
		return swarm.ZeroAddress, err
	}
	if indexFilename != "" && strings.ContainsRune(indexFilename, '/') {
		return swarm.ZeroAddress, errIndexDocumentSlash
	}

	filesAdded := 0
	for {
		fileInfo, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return swarm.ZeroAddress, fmt.Errorf("read dir stream: %w", err)
		}

		// Refused before the file is stored and stamped.
		if len(fileInfo.Path) > mantaray.MaxPathLength {
			return swarm.ZeroAddress, mantaray.ErrPathTooLong
		}

		fileReference, err := builder.FeedPipeline(ctx, builder.NewPipelineBuilder(ctx, putter, encrypt, rLevel), fileInfo.Reader)
		if err != nil {
			return swarm.ZeroAddress, fmt.Errorf("store dir file: %w", err)
		}
		api.log().Debug("bzz upload dir: file dir uploaded", "file_path", fileInfo.Path, "address", fileReference)

		metadata := map[string]string{
			manifestContentTypeKey: fileInfo.ContentType,
			manifestFilenameKey:    fileInfo.Name,
		}
		if err := m.Add(ctx, fileInfo.Path, fileReference, metadata); err != nil {
			return swarm.ZeroAddress, fmt.Errorf("add to manifest: %w", err)
		}
		filesAdded++
	}
	if filesAdded == 0 {
		return swarm.ZeroAddress, errEmptyDir
	}

	if indexFilename != "" || errorFilename != "" {
		metadata := map[string]string{}
		if indexFilename != "" {
			metadata[manifestIndexDocumentKey] = indexFilename
		}
		if errorFilename != "" {
			metadata[manifestErrorDocumentKey] = errorFilename
		}
		if err := m.Add(ctx, manifestRootPath, swarm.ZeroAddress, metadata); err != nil {
			return swarm.ZeroAddress, fmt.Errorf("add to manifest: %w", err)
		}
	}

	reference, err := m.Store(ctx)
	if err != nil {
		return swarm.ZeroAddress, fmt.Errorf("store manifest: %w", err)
	}
	api.log().Debug("bzz upload dir: uploaded dir finished", "address", reference)
	return reference, nil
}

// dirFile is a file of a directory upload, as bee's FileInfo.
type dirFile struct {
	Path        string
	Name        string
	ContentType string
	Reader      io.Reader
}

// dirReader gives the files of a directory upload one by one, and io.EOF
// after the last.
type dirReader interface {
	Next() (*dirFile, error)
}

// tarReader is bee's: it gives the regular files of a tar archive, with the
// content type of their extension, and skips everything else.
type tarReader struct {
	r      *tar.Reader
	logger log.Logger
}

func (t *tarReader) Next() (*dirFile, error) {
	for {
		fileHeader, err := t.r.Next()
		if err != nil {
			return nil, err
		}

		fileName := fileHeader.FileInfo().Name()
		contentType := mime.TypeByExtension(filepath.Ext(fileHeader.Name))
		filePath := filepath.Clean(fileHeader.Name)

		if filePath == "." {
			t.logger.Warning("skipping file upload empty path")
			continue
		}
		if runtime.GOOS == "windows" {
			// Always the Unix path separator.
			filePath = filepath.ToSlash(filePath)
		}
		// Only regular files are stored.
		if !fileHeader.FileInfo().Mode().IsRegular() {
			t.logger.Warning("bzz upload dir: skipping file upload as it is not a regular file", "file_path", filePath)
			continue
		}

		return &dirFile{Path: filePath, Name: fileName, ContentType: contentType, Reader: t.r}, nil
	}
}

// multipartReader is bee's: it gives each part of a multipart/form-data
// body as a file, at its file name (or form name) with the part's content
// type.
type multipartReader struct {
	r *multipart.Reader
}

func (m *multipartReader) Next() (*dirFile, error) {
	part, err := m.r.NextPart()
	if err != nil {
		return nil, err
	}

	filePath := part.FileName()
	if filePath == "" {
		filePath = part.FormName()
	}
	return &dirFile{
		Path:        filePath,
		Name:        filepath.Base(filePath),
		ContentType: part.Header.Get(beeapi.ContentTypeHeader),
		Reader:      part,
	}, nil
}
