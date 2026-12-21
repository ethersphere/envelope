// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"errors"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/loadsave"
	"github.com/ethersphere/envelope/pkg/file/pipeline"
	"github.com/ethersphere/envelope/pkg/file/pipeline/builder"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/manifest"
)

// The manifest paths and metadata keys bee's POST /bzz writes.
const (
	manifestRootPath         = manifest.RootPath
	manifestIndexDocumentKey = manifest.WebsiteIndexDocumentSuffixKey
	manifestErrorDocumentKey = manifest.WebsiteErrorDocumentPathKey
	manifestContentTypeKey   = manifest.EntryMetadataContentTypeKey
	manifestFilenameKey      = manifest.EntryMetadataFilenameKey
)

// errInvalidManifestType is the error of a manifest of a type bee doesn't
// know.
var errInvalidManifestType = manifest.ErrInvalidManifestType

// uploadManifest is the manifest an upload builds: the paths it adds, and
// the reference it is stored under. This file is the only place the
// envelope uses bee's manifest and loadsave packages, so another manifest
// implementation can replace them here without touching the upload
// handlers.
type uploadManifest interface {
	Add(ctx context.Context, path string, reference swarm.Address, metadata map[string]string) error
	Store(ctx context.Context) (swarm.Address, error)
}

// newUploadManifest returns a new, empty manifest of bee's default type, as
// bee's POST /bzz makes one: its nodes are split with bee's pipeline into
// putter when it is stored, encrypted or not, at redundancy level rLevel.
//
// Bee also gives the manifest a getter, to load nodes stored before. A new
// manifest never loads one (its nodes have no reference until they are
// stored), so this one gets none: a load would fail with errManifestLoad.
func newUploadManifest(ctx context.Context, putter storage.Putter, encrypt bool, rLevel redundancy.Level) (uploadManifest, error) {
	ls := loadsave.New(noManifestLoad{}, noManifestLoad{}, func() pipeline.Interface {
		return builder.NewPipelineBuilder(ctx, putter, encrypt, rLevel)
	}, rLevel)
	m, err := manifest.NewDefaultManifest(ls, encrypt)
	if err != nil {
		return nil, err
	}
	return beeManifest{m: m}, nil
}

// beeManifest is an uploadManifest backed by bee's manifest package.
type beeManifest struct {
	m manifest.Interface
}

func (b beeManifest) Add(ctx context.Context, path string, reference swarm.Address, metadata map[string]string) error {
	return b.m.Add(ctx, path, manifest.NewEntry(reference, metadata))
}

func (b beeManifest) Store(ctx context.Context) (swarm.Address, error) {
	return b.m.Store(ctx)
}

// errManifestLoad is the error of a manifest load, which a new manifest
// never makes.
var errManifestLoad = errors.New("a new manifest loads no stored node")

// noManifestLoad is the getter, and the putter for recovered chunks, of a
// new manifest's loadsave: both fail, as a new manifest uses neither.
type noManifestLoad struct{}

func (noManifestLoad) Get(context.Context, swarm.Address) (swarm.Chunk, error) {
	return nil, errManifestLoad
}

func (noManifestLoad) Put(context.Context, swarm.Chunk) error { return errManifestLoad }
