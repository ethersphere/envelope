// Copyright 2020 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Copied from github.com/ethersphere/bee/v2 at bee commit b485410b20180e5bee522d1c3a5a7d460008fe40.

package store

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/encryption"
	storage "github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

type decryptingStore struct {
	storage.Getter
}

func New(s storage.Getter) storage.Getter {
	return &decryptingStore{s}
}

func (s *decryptingStore) Get(ctx context.Context, addr swarm.Address) (ch swarm.Chunk, err error) {
	switch l := len(addr.Bytes()); l {
	case swarm.HashSize:
		// normal, unencrypted content
		return s.Getter.Get(ctx, addr)

	case encryption.ReferenceSize:
		// encrypted reference
		ref := addr.Bytes()
		address := swarm.NewAddress(ref[:swarm.HashSize])
		ch, err := s.Getter.Get(ctx, address)
		if err != nil {
			return nil, err
		}

		d, err := DecryptChunkData(ch.Data(), ref[swarm.HashSize:])
		if err != nil {
			return nil, err
		}
		return swarm.NewChunk(address, d), nil

	default:
		return nil, storage.ErrReferenceLength
	}
}

func DecryptChunkData(chunkData []byte, encryptionKey encryption.Key) ([]byte, error) {
	decryptedSpan, decryptedData, err := decrypt(chunkData, encryptionKey)
	if err != nil {
		return nil, err
	}

	// removing extra bytes which were just added for padding
	level, span := redundancy.DecodeSpan(decryptedSpan)
	length := binary.LittleEndian.Uint64(span)
	if length > swarm.ChunkSize {
		dataRefSize := uint64(swarm.HashSize + encryption.KeyLength)
		dataShards, parities := file.ReferenceCount(length, level, true)
		length = dataRefSize*uint64(dataShards) + uint64(parities*swarm.HashSize)
	}

	c := make([]byte, length+8)
	copy(c[:8], decryptedSpan)
	copy(c[8:], decryptedData[:length])

	return c, nil
}

func decrypt(chunkData []byte, key encryption.Key) ([]byte, []byte, error) {
	if len(chunkData) < swarm.SpanSize {
		return nil, nil, fmt.Errorf("chunk data shorter than span: %w", swarm.ErrInvalidChunk)
	}
	decryptedSpan, err := encryption.NewSpanEncryption(key).Decrypt(chunkData[:swarm.SpanSize])
	if err != nil {
		return nil, nil, err
	}
	decryptedData, err := encryption.NewDataEncryption(key).Decrypt(chunkData[swarm.SpanSize:])
	if err != nil {
		return nil, nil, err
	}
	return decryptedSpan, decryptedData, nil
}
