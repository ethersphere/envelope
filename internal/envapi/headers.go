// Copyright 2020 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Copied from github.com/ethersphere/bee/v2/pkg/api/api.go at bee commit b485410b20180e5bee522d1c3a5a7d460008fe40.

package envapi

// Header names of bee's HTTP API. The envelope reads and writes the same
// names, so a client that talks to bee can talk to the envelope unchanged.
const (
	SwarmPinHeader                    = "Swarm-Pin"
	SwarmTagHeader                    = "Swarm-Tag"
	SwarmEncryptHeader                = "Swarm-Encrypt"
	SwarmIndexDocumentHeader          = "Swarm-Index-Document"
	SwarmErrorDocumentHeader          = "Swarm-Error-Document"
	SwarmSocSignatureHeader           = "Swarm-Soc-Signature"
	SwarmFeedIndexHeader              = "Swarm-Feed-Index"
	SwarmFeedIndexNextHeader          = "Swarm-Feed-Index-Next"
	SwarmFeedResolvedVersionHeader    = "Swarm-Feed-Resolved-Version"
	SwarmOnlyRootChunk                = "Swarm-Only-Root-Chunk"
	SwarmCollectionHeader             = "Swarm-Collection"
	SwarmPostageBatchIdHeader         = "Swarm-Postage-Batch-Id"
	SwarmPostageStampHeader           = "Swarm-Postage-Stamp"
	SwarmDeferredUploadHeader         = "Swarm-Deferred-Upload"
	SwarmRedundancyLevelHeader        = "Swarm-Redundancy-Level"
	SwarmRedundancyStrategyHeader     = "Swarm-Redundancy-Strategy"
	SwarmRedundancyFallbackModeHeader = "Swarm-Redundancy-Fallback-Mode"
	SwarmChunkRetrievalTimeoutHeader  = "Swarm-Chunk-Retrieval-Timeout"
	SwarmLookAheadBufferSizeHeader    = "Swarm-Lookahead-Buffer-Size"
	SwarmActHeader                    = "Swarm-Act"
	SwarmActTimestampHeader           = "Swarm-Act-Timestamp"
	SwarmActPublisherHeader           = "Swarm-Act-Publisher"
	SwarmActHistoryAddressHeader      = "Swarm-Act-History-Address"
	SwarmEncryptionForcedHeader       = "Swarm-Encryption-Forced"
	SwarmSocFieldsHeader              = "Swarm-Soc-Fields"
	SwarmCacheWrappedChunkHeader      = "Swarm-Cache-Wrapped-Chunk"
	SwarmCacheHeader                  = "Swarm-Cache"

	ImmutableHeader = "Immutable"
	GasPriceHeader  = "Gas-Price"
	GasLimitHeader  = "Gas-Limit"
	ETagHeader      = "ETag"

	FeePriorityHeader       = "Fee-Priority"
	GasFeeBumpPercentHeader = "Gas-Fee-Bump-Percent"

	AuthorizationHeader        = "Authorization"
	AcceptEncodingHeader       = "Accept-Encoding"
	ContentTypeHeader          = "Content-Type"
	ContentDispositionHeader   = "Content-Disposition"
	ContentLengthHeader        = "Content-Length"
	ContentRangeHeader         = "Content-Range"
	AcceptRangesHeader         = "Accept-Ranges"
	RangeHeader                = "Range"
	OriginHeader               = "Origin"
	AccessControlExposeHeaders = "Access-Control-Expose-Headers"
)
