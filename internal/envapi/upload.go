// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// upload is the session of one upload, as bee's upload session: chunks put
// in it are stamped and stored in the node's upload store under a tag, or
// pushed through the node's RPC service. It ends once, with commit or abort,
// and the batch issuer's counters are saved when it ends, whatever the
// outcome, before the handler answers.
//
// A handler defers abort right after newUpload and calls commit only once
// everything went through: every other way out, any error answer included,
// drops what the upload stored (the tag's chunks, a half pin) and waits for
// its pushes, as bee cleans up its session on any error answer.
type upload struct {
	bytesPutter
	save  func() error
	ended bool
}

// newUpload starts an upload stamped by stamper. A stored upload goes into
// the node's upload store under tag, pinned if pin; any other is pushed. If
// the store refuses the session, the issuer's counters are saved and the
// error returned.
func (api *Api) newUpload(ctx context.Context, stamper postage.Stamper, save func() error, stored, pin bool, tag uint64) (*upload, error) {
	if !stored {
		return &upload{bytesPutter: newPushPutter(ctx, api.chunks, stamper), save: save}, nil
	}
	session, err := api.uploads.Upload(ctx, pin, tag)
	if err != nil {
		_ = save()
		return nil, fmt.Errorf("upload session: %w", err)
	}
	return &upload{bytesPutter: &storePutter{session: session, stamper: stamper}, save: save}, nil
}

// commit ends the upload that went through: it ends each of refs in order,
// as bee's session Done does (stored chunks go to the pusher under the tag;
// pushes are waited for), and saves the issuer's counters. If one fails, it
// drops the upload as abort does and returns its index and error.
func (u *upload) commit(refs ...swarm.Address) (int, error) {
	if u.ended {
		return 0, nil
	}
	for i, ref := range refs {
		if err := u.done(ref); err != nil {
			u.abort()
			return i, err
		}
	}
	u.ended = true
	_ = u.save()
	return 0, nil
}

// abort ends an upload that did not go through: it drops what was stored,
// waits for the pushes, and saves the issuer's counters. It does nothing
// once the upload has ended.
func (u *upload) abort() {
	if u.ended {
		return
	}
	u.ended = true
	u.cleanup()
	_ = u.save()
}
