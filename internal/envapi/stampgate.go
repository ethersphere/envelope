// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"errors"
	"sync"

	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// errStopping is returned for a stamp asked for after the envelope began
// stopping.
var errStopping = errors.New("envelope is stopping")

// stampGate ends stamping when the envelope stops. The node saves its stamp
// issuers once the envelope's Stop returns; a stamp issued after that would
// not be counted, and the next start would hand out its index again. Closing
// the gate waits for stamps being issued and refuses any after them, so it
// holds however long a request keeps running. A nil gate never closes.
type stampGate struct {
	mu     sync.RWMutex
	closed bool
}

// close waits for the stamps being issued and refuses new ones.
func (g *stampGate) close() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

// wrap returns s, issuing stamps only while g is open.
func (g *stampGate) wrap(s postage.Stamper) postage.Stamper {
	if g == nil {
		return s
	}
	return gatedStamper{Stamper: s, gate: g}
}

type gatedStamper struct {
	postage.Stamper
	gate *stampGate
}

func (s gatedStamper) Stamp(addr, idAddr swarm.Address) (*postage.Stamp, error) {
	s.gate.mu.RLock()
	defer s.gate.mu.RUnlock()
	if s.gate.closed {
		return nil, errStopping
	}
	return s.Stamper.Stamp(addr, idAddr)
}
