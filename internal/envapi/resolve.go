// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/resolver/multiresolver"
	"github.com/spf13/viper"
)

// optionResolverEndpoints is bee's --resolver-options: the ENS endpoints
// names are resolved with, one per TLD. The envelope reads it from the
// shared config to resolve names as bee does.
const optionResolverEndpoints = "resolver-options"

// nameResolver resolves an ENS name or a CID to a reference, as bee's
// resolver does for the {address} of its routes.
type nameResolver interface {
	Resolve(name string) (swarm.Address, error)
}

// newResolver returns a resolver built as bee's node builds its own: an ENS
// client for each endpoint in --resolver-options, and bee's CID resolver,
// which needs no endpoint. An endpoint that can't be reached is logged and
// left out, as in bee. The node doesn't hand its resolver to programs, so
// the envelope keeps its own, with its own ENS connections; Close closes
// them.
func newResolver(cfg *viper.Viper, logger log.Logger) (*multiresolver.MultiResolver, error) {
	var conns []multiresolver.ConnectionConfig
	if cfg != nil {
		if endpoints := cfg.GetStringSlice(optionResolverEndpoints); len(endpoints) > 0 {
			var err error
			conns, err = multiresolver.ParseConnectionStrings(endpoints)
			if err != nil {
				return nil, fmt.Errorf("parse resolver endpoints: %w", err)
			}
		}
	}
	return multiresolver.NewMultiResolver(
		multiresolver.WithConnectionConfigs(conns),
		multiresolver.WithLogger(logger),
		multiresolver.WithDefaultCIDResolver(),
	), nil
}

// resolveName resolves name, an {address} that isn't hex, as bee's
// resolveNameOrAddress does. ok is false without a resolver and when the
// name doesn't resolve: bee then gets the request and answers with its own
// error, after its own attempt.
func (api *Api) resolveName(name string) (swarm.Address, bool) {
	if api.resolver == nil {
		return swarm.ZeroAddress, false
	}
	addr, err := api.resolver.Resolve(name)
	if err != nil {
		api.log().Debug("resolve name failed", "name", name, "error", err)
		return swarm.ZeroAddress, false
	}
	api.log().Debug("resolve name: address resolved", "name", name, "address", addr)
	return addr, true
}
