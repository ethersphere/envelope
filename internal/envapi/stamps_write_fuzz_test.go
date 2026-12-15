// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"math/big"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/transaction"
)

// FuzzBatchWriteParse checks that the batch write parser never panics and
// that every request it accepts is one bee would accept too: a positive
// amount, a depth in bee's range, a 32-byte batch ID, and gas headers inside
// bee's bounds.
func FuzzBatchWriteParse(f *testing.F) {
	id := "1111111111111111111111111111111111111111111111111111111111111111"
	f.Add("create", "1000", "20", "", "", "", "", "")
	f.Add("create", "0", "17", "", "false", "0", "0", "")
	f.Add("create", "+5", "16", "", "maybe", "-1", "x", "urgent")
	f.Add("create", "99999999999999999999999999", "255", "", "1", "1000000000000", "18446744073709551615", "")
	f.Add("create", "1", "256", "", "", "1000000000001", "18446744073709551616", "low")
	f.Add("topup", "10", "", id, "", "", "", "aggressive")
	f.Add("topup", "10", "", id[:62], "", "1", "", "market")
	f.Add("dilute", "", "21", id, "", "", "", "")
	f.Add("dilute", "", "0", "zz"+id[2:], "", "", "", "LOW ")
	f.Fuzz(func(t *testing.T, route, amount, depth, batchID, immutable, gasPrice, gasLimit, priority string) {
		br, ok := map[string]batchRoute{"create": routeCreate, "topup": routeTopUp, "dilute": routeDilute}[route]
		if !ok {
			return
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
		r.SetPathValue("amount", amount)
		r.SetPathValue("depth", depth)
		r.SetPathValue("batch_id", batchID)
		for k, v := range map[string]string{"Immutable": immutable, "Gas-Price": gasPrice, "Gas-Limit": gasLimit, "Fee-Priority": priority} {
			if v != "" {
				r.Header.Set(k, v)
			}
		}
		b := &batchWrites{min: transaction.FeePriorityLow, max: transaction.FeePriorityMarket}
		w, ok := b.parse(r, br)
		if !ok {
			return
		}
		switch route {
		case "create":
			if w.amount == nil || w.amount.Sign() <= 0 || !sameNumber(w.amount, amount) || w.depth < minBatchDepth || !sameNumber(big.NewInt(int64(w.depth)), depth) {
				t.Fatalf("accepted create amount %q depth %q", amount, depth)
			}
			if immutable != "" {
				if v, err := strconv.ParseBool(immutable); err != nil || v != w.immutable {
					t.Fatalf("accepted Immutable %q as %v", immutable, w.immutable)
				}
			} else if !w.immutable {
				t.Fatal("default must be immutable")
			}
		case "topup":
			if len(w.batchID) != 32 || w.amount == nil || w.amount.Sign() <= 0 || !sameNumber(w.amount, amount) {
				t.Fatalf("accepted topup %q %q", batchID, amount)
			}
		case "dilute":
			if len(w.batchID) != 32 || w.depth == 0 || !sameNumber(big.NewInt(int64(w.depth)), depth) {
				t.Fatalf("accepted dilute %q %q", batchID, depth)
			}
		}
		if gasPrice != "" {
			p, ok := new(big.Int).SetString(gasPrice, 10)
			if !ok || p.Sign() < 0 || p.Cmp(big.NewInt(maxGasPriceWei)) > 0 {
				t.Fatalf("accepted Gas-Price %q", gasPrice)
			}
		}
		if gasLimit != "" {
			if _, err := strconv.ParseUint(gasLimit, 10, 64); err != nil {
				t.Fatalf("accepted Gas-Limit %q", gasLimit)
			}
		}
		tier, err := transaction.ParseFeePriority(priority)
		if err != nil || (tier != 0 && (gasPrice != "" || tier < b.min || tier > b.max)) {
			t.Fatalf("accepted Fee-Priority %q with Gas-Price %q", priority, gasPrice)
		}
		_ = w.gas(r.Context())
	})
}

// sameNumber reports whether s is the decimal digits of v.
func sameNumber(v *big.Int, s string) bool {
	n, ok := new(big.Int).SetString(s, 10)
	return ok && n.Cmp(v) == 0
}
