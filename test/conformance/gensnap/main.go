// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Command gensnap writes a postage snapshot with one test batch owned by the
// node in a data directory, so a test node can upload without a real chain:
//
//	gensnap -data-dir DIR -password PW -contract ADDR -start-block N -out FILE
//
// It prints the batch ID. The snapshot holds two logs of the postage
// contract: BatchCreated at start-block+1, and PriceUpdate(0) twenty blocks
// later. bee replays a snapshot only up to a few blocks before its last log,
// so the second log is what lets the first one apply; a price of 0 keeps the
// batch from ever expiring. The chain the node connects to must be at least
// at start-block+21 when the node starts.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"os"
	"strings"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethersphere/bee/v2/pkg/config"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/keystore/file"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "gensnap:", err)
		os.Exit(1)
	}
}

func run() error {
	dataDir := flag.String("data-dir", "", "data directory of the node that owns the batch")
	password := flag.String("password", "", "password of the node's keys")
	contract := flag.String("contract", "", "postage contract address the node uses")
	startBlock := flag.Uint64("start-block", 1, "postage contract start block the node uses")
	chainID := flag.Int64("chain-id", 1337, "chain ID of the node's chain backend, to pick the postage ABI")
	depth := flag.Uint("depth", 24, "batch depth")
	out := flag.String("out", "", "snapshot file to write (NDJSON)")
	flag.Parse()
	if *dataDir == "" || *contract == "" || *out == "" {
		return errors.New("-data-dir, -contract and -out are required")
	}
	if !common.IsHexAddress(*contract) {
		return fmt.Errorf("malformed contract address %q", *contract)
	}

	key, _, err := file.New(*dataDir+"/keys").Key("swarm", *password, crypto.EDGSecp256_K1)
	if err != nil {
		return fmt.Errorf("read node key: %w", err)
	}
	owner, err := crypto.NewDefaultSigner(key).EthereumAddress()
	if err != nil {
		return fmt.Errorf("node address: %w", err)
	}

	chainCfg, _ := config.GetByChainID(*chainID)
	postageABI, err := abi.JSON(strings.NewReader(chainCfg.PostageStampABI))
	if err != nil {
		return fmt.Errorf("postage abi: %w", err)
	}

	var batchID [32]byte
	if _, err := rand.Read(batchID[:]); err != nil {
		return err
	}

	balance := new(big.Int).Lsh(big.NewInt(1), 72) // per chunk
	total := new(big.Int).Lsh(balance, *depth)
	created := postageABI.Events["BatchCreated"]
	createdData, err := created.Inputs.NonIndexed().Pack(total, balance, owner, uint8(*depth), uint8(16), false)
	if err != nil {
		return fmt.Errorf("pack BatchCreated: %w", err)
	}
	price := postageABI.Events["PriceUpdate"]
	priceData, err := price.Inputs.NonIndexed().Pack(big.NewInt(0))
	if err != nil {
		return fmt.Errorf("pack PriceUpdate: %w", err)
	}

	addr := common.HexToAddress(*contract)
	logs := []types.Log{
		{Address: addr, Topics: []common.Hash{created.ID, batchID}, Data: createdData, BlockNumber: *startBlock + 1},
		{Address: addr, Topics: []common.Hash{price.ID}, Data: priceData, BlockNumber: *startBlock + 21},
	}

	f, err := os.Create(*out)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	for _, l := range logs {
		if err := enc.Encode(l); err != nil {
			_ = f.Close()
			return fmt.Errorf("write log: %w", err)
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	_, err = fmt.Fprintln(os.Stdout, hex.EncodeToString(batchID[:]))
	return err
}
