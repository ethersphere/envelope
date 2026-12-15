// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Command devchain deploys the postage contracts on a geth dev chain and
// funds a test node, so the node can buy, top up and dilute batches:
//
//	devchain -rpc URL -data-dir DIR -password PW
//
// It deploys the BZZ token and the PostageStamp contract from the bytecode
// bee's contract bindings ship for testnet (go-storage-incentives-abi), the
// same contract version whose ABI bee uses on a dev chain. The dev chain's
// unlocked account sends every transaction, keeps the contracts' admin roles
// and gets the postage price oracle role, so tests can change the price as
// the oracle does. The node in DIR gets ETH for gas and BZZ. It prints the
// token and postage contract addresses, one per line.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"os"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/keystore/file"
	sabi "github.com/ethersphere/go-storage-incentives-abi/abi"
)

// minimumBucketDepth is the PostageStamp constructor's bucket depth, bee's
// postagecontract.BucketDepth.
const minimumBucketDepth = 16

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "devchain:", err)
		os.Exit(1)
	}
}

func run() error {
	url := flag.String("rpc", "", "JSON-RPC URL of the geth dev chain")
	dataDir := flag.String("data-dir", "", "data directory of the node to fund")
	password := flag.String("password", "", "password of the node's keys")
	flag.Parse()
	if *url == "" || *dataDir == "" {
		return errors.New("-rpc and -data-dir are required")
	}

	key, _, err := file.New(*dataDir+"/keys").Key("swarm", *password, crypto.EDGSecp256_K1)
	if err != nil {
		return fmt.Errorf("read node key: %w", err)
	}
	node, err := crypto.NewDefaultSigner(key).EthereumAddress()
	if err != nil {
		return fmt.Errorf("node address: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	c, err := rpc.DialContext(ctx, *url)
	if err != nil {
		return err
	}
	defer c.Close()
	var accounts []common.Address
	if err := c.CallContext(ctx, &accounts, "eth_accounts"); err != nil {
		return fmt.Errorf("dev account: %w", err)
	}
	if len(accounts) == 0 {
		return errors.New("dev chain has no unlocked account")
	}
	ch := &chain{c: c, from: accounts[0]}

	tokenABI, err := abi.JSON(strings.NewReader(sabi.TestnetBzzTokenABI))
	if err != nil {
		return fmt.Errorf("token abi: %w", err)
	}
	postageABI, err := abi.JSON(strings.NewReader(sabi.TestnetPostageStampABI))
	if err != nil {
		return fmt.Errorf("postage abi: %w", err)
	}

	supply := new(big.Int).Exp(big.NewInt(10), big.NewInt(32), nil)
	args, err := tokenABI.Pack("", "Test BZZ", "tBZZ", supply)
	if err != nil {
		return fmt.Errorf("pack token constructor: %w", err)
	}
	token, err := ch.deploy(ctx, "token", sabi.TestnetBzzTokenBin, args)
	if err != nil {
		return err
	}
	args, err = postageABI.Pack("", token, uint8(minimumBucketDepth))
	if err != nil {
		return fmt.Errorf("pack postage constructor: %w", err)
	}
	postage, err := ch.deploy(ctx, "postage", sabi.TestnetPostageStampBin, args)
	if err != nil {
		return err
	}

	// The price oracle role, for tests that change the price.
	role, err := ch.call(ctx, postage, postageABI, "PRICE_ORACLE_ROLE")
	if err != nil {
		return err
	}
	data, err := postageABI.Pack("grantRole", common.BytesToHash(role), ch.from)
	if err != nil {
		return fmt.Errorf("pack grantRole: %w", err)
	}
	if _, err := ch.send(ctx, "grant the price oracle role", &postage, nil, data); err != nil {
		return err
	}

	// Gas for the node, and BZZ: a hundredth of the supply.
	eth := new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil) // 100 ETH
	if _, err := ch.send(ctx, "fund node with ETH", &node, eth, nil); err != nil {
		return err
	}
	data, err = tokenABI.Pack("transfer", node, new(big.Int).Div(supply, big.NewInt(100)))
	if err != nil {
		return fmt.Errorf("pack transfer: %w", err)
	}
	if _, err := ch.send(ctx, "fund node with BZZ", &token, nil, data); err != nil {
		return err
	}

	_, err = fmt.Fprintf(os.Stdout, "%s\n%s\n", token.Hex(), postage.Hex())
	return err
}

// chain sends transactions from the dev chain's unlocked account.
type chain struct {
	c    *rpc.Client
	from common.Address
}

// call returns the result of a view method without arguments.
func (ch *chain) call(ctx context.Context, to common.Address, a abi.ABI, method string) ([]byte, error) {
	data, err := a.Pack(method)
	if err != nil {
		return nil, fmt.Errorf("pack %s: %w", method, err)
	}
	var out hexutil.Bytes
	if err := ch.c.CallContext(ctx, &out, "eth_call", map[string]any{"to": to, "data": hexutil.Bytes(data)}, "latest"); err != nil {
		return nil, fmt.Errorf("call %s: %w", method, err)
	}
	return out, nil
}

func (ch *chain) deploy(ctx context.Context, what, bin string, args []byte) (common.Address, error) {
	code := append(common.FromHex(bin), args...)
	r, err := ch.send(ctx, "deploy "+what, nil, nil, code)
	if err != nil {
		return common.Address{}, err
	}
	return r.ContractAddress, nil
}

// send sends a transaction and waits for its successful receipt.
func (ch *chain) send(ctx context.Context, what string, to *common.Address, value *big.Int, data []byte) (*types.Receipt, error) {
	tx := map[string]any{"from": ch.from}
	if to != nil {
		tx["to"] = to
	}
	if value != nil {
		tx["value"] = (*hexutil.Big)(value)
	}
	if data != nil {
		tx["data"] = hexutil.Bytes(data)
	}
	var hash common.Hash
	if err := ch.c.CallContext(ctx, &hash, "eth_sendTransaction", tx); err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	for {
		var r *types.Receipt
		if err := ch.c.CallContext(ctx, &r, "eth_getTransactionReceipt", hash); err != nil {
			return nil, fmt.Errorf("%s: receipt: %w", what, err)
		}
		if r != nil {
			if r.Status != types.ReceiptStatusSuccessful {
				return nil, fmt.Errorf("%s: transaction %s reverted", what, hash)
			}
			return r, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%s: %w", what, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}
