# Conformance suite

Tests you point at a running HTTP server. They check that it behaves like bee's API: status codes, headers and bodies, including the details browsers depend on (CORS, `Origin` and `Host` checks, `nosniff`). The suite must pass against bee itself and against the envelope.

## Run

Start a node with the envelope (see [docs/run-and-test.md](../../docs/run-and-test.md)), then:

```sh
BEE_API_URL=http://127.0.0.1:1633 make test-conformance   # bee: must pass
BEE_API_URL=http://127.0.0.1:1733 make test-conformance   # envelope: must pass
```

Or let it start an isolated node for you (its own ports, so a node you already run is not disturbed):

```sh
make test-conformance-node TARGET=bee        # builds, starts a node, runs the suite against bee, stops it
make test-conformance-node TARGET=envelope   # the same against the envelope
```

With the envelope as its own process, next to a bee node that serves the chunk RPC (`BEE_BIN`, default `../bee/dist/bee`; run `make binary` in the bee repository first):

```sh
make test-conformance-node TARGET=envelope-split   # the suite against the envelope of the pair
make test-two-process                              # start and stop order, bee killed (also under load), and node errors as bee answers them
```

`make test-two-process` runs [test/twoprocess](../twoprocess), which starts its own pairs on free ports, without peers or a chain. CI doesn't run either of the two yet.

CI runs `bee` and `envelope`, with a postage batch (below), and both must pass. Node and chain logs are uploaded as an artifact when a run fails.

- **Served in-process:** the suite passes whether the envelope serves a route itself or forwards it to bee, so after the suite against the envelope (with `GETH`) the script checks the node log. Each route the envelope serves in-process (`/bytes`, `/bzz` reads and writes, `POST /feeds`, `GET /feeds`, `/chunks` and its stream, `POST /soc`, `/stamps` and `/batches` reads and writes, `POST /envelope`, `/tags`, `/stewardship`, `/pins`, `POST /pss/send`) must be in the envelope's access log (`"envelope api access"`) at least once; the envelope logs only the requests it serves itself. The run fails if one is missing. Some requests to those routes are still forwarded on purpose (variants the envelope leaves to bee), so bee's access log is not checked. But none of them may be stamped by bee: every route that stamps is served by the envelope, so the run also fails if bee's API logged `"api stamping with the node key"`, which it does once for each request it stamps with the node's key. The envelope also refuses to start on a node that lacks a bee seam it serves from (`Chunks`, `Overlay`, `Stabilized`, `Stamping`, `Uploads`, `Pinning`, `Stewardship`, `AccessControl`), instead of quietly forwarding those routes.

- **With a postage batch:** set `GETH` to a geth binary and the node gets a batch, so the tests that upload run too:

  ```sh
  go install github.com/ethereum/go-ethereum/cmd/geth@$(go list -m -f '{{.Version}}' github.com/ethereum/go-ethereum)
  GETH=$(go env GOPATH)/bin/geth make test-conformance-node TARGET=envelope
  ```

  The script starts a geth dev chain, and [devchain](devchain/main.go) deploys the real BZZ token and PostageStamp contract on it (the testnet bytecode bee's contract bindings ship, matching the ABI bee uses on a dev chain) and funds the node's address with ETH and BZZ; the dev chain's own account keeps BZZ and gets the price oracle role, so tests can act as someone else. A stub contract that answers every call with zeros stands in for staking. The node is a light node on a made-up network (id 4020) with a 1 s block time, like the chain. The upload batch comes from a postage snapshot that [gensnap](gensnap/main.go) writes for the node's own key: the node owns it, and with a price of 0 it never expires; it isn't on the contract, so only uploads use it. The script also sets `BEE_CHAIN_WRITES`, so the batch write tests buy, top up and dilute a batch for real on the dev chain, and `BEE_DEV_CHAIN_RPC`, `BEE_POSTAGE_ADDRESS` and `BEE_BZZ_TOKEN_ADDRESS`, so a test can top up the node's batch from another account and change the price. Nothing touches a real chain, funds or keys. It adds about two minutes: waiting for the chain to pass the snapshot's last block, for new batches to become usable (10 blocks), and for the node's chain listener to see each batch change. `make dev-node` starts the same node and chain without running the suite and keeps them up for manual tests (`docs/run-and-test.md`, section 7). Use the geth version bee uses, as above.

- **CORS:** the tests that use a listed origin need the node started with exactly one `--cors-allowed-origins` value and `BEE_CORS_ALLOWED_ORIGIN` set to it. `make test-conformance-node` does both, with `https://allowed.example` (change it with `CORS_ALLOWED_ORIGIN`). Without `BEE_CORS_ALLOWED_ORIGIN` those tests skip. The node must not list `*` or `https://other.example`.

- **Data tests:** set `BEE_BATCH_ID` to a usable postage batch of the node to also run the tests that upload (`data_test.go`). Uploads are deferred, so a node without peers works; on the envelope port the `/bytes` ones without ACT go through the envelope's in-process deferred path. Without it they skip. `make test-conformance-node` sets it when `GETH` is set.

  ```sh
  BEE_API_URL=http://127.0.0.1:1733 BEE_BATCH_ID=<batch id> make test-conformance
  ```
- **Direct uploads:** `TestStampedChunkUpload`, `TestBatchChunkUpload`, `TestSOCDirectUpload`, `TestBytesDirectUpload` and `TestStewardshipReupload` push without a tag, which needs a full node or a node with peers; on a light node without peers it skips, in CI too. The error cases of `stamped_chunk_test.go` and `bytes_direct_test.go` need neither.
- **Request timeout:** each request may take up to 3 minutes. On a node with peers, bee can search the network for a missing address for more than 90 s before it answers. Set `BEE_REQUEST_TIMEOUT` (a Go duration, e.g. `5m`) to change it.
- **Comparing speed:** on a node with peers, run bee and the envelope one after the other and the second is faster: bee caches retrieved chunks and remembers recent "not found" answers. Swap the order before reading anything into timings.
- **Without `BEE_API_URL`:** every test skips. `make test` doesn't run the suite at all, because it's behind the `conformance` build tag.
- **Vet and lint:** `make vet` and `make lint` include the suite, so CI catches compile errors in it.

## Coverage of bee's API

Which operations of bee's `openapi/Swarm.yaml` the suite sends requests to. Set `BEE_COVERAGE_FILE` and the suite appends every request it sends ("METHOD path") to that file. The `coverage` command then maps them onto the spec:

```sh
BEE_API_URL=http://127.0.0.1:1733 BEE_BATCH_ID=<batch> BEE_COVERAGE_FILE=/tmp/requests.txt make test-conformance
go run ./test/conformance/coverage -requests /tmp/requests.txt                       # all operations
go run ./test/conformance/coverage -requests /tmp/requests.txt -prefix /chunks,/soc   # only these routes
```

It reads the spec from `../bee/openapi/Swarm.yaml` by default (`-spec` to change it). An operation counts as covered when the suite reached it with any status, so covered means "requested", not "fully checked". Run it before moving an endpoint in-process: if the endpoint is uncovered, add tests first, passing against bee.

## Add tests

- **One file per area,** e.g. `cors_test.go` or `range_test.go`, so people can work in parallel.
- **Every file starts with the license header and `//go:build conformance`,** and uses `package conformance_test`.
- **Helpers** in `helpers_test.go`:
  - `target(t)` gives the base URL;
  - `do(t, base, request{...})` sends a request;
  - `wantHeader` checks a header.
- **Write expectations from what bee does,** not from what the envelope does today. Run the test against bee first: it must pass there. The envelope's deliberate differences from bee are listed in [docs/differences.md](../../docs/differences.md); a test for one of them can't pass on both ports, so it belongs in the unit tests.
- **Keep tests independent of node state.** Use addresses nobody stores, error paths, or data the test uploads itself (with `upload`, only in tests that call `batch(t)`).

## Current tests

| File | What it checks |
|---|---|
| `headers_test.go` | `X-Content-Type-Options: nosniff` on API routes, including `GET /chunks` |
| `host_test.go` | the `Host` header reaches bee: subdomain sites, and a same-origin POST without `Sec-Fetch-Site` |
| `gzip_test.go` | gzip on API routes when accepted; no gzip on GET for download routes |
| `errors_test.go` | status, content type and JSON body for invalid addresses, unknown routes and wrong methods; `GET /chunks` accepts a CID like a hex address |
| `cors_test.go` | CORS headers for the server's own origin and none for another origin, on `GET /chunks` and proxied routes |
| `cors_rules_test.go` | the exact `Access-Control-Allow-Headers` list; CORS headers for a listed origin; OPTIONS preflight (204, per-route `Access-Control-Allow-Methods`, `Max-Age`, `Allow` for an unlisted origin); 403 for cross-origin writes by `Sec-Fetch-Site` and `Origin`, and the cases that pass; WebSocket upgrades (`/pss/subscribe`, `/chunks/stream`) by `Origin` |
| `data_test.go` | needs `BEE_BATCH_ID`: directory `POST /bzz` with a multipart body giving the reference bee's own `TestDirs` expects (no ETag; files, index and error documents read back), and bee's answers to directory uploads it refuses (no body, no or another content type, not a tar, an empty directory, an index document with a slash); `/bytes` references equal bee's splitter (default redundancy) and downloads match, with `Swarm-Cache: false` too; `GET /chunks` of an upload, with `Swarm-Cache: false` too; `/bzz` file reference, 308 trailing-slash redirects (relative `Location`, query kept, any `Host`), website index/error documents; Range (206, `Content-Range`, 416, multipart); ACT: `GET /bytes` decrypts, `GET /chunks` answers 400 (ACT uploads are encrypted, so the decrypted reference is not a chunk address) |
| `act_test.go` | needs `BEE_BATCH_ID`: ACT on `/bytes`, ACT downloads on `/bzz` (`TestACTBzz`: a website uploaded with ACT reads back with the node's key: index and error documents and a file in a directory, `GET` and `HEAD`), and an ACT single-file `POST /bzz` (`TestACTBzzFile`: forced encryption, an 81-byte reference, also as ETag, and a history, reading back with the node's key). `TestACTBytes`: an upload not asking for encryption is encrypted (`Swarm-Encryption-Forced: true`, bee's `Access-Control-Expose-Headers`), with an 81-byte reference and a new history; a second, encrypted upload under that history keeps it; `GET` and `HEAD` with the node's key (`GET /addresses`) decrypt both versions, with the decrypted reference as ETag. `TestACTBytesErrors`, on a node without peers: an upload under an unknown history (500 `act upload failed`), a download with an unknown history (503, no peer to ask), with a timestamp before the history (404) and with a truncated reference (400 `invalid encrypted reference`) |
| `grantee_test.go` | needs `BEE_BATCH_ID`: `TestGrantee`: `POST /grantee` creates a list (201, `ref` and `historyref`), `GET /grantee` lists it, an ACT upload under its history reads back, `PATCH` adds and revokes (200) under a new history and the list shows it. `TestGranteeErrors`: a write without a body (400 `could not validate request`), a body that isn't JSON (500), bad keys (400), an unknown batch (404), revoking a key not in the list and adding only the publisher (400), invalid list references (400) and an unknown list (404) |
| `names_test.go` | needs `BEE_BATCH_ID`: a CID (manifest and feed codecs) in place of the hex reference on `GET` and `HEAD /bytes`, `GET /bzz` and `GET /chunks`: the content at the reference it holds, with that reference as the ETag on `/bytes` |
| `chunk_stream_test.go` | `TestChunkStream` needs `BEE_BATCH_ID` and a node that can push: a chunk uploaded on `/chunks/stream` with a connection batch (bee's protocol selected) reads back on the stream, cached and not. `TestChunkStreamRequests` needs `BEE_BATCH_ID`: a chunk the node stored reads back on the stream, cached and not, and bee's `STATUS_BAD_REQUEST` replies (short or zero address, other address, other batch, a stamp that isn't one) leave the stream open. `TestChunkStreamRefused`: bee's 400s for a request that isn't an upgrade and for a `Swarm-Tag`, its 404 for an unknown connection batch |
| `head_test.go` | `HEAD /chunks` (404 for an address the node doesn't hold, 400 for invalid ones; with `BEE_BATCH_ID`, 200 for an upload's root chunk); with `BEE_BATCH_ID`: `HEAD /bytes` and `HEAD /bzz` headers without a body (`Content-Length`, `Content-Type`, `Accept-Ranges`, `Etag`, `Content-Disposition`), and the 308 on `/bzz/<ref>` |
| `soc_test.go` | `/soc` errors (missing SOC, invalid owner, no batch, no `sig`; with `BEE_BATCH_ID`: signature of other data, short body); with `BEE_BATCH_ID`, a round trip: the reference is the SOC address, `GET /soc` returns the payload with `Swarm-Soc-Signature`, `Swarm-Only-Root-Chunk` returns the wrapped chunk, `GET /chunks` the SOC. Direct uploads (no tag, pin or deferred mode), which the envelope serves itself: an unknown batch, a signature of other data and a short body; with a node that can push, the same SOC twice and read back |
| `stamped_chunk_test.go` | `POST /chunks` with a stamp the client signed (`Swarm-Postage-Stamp`, from `POST /envelope/{address}`): bee's answers to an unknown batch (also with a bad body), malformed stamps, a stamp for another chunk and a short body; with `BEE_BATCH_ID` and a node that can push (full, or with peers; skips otherwise), a direct upload: 201, `reference`, headers, and the chunk reads back. The same with a batch ID (`Swarm-Postage-Batch-Id`, the node stamps): a direct upload twice (the second reuses the stamp index) and the answers to an unknown, short or non-hex batch ID |
| `stored_chunk_test.go` | needs `BEE_BATCH_ID`: `POST /chunks` with a tag (`POST /tags`), with the batch or a caller's stamp, and `POST /soc` deferred or pinned: 201, `reference`, `Swarm-Tag` (a new one for the SOC), the tag counts the chunk and keeps the SOC's address, the chunk reads back, the pinned SOC is listed in `/pins`. Per route, bee's answers to an unknown tag (also with an unknown batch), an unknown batch, a caller's stamp of an unknown batch or for another chunk; none of them leaves the chunk on the node. These uploads are stored, not pushed, so a node without peers takes them |
| `stewardship_test.go` | `GET /stewardship`: on a node without peers an unknown reference is not retrievable at any level, and, with `BEE_BATCH_ID`, neither is content the node holds only locally (the check asks the network only); errors: a level too high, `PUT` without a batch, a batch that isn't hex or is unknown, and, with `BEE_BATCH_ID`, content not found (500 `re-upload failed`). With a node that can push, `PUT` re-uploads an upload: 200 |
| `tags_test.go` | The tag API: `TestTags` (needs `BEE_BATCH_ID`): create (201, `Cache-Control`), a deferred upload counted in the tag, `PATCH` setting the address, listing (also `/v1`, `after`, `limit=0`), delete (204 twice), then 404. `TestTagsErrors`: bee's 404 for an unknown tag, 400 for IDs and query values it refuses, 413 for a body over 1024 bytes, 500 for a `PATCH` body that isn't a tag, 405 for `HEAD` |
| `stamp_sign_test.go` | `POST /envelope/{address}`: with `BEE_BATCH_ID`, the stamp's issuer is the node's Ethereum address (`GET /addresses`), the stamp is valid for the address and batch, signing the same address again keeps its index, gzip when accepted; without a batch, an unknown or short batch ID (404), a batch ID that's missing or not hex (400 "invalid header params"), an address that isn't hex and `/envelope/ping` (400 "invalid path params") |
| `batches_test.go` | `/batches`: with `BEE_BATCH_ID`, the batch is listed in `GET /batches` with exactly bee's fields and `GET /batches/{batch_id}` agrees; an unknown batch (404), malformed batch IDs (400) and a wrong method (405). The label update: with `BEE_BATCH_ID`, a new label answers 200 and shows in `GET /stamps/{batch_id}`, then the old one is put back (not parallel, since `TestStamps` reads the label); an unknown batch (404), bad bodies and blank labels (400), a short batch ID (400) |
| `stamps_chain_test.go` | Changes the node didn't make, with `BEE_DEV_CHAIN_RPC` (set by `make test-conformance-node` with `GETH`, with the contract addresses): the node buys a batch, another account tops it up (the batch's `amount` in `GET /stamps/{batch_id}` goes up), and a price change pays out its balance (the batch expires: 404 "issuer does not exist", and `GET /stamps` no longer lists it). Sets the price back to 0 at the end |
| `stamps_test.go` | Stamp reads: with `BEE_BATCH_ID`, the batch is listed in `GET /stamps` with exactly bee's fields, usable, `GET /stamps/{batch_id}` agrees, and the buckets route has one count per bucket; without a batch, an unknown batch (404), malformed batch IDs (400) and a wrong method (405). Needs a node whose postage sync is done |
| `stamps_write_test.go` | Batch writes that fail before any transaction is sent: a buy (also mutable, with gas headers) costing more BZZ than the node has (400 "out of funds"), a top up and a dilute of an unknown batch (500), and malformed paths and headers (400). Needs a node with a chain backend whose postage sync is done. With `BEE_CHAIN_WRITES` (set by `make test-conformance-node` with `GETH`): a real buy (201), then the batch shows in `GET /stamps/{batch_id}` with its label, depth and mutability once the node's listener sees it, a top up and a dilute (202), and the new depth shows |
| `pins_test.go` | needs `BEE_BATCH_ID`: `TestPins`: pin an upload (201, then 200 again), `GET /pins/{ref}`, the list and `GET /pins/check` (one chunk, none missing or invalid), unpin (200, then 404). `TestPinErrors`: invalid references (400) for each method and for `check`, and pinning content the node doesn't hold (500 `pin collection failed`) |
| `feeds_test.go` | needs `BEE_BATCH_ID`: `TestFeedManifestPost`: `POST /feeds` gives the reference bee's own test expects, with no `Swarm-Tag` and no ETag, and a feed manifest for a feed whose update wraps a website's manifest serves the site through `GET /bzz` with bee's feed headers; `TestFeedManifestPostErrors`: an unknown batch (404) and a body over 4104 bytes (413). `TestFeedLookup`: an owner's sequence feed updated through `POST /soc`: 404 before any update, then each update's payload with `Swarm-Feed-Index`, `Swarm-Feed-Index-Next`, `Swarm-Soc-Signature`, `ETag`, `Content-Type` and the exposed headers; `after` above the latest index (404). `TestFeedLookupErrors`: invalid owner or topic (400), a bad `after` (400), `at` ignored, a feed without updates (404). The envelope serves `GET /feeds` itself |
| `pss_gsoc_test.go` | `POST /pss/send`: with `BEE_BATCH_ID`, 201 on a node with peers; without peers, bee's 500 `pss send failed` at once (no waiting for peers, as uploads do); errors (400): no batch, a batch that isn't hex or is unknown, invalid targets (also longer than 3 bytes), an invalid `recipient`. `GET /gsoc/subscribe`: the WebSocket upgrade (101, also with SOC fields and cached wrapped chunk), and 400 for an invalid address, cache flag or header and unknown SOC fields. Delivery isn't tested: a node without peers can't route messages |
| `server_test.go` | `Content-Length` kept when the client doesn't accept gzip; a client that never finishes its headers is disconnected after about 3 s |
