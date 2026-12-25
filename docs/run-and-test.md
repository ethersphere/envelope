# Envelope: how to run it and how to test it

Checked against envelope `main` @ `15e4b4a` (2026-12-15), plus the deferred `POST /bytes` (2026-12-16), and bee `cli-embedding-poc` @ `504405b7b`.

## What the envelope is

`envelope` is a single program that **is bee plus extras**. It contains the whole bee node, compiled in, with the same commands and flags as the `bee` binary (`start`, `init`, `version`, …). On top of that it adds:

- **A second HTTP port**, the envelope API (`--envelope-api-addr`, default `127.0.0.1:1733`), next to bee's own API (`--api-addr`, default `127.0.0.1:1633`). Both run in the same process and listen on loopback only by default. The envelope forwards bee's whole API, including wallet, stake and withdraw, so expose it to the network (`0.0.0.0:1733`) only on purpose.
- **The whole bee API on that second port.** Every request is forwarded to bee's API unchanged, WebSockets included. A client such as bee-js can point at the envelope port instead of bee's and see no difference.
- **The port opens before the node is built**, as bee's does, so it answers while the node starts (funding the chequebook, syncing postage): until the node is up, every request goes to bee, which gives its startup answers, such as `/addresses` for the address to fund. Once the node is up, the endpoints below are served by the envelope.
- **Endpoints served by the envelope itself** instead of bee's HTTP API. Today:
  - `GET /chunks/{address}` for a hex address, or an ENS name or a CID that resolves to one, which goes straight into the node through bee's `node.Chunks`. Names that don't resolve, invalid addresses, `HEAD`, ACT and `Swarm-Cache` still go to bee;
  - `GET` and `HEAD /bytes/{address}` for a hex reference (32 bytes, or 64 when encrypted), or an ENS name or a CID that resolves to one, joined with bee's joiner (`pkg/file/joiner`) over `node.Chunks` (`Get`), with bee's headers, Range and conditional requests, and its download headers (`Swarm-Cache: true`, `Swarm-Redundancy-Level`, `-Strategy`, `-Fallback-Mode`, `Swarm-Chunk-Retrieval-Timeout`, `Swarm-Lookahead-Buffer-Size`). Chunks recovered from parity are not put in the node's cache, as the RPC service can't cache a chunk yet (`CacheChunk`, migration step 2a). With ACT headers (`Swarm-Act-Publisher` and `Swarm-Act-History-Address`, and `Swarm-Act-Timestamp`) the reference is decrypted first with bee's access control, shared by the node (`node.AccessControl`, the controller bee's API uses, with the node's key), reading the history over `node.Chunks`, with bee's statuses and messages; the ETag is the decrypted reference, as in bee. Names and CIDs are resolved as bee resolves them, with bee's resolver built from the same `--resolver-options` (an ENS client per endpoint, and bee's CID resolver, which needs none); the node doesn't hand its resolver to programs, so the envelope keeps its own, with its own ENS connections. A name is resolved only once the rest of the request is checked. Names that don't resolve (bee then tries again and answers with its own error), malformed or empty references, `Swarm-Cache: false` (the node's `Get` always caches, as the SWIP leaves caching control for later) and download headers bee would refuse still go to bee;
  - `GET` and `HEAD /bzz/{address}/{path}` for the same references: the manifest is read with bee's `pkg/manifest` and served as bee's `serveReference` does, also over `Get`: a feed manifest followed to its latest update (bee's feed lookup and v1/v2 resolution, with `Swarm-Feed-Index` and `Swarm-Feed-Resolved-Version`), the index document, a directory's 308 redirect and index, the error document, and the entry joined as for `/bytes` with its file name and content type. `/bzz/{address}` without a trailing slash gets bee's 308 to the URL with one. With ACT headers the reference is decrypted first, as for `/bytes`, and the manifest at the decrypted reference is served; bee doesn't check on `/bzz` that it isn't all zeros, so such a reference is no manifest (404). What goes to bee is as for `/bytes`, `Swarm-Cache: false` included. One deliberate difference: where bee's feed resolution returns no chunk and no error (a v2-only payload whose wrapped chunk is missing) and bee then fails the request with a panic, the envelope answers bee's 404 for a missing wrapped chunk;
  - `POST /bytes` with a batch ID, direct or deferred, pinned or not. A direct upload (`Swarm-Deferred-Upload: false`, no pin): the body is split with bee's pipeline (`pkg/file/pipeline/builder`), with `Swarm-Encrypt` and `Swarm-Redundancy-Level` (default MEDIUM, as bee), each chunk is stamped with the node's stamping state and pushed through `node.Chunks` (`Put`), up to 128 at a time as bee's pusher, and the answer comes when every push is over. Bee's statuses and messages are kept: 404/422 for an unknown or unusable batch, 402 for a full bucket, 500 `could not sync chunk` when the network didn't take a chunk. One difference: a batch that becomes unusable or is gone between the stamping and the push gets 422, where bee reports a failed sync or nothing. A deferred upload (`Swarm-Deferred-Upload: true`, or no header, as bee and bee-js by default) or a pinned one goes through bee's upload store, which bee shares with the envelope (`node.Uploads`, the same `storer.DB` bee's API uses): the tag from `Swarm-Tag` is used, or a new one is made when it is absent or 0 (404 `tag not found` for an unknown tag, checked before the batch, as bee), each chunk is stamped the same way and stored in the tag's session, and bee's pusher pushes it later; the reference is saved on the tag and `Swarm-Tag` is in the answer. A pinned upload is pinned, and a failed upload removes what it stored. With `Swarm-Act: true` the reference is encrypted for the node's key with `node.AccessControl` under a new history, or under `Swarm-Act-History-Address`; the content is always encrypted (`Swarm-Encryption-Forced: true` when the request didn't ask), the history and access control trie are stamped and pushed or stored with the upload's chunks, and the answer carries the encrypted reference and `Swarm-Act-History-Address`, as bee. As in bee, a deferred ACT upload's tag names the access control trie, not the data (bee's upload session ends at the trie's `Done`). One difference: a failed ACT encryption drops what the upload stored, where bee leaves its upload session open. Headers bee would refuse still go to bee;
  - `POST /bzz` with a batch ID for a single file or a directory, direct or deferred, pinned or not, as `POST /bytes`. A single file (no `Swarm-Collection: true`, no multipart body): the file is split and stamped the same way, its content type detected from its first 512 bytes when the request has none, then a manifest made with bee's `pkg/manifest` names it (the `name` query parameter, or its reference) as the index document, and is stored the same way. The answer is bee's: the reference, also as ETag, and `Swarm-Tag` for a stored upload. With `Swarm-Act: true` the manifest's reference is encrypted as for `POST /bytes` (encryption forced, history and trie stored or pushed with the upload), and a failed encryption drops the upload, as bee drops it. A directory (`Swarm-Collection: true`, or a `multipart/form-data` body) is read as bee's `dirUploadHandler` reads it, from a tar archive (regular files only, with the content type of their extension) or a multipart body (each part at its file or form name, with its own content type): each file is split and stamped and named in one manifest under its path, with the index and error documents of `Swarm-Index-Document` and `Swarm-Error-Document`; the answer has no ETag, as bee's. Bee's 400s for no body, no or another content type, an empty directory, a bad tar header and a path longer than a manifest path, and its 500 for a body it can't read, are kept; where bee leaves the upload session of a directory without a content type open, the envelope ends it (it holds nothing). With `Swarm-Act: true` the manifest's reference is encrypted as for a single file. Names bee refuses for a single file (a leading slash, longer than a manifest path) and headers bee would refuse still go to bee;
  - `POST /feeds/{owner}/{topic}` with a batch ID: the manifest of the owner's sequence feed of the topic (owner, topic and type in its root metadata, as bee writes them) is made with bee's `pkg/manifest`, stamped and pushed or stored as for `POST /bytes`, direct or deferred, pinned or not; a stored upload always gets a new tag, which the answer doesn't name, and the answer has no ETag, as bee's. Bee reads no `Swarm-Tag` or `Swarm-Encrypt` here, and neither does the envelope. With `Swarm-Act: true` the manifest is encrypted (`Swarm-Encryption-Forced`, as bee: its address follows from the owner and topic) and its reference encrypted as for `POST /bytes`; one difference: a failed encryption drops what the upload stored, where bee leaves its upload session open. Owners and topics bee would read differently or refuse, headers bee would refuse and bodies declared over 4104 bytes (bee's 413) still go to bee;
  - `GET /feeds/{owner}/{topic}`: the owner's sequence feed of the topic is looked up through `node.Chunks` (`Get`), the update is resolved as bee resolves v1 and v2 payloads, and the wrapped payload is joined as for `/bytes` (the wrapped root is the chunk the update already holds). `after` starts the lookup from that index; `index` returns that update and omits `Swarm-Feed-Index-Next`; `index` wins when both are given. `Swarm-Only-Root-Chunk: true` returns the wrapped chunk with its span. Bee's statuses, messages and headers are kept (`Swarm-Feed-Index`, `Swarm-Feed-Index-Next`, `Swarm-Soc-Signature`, `Swarm-Feed-Resolved-Version`). Query `at` is ignored, as bee ignores it. `HEAD` (bee's 405), owners and topics bee would read differently or refuse, query values and headers bee would refuse, and `Swarm-Cache: false` still go to bee;
  - `GET /chunks/stream`, the websocket chunk stream, in bee's protocol (`bee-chunk-stream-v1`, the messages of bee's `pkg/api/pb`): downloads from the node's netstore through its RPC service, uploads stamped with the node's stamping state (the connection's batch or the request's) or with the client's stamp (checked against the batch as bee checks it) and pushed directly through the RPC service, with bee's statuses and messages, queues, worker pools, frame limit, keepalives and close frames; the handshake checks a connection batch as bee does (422, 404, 500), and the envelope stopping ends a stream with bee's `node shutting down`. The node's retrieval always caches what it fetches, so a stream that skips the cache by default (`Swarm-Cache: false`, `cache=false`) goes to bee, and on a stream the envelope serves, a download with `CACHE_DISABLE` goes to bee on a stream of its own, opened on the first and relayed as it comes (if bee can't be reached, the request gets bee's `read chunk failed`, and the next tries again). A handshake bee refuses (no upgrade, a `Swarm-Tag`, a malformed header) still goes to bee;
  - `POST /chunks` with either a stamp the client signed (`Swarm-Postage-Stamp`) or a batch ID (`Swarm-Postage-Batch-Id`), pushed through `node.Chunks` (`Put`, per the Chunk RPC SWIP). With a batch ID the envelope stamps the chunk itself, with the node's stamping state (`node.Stamping`: the same issuers and stamp store bee uses, so bucket counters are kept once). The node's `Put` checks the stamp before it pushes: the batch must exist and be usable as bee judges it (at least 10 blocks old, not expired), with the right owner, signature, bucket and index; otherwise nothing is pushed (`INVALID`). The envelope then answers as bee does for the same batch: 422 "batch not usable yet or does not exist" for a batch too new or expired, 400 "invalid batch id" for an unknown one. A batch that goes between the check and the push also gets 400, where bee's own `POST /chunks` answers 201 for a chunk it never pushed. A push that only gets receipts from nodes outside the chunk's neighborhood fails after bee's retries with 500 "could not sync chunk". With a tag above 0 (`Swarm-Tag`; tag 0 is direct, as in bee) the chunk goes into the node's upload store under that tag instead, the same way as a deferred `POST /bytes` below, and bee's pusher pushes it later; the answer names the tag. As in bee, a caller's stamp there is checked only for its batch (400 "invalid batch id" when the node doesn't know it) and its signer (400 "stamp signature is invalid"), and the tag before the batch (404 "tag not found"). Both headers at once, tags that don't parse and bodies that aren't a chunk still go to bee;
  - `GET /soc/{owner}/{id}`: the SOC is read through `node.Chunks` (`Get`), unwrapped with bee's `pkg/soc`, and the wrapped payload is joined as for `/bytes` (the wrapped root is the chunk the SOC already holds, not a chunk stored at its own address). `Swarm-Only-Root-Chunk: true` returns that wrapped chunk with its span. Bee's statuses, messages and headers are kept, including 404 for any failure to retrieve the SOC and `Swarm-Soc-Signature`. `HEAD` (bee's 405), malformed owner or id, and `Swarm-Only-Root-Chunk` that is not a bool still go to bee; unless only the root is asked for, so do download headers bee would refuse and `Swarm-Cache: false`;
  - `POST /soc/{owner}/{id}` with a caller's stamp or a batch ID and a validly signed SOC, the same way: a direct upload is pushed; a deferred one (`Swarm-Deferred-Upload: true`, or, without that header, a tag above 0, as in bee) or a pinned one goes into the upload store under its tag or a new one, which keeps the SOC's address, and is pinned when asked. Everything else, including every malformed request, still goes to bee;
  - `GET /stamps`, `GET /stamps/{batch_id}` and `GET /stamps/{batch_id}/buckets`, and the label update `PATCH /stamps/{batch_id}`, from `node.Stamping` (the node's issuers and batch store), with bee's 403 without a chain and 503 while the postage sync runs. A new label is saved in the issuers bee uses too, so both ports show it;
  - `GET /batches` and `GET /batches/{batch_id}`: every batch in the node's batch store, not only the node's own, with no chain or sync check, as in bee. On these routes and the ones above, other methods, `HEAD` and malformed batch IDs still go to bee;
  - the batch writes `POST /stamps/{amount}/{depth}` (buy), `PATCH /stamps/topup/{batch_id}/{amount}` and `PATCH /stamps/dilute/{batch_id}/{depth}`, sent with the node's own postage contract client (`node.Stamping.Contract.Client`, the one bee's API uses) through the node's transaction service, so the node's key pays and nonces never collide with bee's own transactions. A bought batch goes into the node's issuers, where the uploads and the stamp reads find it. Gas headers (`Gas-Price`, `Gas-Limit`, `Fee-Priority`) and bee's 403/429/503 answers and error statuses are kept. The node has one lock for batch writes, shared by both ports (`node.Stamping.Contract.Writes`): while a buy, top up or dilute runs through either port, a second one through either answers 429, as on bee alone. Two at once could fail on chain, since each sends an ERC-20 `approve` that replaces the other's allowance. Requests bee would refuse while reading the path or headers, and every request on a node without a chain, still go to bee;
  - `GET /stewardship/{address}` and `PUT /stewardship/{address}` for a hex reference (32 bytes, or 64 when encrypted), or an ENS name or a CID that resolves to one, as for `/bytes`. GET answers with the node's own retrievability check (`node.Stewardship`, bee's steward), which retrieves every chunk from the network only, never from the local store, which `Get` would read first. PUT with a batch ID re-uploads the content as bee's steward does: it walks the reference with bee's traversal (files, manifests and what they reference) over `node.Chunks`, stamps every chunk with the node's stamping state and pushes it with `Put`, up to 128 at a time, re-creating the dispersed replicas of every root (default level MEDIUM, as bee), and answers when every push is over. Bee's statuses and messages are kept (404/422 for an unknown or unusable batch, 500 `re-upload failed`). Two differences: the batch's counters are saved after a failed re-upload too, where bee saves them only after one that went through; and the chunks it re-uploads are kept in the node's cache, which bee reads them without, as the node's `Get` always caches. Other methods, names that don't resolve and headers bee would refuse still go to bee;
  - the tag API: `POST` and `GET /tags` (`after`, `offset`, `limit`, as bee) and `GET`, `DELETE` and `PATCH /tags/{id}`, over the node's upload store (`node.Uploads`), where the tags are kept as bee keeps them: the envelope's deferred uploads count chunks in them and the node's pusher updates their sync counts. Bee's statuses, messages, `Cache-Control` and JSON are kept. `HEAD`, IDs and query values bee refuses (400) and bodies over 1024 bytes (413) still go to bee;
  - the pin API: `POST`, `GET` and `DELETE /pins/{reference}`, `GET /pins` and `GET /pins/check`, for a hex reference (32 bytes, or 64 when encrypted), over the node's pin store (`node.Pinning`). `POST` walks the content as bee does, reading each chunk through the node's `Get` (local store first, then the network), and puts them in a pin collection; it is dropped if a chunk can't be read (404 if not found, 500 otherwise). The check streams one JSON line per pin, and one check of every pin runs at a time (429); the envelope keeps its own guard, so a check through bee's port can run beside one through the envelope's. Bee's statuses, messages and JSON are kept. `HEAD`, references and redundancy levels bee would refuse, and references of other lengths, go to bee.
  - `POST /pss/send/{topic}/{targets}` with a batch ID, as bee's `pss.Send`: the message is wrapped in a trojan chunk with bee's `pss.Wrap` (to the recipient, or the topic's key), stamped with the node's stamping state and pushed through the node's `Put`. Bee pushes it with push sync itself, which fails at once where `Put` would wait, so the envelope keeps bee's answers: without peers `Put` does not wait for them (500), during the node's startup warmup (`node.Stabilized`) the send fails before the push (500), and a receipt from the node itself (`node.Overlay`: no peer is closer) is a 500, as bee's push sync answers want-self. Bee's 400s for a batch with no usable issuer and 402 for a full bucket are kept. One difference: bee fails a send whose push gets a shallow receipt; the node's `Put` pushes again first, so the envelope's send may succeed. Requests bee would refuse, batch IDs of other lengths, paths with escapes and bodies over 4096 bytes go to bee.
  - the ACT grantee list: `POST /grantee` and `PATCH /grantee/{address}` with a batch ID create and update the node's grantee list with `node.AccessControl` (bee's controller, with the node's key), in bee's order: the tag (deferred or pinned writes, the default), the body (`grantees`, or `add` and `revoke`, as hex public keys), the batch, the update. The grantee list, history and access control trie are stamped with the node's stamping state and pushed or stored under the tag as `POST /bytes` does; the answer is bee's `ref` and `historyref` (201 for POST, 200 for PATCH), with bee's statuses and messages. As in bee, a deferred write's tag names the access control trie. One difference: a failed update drops what the write stored, where bee leaves its upload session open. `GET /grantee/{address}` decrypts the list with the node's key and lists the grantees. The list reference is hex, or an ENS name or a CID that resolves to one, as for `/bytes`. Writes without a body, names that don't resolve, headers bee would refuse (a `PATCH` without `Swarm-Act-History-Address` too) and `Swarm-Cache: false` go to bee;
  - `POST /envelope/{address}` with a batch ID (`Swarm-Postage-Batch-Id`): signs a stamp for the address with the node's batch and key, from the same stamping state, and returns it (`issuer`, `index`, `timestamp`, `signature`, bee's 201) for the client to attach to an upload. Bee's 404/422/402/500 answers are kept. A request whose address or batch ID isn't 32 bytes of hex still goes to bee;
  - `GET /envelope/ping`. Other methods on that path go to bee.
  - `GET /metrics`: bee's metrics (read from bee's `/metrics` at each scrape) and the envelope's own (`envelope_*`) together, so one Prometheus scrape of the process gets both. When bee's metrics can't be read, the scrape fails (500). Other methods, and `/v1/metrics` (bee serves `/metrics` only at its path), go to bee.

  Where the envelope answers differently from bee on purpose is listed in [differences.md](differences.md).

  Bee serves each route at `/x` and at `/v1/x`; the envelope serves the routes above at both too, `GET`/`HEAD /bytes/{address}` and `/bzz/{address}/{path}` included. A request whose Host is `<anything>.swarm.localhost` goes to bee whatever its path, as bee serves such a host as a website before any other route. A `/v1` request the envelope leaves to bee reaches bee with its `/v1` path. Failures on these routes are logged at error level where bee logs them, under the `envelope` logger.
- **The node's stamping state, opened by the envelope.** Bee opens its stamper store and stamp issuers through the envelope (`internal/stamping`, passed to bee with `cmd.WithOpenStamping`) instead of itself. Same directory (`<data-dir>/stamperstore`) and format as bee's, so a data dir moves between the envelope and plain bee both ways. Every bee route that stamps is served by the envelope; bee's own handlers stamp with this same state only for requests the proxy still sends them (a stream that skips the cache by default, for one), and the conformance run checks that none of its requests do. The node log says `"envelope opened the stamping state"` at start. On shutdown, bee first stops the envelope's API (`cmd.WithPreNodeShutdown`), and only then saves and closes the stamping state. The envelope waits up to 5 seconds for the requests it is serving, then refuses every new stamp (it waits for any stamp being issued first), closes the connections still open, and waits up to 5 seconds more for their handlers. So no stamp is issued after the bucket counts are saved, however long a request runs; an upload cut this way fails.
- **One extra command,** `envelope-info`.

The idea: clients move to the envelope port now, and endpoints then move from "forwarded to bee" to "served by the envelope" one at a time, without clients noticing.

## 1. Get the code

The envelope's `go.mod` has `replace github.com/ethersphere/bee/v2 => ../bee`, so bee must sit next to the envelope, at the commit in the envelope's `BEE_COMMIT` file (on the `cli-embedding-poc` branch). Run the commands below from the folder that holds both clones.

```sh
git clone https://github.com/ethersphere/envelope.git
git clone -b cli-embedding-poc https://github.com/ethersphere/bee.git
git -C bee checkout "$(cat envelope/BEE_COMMIT)"
# later: git -C envelope pull && git -C bee fetch && git -C bee checkout "$(cat envelope/BEE_COMMIT)"
```

Bee's `master` doesn't have the hooks or `node.Chunks`, so the envelope doesn't build against it.

## 2. Build

```sh
cd envelope
GOWORK=off make binary
```

This compiles the envelope together with bee (from `../bee`) into one executable, `dist/envelope`. `GOWORK=off` tells Go to ignore any `go.work` file in a parent folder, which would otherwise break the build.

Check the result:

```sh
./dist/envelope version         # bee's version + the bee commit inside, e.g. 2.8.4-rc3-b672fb870
./dist/envelope envelope-info   # the envelope commit, then "bee: <version> (embedded in-process as a Go module)"
./dist/envelope --help          # bee's commands, plus envelope-info
./dist/envelope start --help    # bee's start flags, plus --envelope-api-addr
cd ..
```

If `envelope-info` prints those two lines, you're running the envelope, not plain bee.

## 3. Unit tests and checks

```sh
# envelope
cd envelope
GOWORK=off make test                       # or: make test-race
GOWORK=off make vet lint                   # lint: 0 issues expected
GOWORK=off make build-cross                # compiles for every release platform
GOWORK=off make test-conformance-node TARGET=envelope   # starts a node, runs the conformance suite
# with GETH set, it also checks that the envelope served its in-process routes itself

# bee: the RPC service and the hooks the envelope uses
cd ../bee
go test ./pkg/node/ -run 'TestChunks|TestOpenStamping'
go test ./cmd/bee/cmd/          # the hooks: post-start, pre-shutdown, the stamping opener
cd ..
```

`internal/envapi/beecopy_test.go` checks the envelope's copies of bee against bee's source at `BEE_COMMIT`, so a bee bump that changes one fails `make test`:

| Test | Checks |
|---|---|
| `TestAnswersAreBees` | Every status and message an envelope handler answers with is one bee's `pkg/api` answers with. The three the envelope answers alone are listed with a reason; an entry bee starts answering, or the envelope stops, fails too. It checks messages, not routes: bee changing the status of a message on one route while another route keeps it is caught only by `TestBeeFuncsUnchanged` |
| `TestValuesAreBees` | The PSS and tag body limits, the `GET /tags` default limit, the pin traversal concurrency, bee's API idle timeout (the proxy keeps its connections below it) and the CORS header list |
| `TestBeeFuncsUnchanged` | A fingerprint of each bee handler the envelope copies or mirrors (57, comments aside). When one fails, port bee's change to the envelope code it names, then pin the fingerprint it prints. Functions those handlers call are not covered |
| `TestCopiedPackagesUnchanged` | Every envelope copy of a bee package (`pkg/jsonhttp`, `file`, `manifest`, `feeds`, `replicas`, `traversal`, the trojan files of `pss`, `bigint`, `resolver`, `log/httpaccess`, `encryption/store`, `encryption/elgamal`) is bee's, comments, the copy note and import grouping aside. A file bee adds or removes fails too. `pkg/file/splitter` and `pkg/file/addresses` are not copied |
| `TestCopiedHeaderConstantsUnchanged` | Every header-name constant in bee's `pkg/api` is in `internal/envapi/headers.go` with the same value |

What the bee tests check for the envelope, besides `Get`/`Put` themselves:

| Bee test | Checks |
|---|---|
| `TestChunksEndToEnd` (`pkg/node`) | The SWIP's test case 1 through bee's real upload and download path: two nodes with bee's storer, pusher, pushsync, retrieval and stamp check, connected in memory (`streamtest`; topology, accounting and pricing are bee's mocks). A CAC and a SOC are put with a receipt signed by the peer that stored them, or by the node itself when it has no peers, and `Get` returns them unchanged, keeping a chunk fetched from a peer in the node's cache |
| `TestChunksPutBatchUsable` (`pkg/node`) | `Put` refuses a batch under 10 blocks old, one starting after the chain head, and an expired one (value at or below the total payout) with `INVALID` and pushes nothing; a batch 10 blocks old is pushed |
| `TestChunksPutPushErrors`, case "batch gone before the push" (`pkg/node`) | A batch that goes between the check and the push gives `INVALID`, not `INTERNAL` |
| `TestChunksPutReceiptOutsideRadius` (`pkg/node`) | With bee's real storer and pusher: receipts only from outside the chunk's neighborhood fail with `UNAVAILABLE` (`ErrCouldNotSync`) after bee's retries; a later receipt from inside it succeeds |
| `TestOpenStamping`, `TestOpenStampingClosesStoreOnError` (`pkg/node`), `TestWithOpenStamping`, `TestWithOpenStampingError` (`cmd/bee/cmd`) | The stamping opener: the envelope's state is the one bee uses; a store that can't be read is closed; a failing opener stops the start |

The conformance suite and how to run it with a postage batch (so uploads are tested too): [test/conformance/README.md](../test/conformance/README.md).

What the envelope tests cover:

| Test | Checks |
|---|---|
| `TestRequestsForwardedToBee` | Many bee routes (`/chunks`, `/health`, `/bytes`, `/bzz`, `/v1/…`, pins, stamps, feeds, `POST /metrics`) reach a fake bee unchanged, and its response comes back unchanged |
| `TestRequestMetrics` | The envelope's own routes are counted by route pattern, method and status code, `/v1` under the same route; requests forwarded to bee are not |
| `TestNodeCallMetrics` | Chunk gets and puts to the node are counted by operation, transport and result, and as in flight while they run; a call the caller gave up on is `canceled` |
| `TestMetricsRoute` | `GET /metrics` serves bee's metrics with the envelope's and does not count itself; other methods and `/v1/metrics` (bee has none) go to bee; a 500 when bee's metrics fail |
| `TestUpgradeForwardedToBee` | A WebSocket-style upgrade passes through, and data flows both ways |
| `TestChunkWritePassthrough`, `TestChunksBeeUnavailable` | `POST /chunks` headers and body; 502 when bee's API is down |
| `TestChunkStreamPutGet`, `TestChunkStreamStamps`, `TestChunkStreamRequestErrors`, `TestChunkStreamTooNewBatch`, `TestChunkStreamHandshake`, `TestChunkStreamRouting`, `TestChunkStreamProtocolErrors`, `TestChunkStreamTooLarge`, `TestChunkStreamRelay`, `TestChunkStreamRelayRefused`, `TestChunkStreamShutdown` | In-process `/chunks/stream`: bee's subprotocol selected; uploads stamped with the connection's or the request's batch (a stamp valid for the chunk) or with the client's stamp (pushed as it came), read back; bee's reply per refused request and per failed download or push, the stream carrying on; bee's handshake answers for a connection batch (404, 422, 500) and another origin (403); which handshakes go to bee (no upgrade, HEAD, no node, malformed headers, a tag, the cache off by default); bee's close frames for a text message, a message that isn't a request, one without a body and one over the frame limit; a `CACHE_DISABLE` download relayed to bee on one stream of bee's protocol, and bee's `read chunk failed` when bee doesn't select it; `node shutting down` when the envelope stops, also for a stream opened after |
| `TestChunkGetDirect`, `TestChunkGetNames` | In-process `GET /chunks/{address}`: found, not found, no peers, bad address; an ENS name or a CID reads the chunk it resolves to |
| `TestBzzGetDirect`, `TestBzzGetNotFound`, `TestBzzGetFeed`, `TestBzzGetProxied`, `TestBytesGetV1` | In-process `GET`/`HEAD /bzz`: index document, files, a directory's redirect and index, the error document, bee's Content-Type, Content-Disposition (quotes escaped) and nosniff (left out for an empty type), HEAD, Range, `/v1`; bee's 404 messages; a site behind a feed manifest with bee's feed headers and no ETag, and a feed without updates; what goes to bee, `<cid>.swarm.localhost` hosts on `/bzz`, `/bytes` and `/chunks` included; `/v1/bytes` in-process |
| `TestBytesGetNames`, `TestBzzGetNames`, `TestChunkGetNames`, `TestGranteeNames`, `TestNamesProxied`, `TestNewResolver` | `GET`/`HEAD /bytes`, `GET /bzz`, `GET /chunks` and `GET`/`PATCH /grantee` by ENS name (encrypted references and `/v1` too) and by CID (manifest and feed codecs, through bee's own resolver) served in-process at the resolved reference, which is the ETag on `/bytes`; names that don't resolve, CIDs of other codecs, ENS names without an endpoint and any name without a resolver go to bee; a request bee would refuse for its headers goes to bee without a lookup; the resolver built from `--resolver-options` resolves CIDs without an endpoint and refuses what bee refuses |
| `TestBytesGetDirect`, `TestBytesGetRecovers`, `TestBytesGetRange`, `TestBytesGetErrors`, `TestBytesGetCache`, `TestBytesGetProxied`, `TestBytesGetHeadersAccepted` | In-process `GET`/`HEAD /bytes/{address}`: files of one chunk, one and two levels, encrypted and erasure-coded, with bee's headers; a lost data chunk recovered from parity; Range and `If-None-Match`; bee's status per failure; `Swarm-Cache: true` kept in-process; what goes to bee (`Swarm-Cache: false` too); valid download headers kept in-process |
| `TestBytesPostInProcess`, `TestBytesPostV1`, `TestBytesPostRouting`, `TestBytesPostErrors`, `TestBytesPostWaitsForPushes`, `TestBytesPostSavesIssuer` | In-process direct `POST /bytes`: one byte to two levels, encrypted or not, redundancy levels none, MEDIUM (default) and PARANOID; the reference and chunks bee's pipeline gives, a valid stamp with its own bucket slot on every chunk, and the data joins back; what goes to bee; bee's status and message per failure; the answer waits for every push, at most 128 at once; the batch's counters saved, also after a failed push |
| `TestBytesPostStored`, `TestBytesPostStoredErrors`, `TestBytesPostStoredRouting` | In-process deferred and pinned `POST /bytes` against a real in-memory bee upload store: deferred by default and when asked, pinned direct and deferred, encrypted, redundancy none, tag 0 and an existing tag; the reference bee's pipeline gives, the chunks in the store, the tag's split count and root, the pin, `Swarm-Tag`, the data joins back, the batch's counters saved; an unknown tag (404, before the batch), unknown, too new and overissued batches, and a failed upload leaving no chunks; which headers stay in-process |
| `TestBzzPostFileMatchesBee`, `TestBzzPostFileDirect`, `TestBzzPostFileSniffsContentType`, `TestBzzPostV1`, `TestBzzPostRouting`, `TestBzzPostFileErrors`, `TestBzzPostSavesIssuer`, `TestBzzPostFileACT`, `TestBzzPostFileACTStored` | In-process single-file `POST /bzz`: the references bee's own tests expect, direct and stored, a sniffed content type, `/v1`; what goes to bee (directories, names bee refuses, ACT without access control); bee's status per failure; the batch's counters saved. ACT: forced encryption and its header, an 81-byte reference, also as ETag, a new history kept by a later upload, both reading back through an ACT `GET /bzz`; a deferred ACT upload in the upload store under its tag, and one under an unknown history (500) cleaned up |
| `TestBzzPostDirMatchesBee`, `TestBzzPostDirSkips`, `TestBzzPostDirErrors`, `TestBzzPostDirACT`, `TestBzzPostDirRouting` | In-process directory `POST /bzz`: the references bee's own `TestDirs` expects, as tar and multipart bodies (index and error documents, nested files, `./` paths, encrypted), no ETag, every file reading back with bee's content type, a directory's index and the error document; links, directories and `.` left out of a tar; bee's status per failure (no body, not a tar, a bad tar header, no or another content type, an empty directory, a path too long, an index document with a slash, an unknown tag or batch, a full bucket, failed pushes), a failed stored upload cleaned up; ACT: forced encryption, an 81-byte reference under a new history, reading back through an ACT `GET /bzz`; tar and multipart bodies served in-process, the name ignored, a malformed `Swarm-Collection` to bee |
| `TestFeedPostMatchesBee`, `TestFeedPostReadsAsFeed`, `TestFeedPostACT`, `TestFeedPostErrors`, `TestFeedPostRouting` | In-process `POST /feeds`: the reference bee's own `TestFeed_Post` expects, deferred, by default, direct, pinned and under `/v1`, with no `Swarm-Tag` and no ETag; the owner, topic and `Sequence` in the manifest, which `GET /bzz` reads as a feed without updates; ACT: an encrypted manifest under a new history with bee's exposed headers, an unknown history (500) cleaned up; bee's status per failure; owners, topics and headers that go to bee, `Swarm-Tag` and `Swarm-Encrypt` left unread, and a body over 4104 bytes to bee |
| `TestFeedGetInProcess`, `TestFeedGetAfterAndIndex`, `TestFeedGetOnlyRootChunk`, `TestFeedGetJoinsWrappedTree`, `TestFeedGetRange`, `TestFeedGetErrors`, `TestFeedGetProxied` | In-process `GET /feeds`: the latest update's payload with bee's feed headers and the wrapped address as ETag; `after` and `index`; `Swarm-Only-Root-Chunk` returns the wrapped chunk with its span; a wrapped multi-chunk tree is joined from the root the update holds; Range; bee's 404/503/500 for a missing update, a failed lookup, no peers and an update that is not a SOC; what goes to bee (`HEAD`, bad path, query or headers, `Swarm-Cache: false`, no node); a malformed `at` ignored, as bee ignores it |
| `TestChunkPostInProcess`, `TestChunkPostFallsBackToBee`, `TestChunkPostErrors`, `TestChunkPostGzip`, `TestChunkPostCrossOrigin` | In-process `POST /chunks`: CAC and SOC pushed with the caller's stamp and bee's 201 response; what goes to bee instead (with its whole body); bee's status and message per failure; gzip; cross-origin rejection and CORS headers |
| `TestChunkPostStampedByEnvelope`, `TestChunkPostSOCStampedByEnvelope`, `TestChunkPostStampErrors`, `TestChunkPostBatchFull`, `TestChunkPostBatchFallsBackToBee` | `POST /chunks` with a batch ID, stamped by the envelope with bee's stamping code: a valid stamp of the batch, the same index when a CAC or SOC is uploaded again; bee's status and message for an unknown, too new or off-chain batch and a full bucket; what still goes to bee |
| `TestSOCGetInProcess`, `TestSOCGetOnlyRootChunk`, `TestSOCGetJoinsWrappedTree`, `TestSOCGetRange`, `TestSOCGetErrors`, `TestSOCGetProxied` | In-process `GET /soc`: the wrapped payload, `Swarm-Soc-Signature` and the wrapped address as ETag; `Swarm-Only-Root-Chunk` returns the wrapped chunk with its span; a wrapped multi-chunk tree is joined from the root the SOC holds; Range; bee's 404 for a missing or unreachable SOC and 500 when the chunk is not a SOC; what goes to bee (`HEAD`, bad path or headers, `Swarm-Cache: false`, no node) |
| `TestSOCPostInProcess`, `TestSOCPostStampReused`, `TestSOCPostFallsBackToBee`, `TestSOCPostErrors` | In-process `POST /soc`: with a caller's stamp or a batch ID; the same index when the SOC is uploaded again, through `/soc` or `/chunks`; what goes to bee instead (with its whole body); bee's status and message per failure, which differ from `/chunks` for some |
| `TestChunkPostStored`, `TestSOCPostStored`, `TestChunkStoredErrors`, `TestChunkStoredBatchFull`, `TestChunkStoredRouting` | Tagged `POST /chunks` and deferred or pinned `POST /soc` against a real in-memory bee upload store: CAC and SOC chunks with a batch ID or a caller's stamp, `Swarm-Pin` ignored on `/chunks` and tag 0 direct, as in bee; on `/soc` deferred from the header or the tag, pinned direct or deferred, new and existing tags; the chunk in the store, the tag's count and address, the pin, `Swarm-Tag`, the batch's counters saved; per route bee's status and message for an unknown tag (before the batch), unknown, too new or unreadable batches, a caller's stamp of an unknown batch or another signer, and a full bucket, with nothing left in the store; which headers stay in-process |
| `TestStewardshipPutInProcess`, `TestStewardshipPutErrors`, `TestStewardshipGet`, `TestStewardshipRouting` | In-process `/stewardship`: PUT pushes exactly the chunks and dispersed replicas bee's own `steward.Reupload` pushes for the same content (bytes, encrypted bytes, a manifest, a manifest with one file under two paths; levels default, none and PARANOID), each with a valid stamp of the node's batch and the batch's counters saved; bee's status and message for an unknown, too new or unreadable batch, content not found, a failed push and a full bucket; GET answers with the node's check at bee's default or the asked level, 500 when it fails, gzip; what goes to bee |
| `TestBzzACT` | In-process ACT `GET`/`HEAD /bzz`: an encrypted site's manifest reference, encrypted for the node's key, decrypts and serves the index document, a file in a directory, the error document, HEAD and `/v1`; an unknown history (404), a truncated reference (400), another publisher's key, and a reference that decrypts to all zeros (404, no manifest) |
| `TestBytesACT`, `TestBytesACTErrors`, `TestBytesACTStored`, `TestBytesACTEmptyReference`, `TestBytesACTRouting` | In-process ACT on `/bytes`: an upload encrypted when not asked (`Swarm-Encryption-Forced`, exposed headers), an 81-byte ACT reference under a new history, a second version under the same history; `GET` and `HEAD` with the node's key decrypt both, with the decrypted reference as ETag, and another key doesn't; a deferred ACT upload stores the history and trie under the tag, which names the trie as in bee; bee's status and message for an unknown history (upload and download), a timestamp before the history, an invalid encrypted reference and one that decrypts to the all-zero address; what goes to bee: no access control, ACT headers bee refuses, `Swarm-Cache: false`, and ACT on `/bzz` |
| `TestGranteeInProcess`, `TestGranteeStored`, `TestGranteeErrors`, `TestGranteeRouting`, `TestGranteeNames` | In-process `/grantee`: a list created (201) and listed, its grantees can read what the node publishes under its history and other keys can't; `PATCH` adds and revokes (200) under a new history, and the revoked key can't read what is published after it; a deferred write stored under a new tag naming the trie, nothing pushed; bee's status and message for bodies that aren't JSON, bad keys, an unknown batch, a revoke of a key not in the list, adding only the publisher, invalid and unknown list references; `GET` and `PATCH` by ENS name; what goes to bee |
| `TestUploadEndsOnce`, `TestNewUploadRefused`, `TestStoredCommitFails`, `TestBytesPostStoredCommitFails` | The upload session that stored and direct `POST /bytes`, tagged `POST /chunks`, deferred or pinned `POST /soc` and grantee writes share: it ends once, with a commit or an abort, before the answer, and saves the batch's counters either way (a session the store refuses too); a failed commit drops the upload (cleanup once, nothing left under the tag) |
| `TestWaitForPeers`, `TestStartWaitsForPeers`, `TestPutRejectedWhileSyncing` | The node's `Put` fails at once with no peer to push to (the SWIP's UNAVAILABLE); the envelope tries again every 5 s until the request ends, as bee's direct upload waits for peers. While the postage sync runs, the node answers UNAVAILABLE for a batch it doesn't know yet or thinks too new; the envelope answers as bee does for an unknown (400) or unusable (422) batch |
| `TestPinsInProcess`, `TestPinCollectionErrors`, `TestPinStoreErrors`, `TestPinsForwarded`, `TestPinCheckAllOnce`, `TestPinCheckClientGone`, `FuzzInProcessPins` | The pin API over a real bee storer: content of several chunks, plain and encrypted, pinned (201, then 200), shown, listed and checked with every chunk counted, unpinned (200, then 404); a chunk not found (404) or unreadable (500) drops the collection and leaves no chunk behind; bee's 500 messages when the pin store fails; bee gets `HEAD`, bad or other-length references and bad levels, and every pin request without a pin store; one check of every pin at a time (429) while a check of one pin still runs; the check ends when the client goes away |
| `TestPSSSendInProcess`, `TestPSSSendErrors`, `TestPSSSendBatchFull`, `TestPSSSendForwarded`, `TestPSSSendStampGateClosed`, `FuzzInProcessPSSSend` | In-process `POST /pss/send`: the pushed chunk is a trojan chunk whose address starts with a target, stamped with the node's batch, that the recipient (or the topic's key by default) unwraps, and that no other key opens; bee's 400s (unknown batch, batch too new), 402 (full bucket) and 500s (message too long, push failed, no peers without waiting, startup warmup with nothing pushed, the node itself the closest, stamping closed at shutdown); bee gets the requests it refuses and every send without stamping |
| `TestTagsInProcess`, `TestTagsErrors`, `TestTagsRouting`, `TestTagsIntSize`, `TestTagsDefaultLimit` | The tag API over a real in-memory bee upload store: create (201, `Cache-Control`), counts of an upload session under the tag, `PATCH` setting the address, listing with `after` and `limit`, delete (204, again 204 as bee's store), 404 after; bee's status and message for each store and body failure (408/503 for a canceled or timed-out listing, 413 for a body over 1024 bytes); what goes to bee; gzip; `/v1`; `offset` and `limit` parsed at the size of `int`, as bee (on 32-bit a larger value goes to bee, which answers 400); without `limit`, bee's page of 100 |
| `TestStampsInProcess`, `TestStampsBatchStates`, `TestStampsUnavailable`, `TestStampsFallBackToBee` | In-process stamp reads: every field as bee gives it, and a chunk the envelope stamped counted in them; batches not on chain, too new, unknown, or free (TTL -1); no chain, sync running or failed, batch store errors; what goes to bee |
| `TestStampSignByEnvelope`, `TestStampSignNextIndex`, `TestStampSignErrors`, `TestStampSignBatchFull`, `TestStampSignFallsBackToBee`, `TestEnvelopePingOnlyGet` | In-process `POST /envelope/{address}`: a valid stamp signed by the node's key, the same index for the same address and saved to the store, the next index for another; bee's status and message for an unknown, too new or off-chain batch, a batch store error and a full bucket; what goes to bee; only `GET`/`HEAD /envelope/ping` are the envelope's |
| `TestBatchesInProcess`, `TestBatchesErrors`, `TestStampLabelInProcess`, `TestStampLabelErrors` | In-process `/batches` and label update: every batch field as bee gives it, also with no chain or while syncing; an empty store, an unknown batch, batch store errors; the label shows in `GET /stamps/{batch_id}` and is saved at once; bee's answers to bad bodies, blank labels, unknown batches, no chain and syncing, in bee's order |
| `TestBeeUnavailableLogged`, `TestBeeClosedConnection`, `TestChunksBeeUnavailable`, `TestProxyIdleBelowBee` | 502 in bee's JSON error format when bee's API is down; the proxy drops idle connections before bee's API server does (bee closes them after 30 s, and a POST sent on one is not retried); when a bee handler fails without answering, a 502 that says so, and how often the request reaches bee (at most twice for a GET, once for a POST) |
| `TestOwnRoutesAccessLogged` | Requests the envelope serves itself are access-logged ("envelope api access"); proxied ones are left to bee's log |
| `TestOperatorErrorLogs` | Failures on the envelope's own routes (uploads, `/bytes` stamping, split and push, stamp signing, stamp reads, postage sync, label update, `/bytes` and `/bzz` downloads, ACT uploads and downloads, grantee list writes and reads) are logged at error level, as bee does |
| `TestV1RoutesInProcess` | Each route the envelope serves is served under `/v1` too; a `/v1` request it leaves to bee keeps its path |
| `TestStartNeedsSeams` | The envelope refuses to start on a node that lacks a bee seam it serves from, and names it, instead of forwarding those routes to bee |
| `TestStopWaitsForRequests`, `TestStopBeforeStart`, `TestStopEndsLongUploads`, `TestStopEndsLongRequests`, `TestStampGate` | `Server.Stop`, bee's pre-shutdown hook, waits for a request in flight before it returns, even after the node's context ends; past the timeout it refuses new stamps (a stamp being issued finishes first), closes the connections and waits for the handlers, for uploads and for requests that never stamp; it does nothing before start |
| `TestBatchWritesInProcess`, `TestBatchWriteErrors`, `TestBatchWritesUnavailable`, `TestBatchWritesFallBackToBee`, `TestBatchCreateAddsIssuer` | In-process batch writes: the contract gets the path, `Immutable`, label and gas headers; bee's status for each contract error, 504 with the transaction hash on a receipt timeout; no chain, a write already running (429), sync running or failed, in bee's order; what goes to bee; a buy through bee's real contract client on a mock transaction service puts the batch in the node's issuers; `TestBatchWritesShareNodeLock`: a write running on bee's side gives 429 on the envelope's |
| `TestOpenPrivateDir`, `TestOpenSameStateAsBee`, `TestOpenRecoversAfterCrash` (`internal/stamping`) | The envelope's stamping state: a private directory; bee reads what the envelope wrote and the other way round (going back to plain bee); after a crash the stamp issuers get their bucket counts back from the stamps in the store |
| `FuzzInProcessUpload`, `FuzzInProcessSOCUpload`, `FuzzInProcessSOCGet`, `FuzzInProcessFeedGet`, `FuzzInProcessBytesPost`, `FuzzInProcessBytesGet`, `FuzzInProcessBytesGetACT`, `FuzzInProcessStewardship`, `FuzzInProcessTags`, `FuzzInProcessGrantee`, `FuzzInProcessStampSign`, `FuzzStampsServedInProcess`, `FuzzBatchWriteParse`, `FuzzChunkAddress`, `FuzzOrigin` | Fuzz targets for the code that reads untrusted input; their seeds run with `make test`, `make fuzz` fuzzes them |
| `TestParseVerbosity` and others | Logging levels |

## 4. Run one isolated node

You start the envelope exactly as you would start bee, with the same flags, plus `--envelope-api-addr`. For testing, use ultra-light mode with no bootnodes: no blockchain, no outgoing connections, nothing to fund. Run only one node at a time.

```sh
mkdir -p /tmp/envelope-test
cd envelope
./dist/envelope start \
  --data-dir /tmp/envelope-test/data --password testpass \
  --node-mode ultra-light --bootnode "" \
  --api-addr 127.0.0.1:1633 --p2p-addr 127.0.0.1:1634 \
  --envelope-api-addr 127.0.0.1:1733 \
  --verbosity debug 2>&1 | tee /tmp/envelope-test/out.log
```

- `--data-dir` and `--password`: a throwaway node identity. The first start creates it.
- `--api-addr 127.0.0.1:1633`: bee's own API.
- `--envelope-api-addr 127.0.0.1:1733`: the envelope API.
- `--verbosity debug … | tee`: shows the log and saves it, which T4 needs. For normal use, `--verbosity info` is quieter.

Among bee's log lines you should see:

```
"level"="info" "logger"="envelope" "msg"="envelope api listening" "address"="127.0.0.1:1733"
```

The node keeps running in this terminal. Run the tests below from a second terminal.

## 5. Manual tests

**T1: the envelope answers**
```sh
curl -s http://127.0.0.1:1733/envelope/ping        # pong
curl -s http://127.0.0.1:1733/metrics | grep -c '^bee_'           # bee's metrics
curl -s http://127.0.0.1:1733/metrics | grep '^envelope_'          # and the envelope's
```

**T2: the whole bee API through the envelope.** Same status and body on both ports.
```sh
for p in /health /node /addresses /stamps /tags /readiness /topology /nonexistent; do
  a=$(curl -s -o /tmp/a -w "%{http_code}" http://127.0.0.1:1633$p)
  b=$(curl -s -o /tmp/b -w "%{http_code}" http://127.0.0.1:1733$p)
  cmp -s /tmp/a /tmp/b && s=same || s=DIFF
  echo "$p bee=$a envelope=$b $s"
done
```

Expected results:
- `/health`, `/node`, `/addresses`, `/tags`, `/readiness`: 200, same body;
- `/stamps`: 403 (ultra-light);
- `/nonexistent`: 404 on both;
- `/topology`: 200, `DIFF`, because its body holds a live timestamp (two calls to bee alone differ too).

**T3: WebSocket through the envelope**
```sh
python3 - <<'EOF'
import socket
for port in (1633, 1733):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall(b"GET /pss/subscribe/test HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\n"
              b"Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
              b"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
    print(port, s.recv(1024).split(b"\r\n")[0].decode())
EOF
```
Expected: `101 Switching Protocols` on both ports. (`curl` prints nothing for this; use the script.)

**T4: `GET /chunks` goes in-process, not over bee's HTTP API.** Bee logs every request its HTTP API receives as `"api access"`, and the envelope logs the ones it serves itself as `"envelope api access"` (both at debug level, saved by `tee` above):
```sh
A=1111111111111111111111111111111111111111111111111111111111111111
B=2222222222222222222222222222222222222222222222222222222222222222
curl -s http://127.0.0.1:1733/chunks/$A            # through the envelope
curl -s http://127.0.0.1:1633/chunks/$B            # straight to bee
grep '"uri"="/chunks/' /tmp/envelope-test/out.log | grep -o '"msg"="[^"]*"\|"uri"="/chunks/[0-9a-f]\{4\}'
```

Expected:
- both requests return 503 "no usable peer" (no peers, so the chunk can't be fetched);
- `/chunks/1111…` appears only under `"envelope api access"`, `/chunks/2222…` only under bee's `"api access"`: the envelope's request never went through bee's HTTP API.

**T5: other chunk routes are still proxied**
```sh
curl -s -I http://127.0.0.1:1733/chunks/$A | head -1     # HEAD → bee's local check → 404
curl -s -I http://127.0.0.1:1733/soc/$A/$B | head -1     # HEAD /soc → bee's 405
```

**T6: logging and `/loggers`**
```sh
curl -s http://127.0.0.1:1633/loggers | python3 -c \
  "import sys,json; [print(l['logger'], l['verbosity'], l['id']) for l in json.load(sys.stdin)['loggers'] if l['logger']=='envelope']"
# change the envelope's level at runtime (use the id printed above):
curl -s -X PUT http://127.0.0.1:1633/loggers/<id>/debug -o /dev/null -w "%{http_code}\n"   # 200
```

The level then shows as `all`; that's how bee's API names it.

## 6. Stop and clean up

```sh
pkill -x envelope        # or Ctrl-C in the node's terminal
rm -rf /tmp/envelope-test
```

## 7. Stamping by hand on a dev chain

The envelope stamps uploads, signs stamps for clients, serves the stamp reads and buys, tops up and dilutes batches itself (the stamping plan's steps 1–3). To try that by hand with nothing at stake, start the conformance node and keep it up: a local geth dev chain with the real BZZ token and PostageStamp contract, a light node with ETH and BZZ, and one upload batch. Install geth first (the command is in `test/conformance/README.md`, under Run), stop any other node, then:

```sh
cd envelope
GETH=$(go env GOPATH)/bin/geth NODE_LOG=/tmp/envelope-dev.log make dev-node
```

When it prints `node is up`, the node runs on other ports than section 4's, so it doesn't clash with a node of yours:

```
  bee api:      http://127.0.0.1:21633
  envelope api: http://127.0.0.1:21733
  node log:     /tmp/envelope-dev.log
  dev chain:    http://127.0.0.1:21545
  ...
  upload batch: <id> (snapshot only, not on the contract)
```

From a second terminal, run the check script. It asks before each transaction (`YES=1` doesn't):

```sh
export ENVELOPE=http://127.0.0.1:21733 BEE=http://127.0.0.1:21633 NODE_LOG=/tmp/envelope-dev.log
scripts/stamping-check.sh                                # reads only
BUY=1 TOPUP=100 DILUTE=1 YES=1 scripts/stamping-check.sh  # buy, top up, dilute
```

What it checks, step by step:
- `GET /stamps` lists the same batches on both ports;
- the buy through the envelope answers 201 with `batchID` and `txHash`; the batch then appears in `GET /stamps/{id}` with its label (`stamping-check`) once the node's chain listener sees it, and becomes usable 10 blocks later (until then bee and the envelope both answer 400 "batch not usable");
- bee's port gives the same batch as the envelope's (one stamping state, not two);
- a new label set through the envelope (`PATCH /stamps/{id}`) shows on bee's port; the old label is put back; `GET /batches/{id}` agrees on both ports;
- when the batch is usable, `POST /envelope/{address}` on the envelope signs a stamp for a random address with the node's key (`issuer`), and bee signs the same address with the same index (one slot of the batch per run);
- the top up answers 202, and the batch's `value` in `GET /batches/{id}` goes up;
- the dilute answers 202, and the depth in `GET /stamps/{id}` goes up by one;
- with `NODE_LOG`, the requests the envelope answered itself (`envelope api access`), grouped and counted.

It ends with `all checks passed`, or stops at the first `FAIL` with the answer it got. Notes:
- the upload step is skipped here: a direct upload waits for a peer to take the chunk and this node has none (`UPLOAD=1` forces it; it gives up after 2 minutes). The conformance suite covers uploads with deferred pushes; a real push needs testnet (section 8);
- changes the node didn't make (a top up by another account, a batch that expires) are not in the script: they need the dev chain's own account. The conformance suite covers them (`stamps_chain_test.go`);
- the dev chain's price is 0, so `batchTTL` is -1 and `BUY=1` needs no `AMOUNT`;
- the upload batch printed above is only in the node's snapshot, not on the contract: uploads work with it, top up and dilute don't (500). Buy a batch for those;
- `curl` works too, for single calls: `curl -s -X POST http://127.0.0.1:21733/stamps/1000/17`, then `curl -s http://127.0.0.1:21733/stamps/<id>`.

Ctrl-C in the first terminal stops the node and the chain and removes their data.

## 8. Stamping on testnet

This is the only test with a real network: a direct upload pushed to peers, and transactions on Sepolia. **It spends testnet funds (sETH for gas, sBZZ for batches); agree on it with the team first.** Run only this node.

1. **Start a node with the envelope.** `SEPOLIA_RPC` is a Sepolia RPC URL (keep keys out of shared docs and scripts). The run that passed (2026-12-15, envelope `097db67`) used an existing full node with swap on, already funded and with its chequebook, so steps 2 and 3 were quick:
   ```sh
   cd envelope
   ./dist/envelope start \
     --data-dir ~/.bee/testnet --password <password> \
     --mainnet=false --network-id 10 --bootnode /dnsaddr/sepolia.testnet.ethswarm.org \
     --blockchain-rpc-endpoint "$SEPOLIA_RPC" \
     --node-mode full \
     --api-addr 127.0.0.1:1633 --p2p-addr :1634 --envelope-api-addr 127.0.0.1:1733 \
     --verbosity debug 2>&1 | tee /tmp/envelope-testnet.log
   ```
   A new node is the same with its own `--data-dir`. A full node with swap on deploys a chequebook at its first start, which needs sETH first. With `--node-mode light --swap-enable=false` there is no chequebook and the node only needs gas and BZZ for batches; that variant has not been tried. A full node's data dir also starts as a light node with `--node-mode light --storage-incentives-enable=false` (a light node can't take part in storage incentives); its chequebook keeps working.
2. **Fund it.** Its address:
   ```sh
   curl -s http://127.0.0.1:1633/addresses | python3 -c 'import sys,json; print(json.load(sys.stdin)["ethereum"])'
   ```
   Send it some sETH (gas) and sBZZ (the batch). `curl -s http://127.0.0.1:1633/wallet` shows both balances.
3. **Wait for the postage sync and for peers.** `curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:1733/stamps` answers 503 while the sync runs, then 200; `curl -s http://127.0.0.1:1633/topology | python3 -c 'import sys,json; print(json.load(sys.stdin)["connected"])'` should be above 0.
4. **Run the check**, with a real amount. The contract wants at least a day of storage per chunk; the script prints the current price if `AMOUNT` is missing, and the cost before each transaction:
   ```sh
   export NODE_LOG=/tmp/envelope-testnet.log
   curl -s http://127.0.0.1:1633/chainstate          # currentPrice: PLUR per chunk per block
   BUY=1 AMOUNT=<per-chunk amount> TOPUP=<amount> DILUTE=1 scripts/stamping-check.sh
   ```
   A batch is usable 10 blocks after the buy (about 2 minutes on Sepolia), so the run takes a few minutes. With peers, it also uploads a chunk with the new batch through the envelope (stamped in the envelope, pushed to the network), reads it back, and checks that the batch's buckets count it on both ports.
5. **To reuse a batch** instead of buying one: `BATCH=<id> scripts/stamping-check.sh` (add `TOPUP`/`DILUTE` as needed; dilute only works for batches this node bought).
6. **Stop** with Ctrl-C. The batch stays on chain until its balance runs out; keep the data dir to reuse it.

## What this doesn't cover yet

- **Uploads and stamps by hand:** sections 7 (dev chain) and 8 (testnet). A SOC upload with a batch ID (`POST /soc/{owner}/{id}`) needs a signed SOC, so it is only in the conformance suite and the unit tests, not in the check script.
- **A successful direct upload:** `POST /bytes`, `/chunks` and `/soc` without a tag need a full node or peers to push to. The conformance suite skips those cases on the isolated light node (`TestBytesDirectUpload` and the others in `canPush`); their error cases run. On testnet (2026-12-15, envelope `15e4b4a`, the full node of section 8) direct `POST /bytes` through the envelope and through bee's port succeeded about equally often, 5 of 16 and 9 of 16 one-chunk uploads with the two ports taking turns, and what was uploaded read back the same on both ports. The failures were 500 "could not sync chunk" on both ports, for the same reason: that node's storage radius was 4 (its reserve still held old data) while its peers reported 0–2, so most receipts counted as shallow. Uploads of more than one chunk, encrypted ones included, failed on both ports for the same reason. The same node started as a light node (`--node-mode light --storage-incentives-enable=false`, same data dir and chequebook) checks receipts against the network's radius instead of its own, and there every direct `POST /bytes` succeeded on both ports with the same references (1 byte, 10 kB, 600 kB, 3 MB, encrypted, redundancy none and PARANOID; 8 of 8 through the envelope). The 600 kB uploads at each redundancy level and the encrypted one read back the same on both ports; the 3 MB one read back only its first 256 KiB on either port, as the light node's download allowance with its peers ran out (`"sleeping to refresh overdraft balance"`), which is a limit of downloads, not of the upload.
- **A deferred or pinned upload:** on testnet (2026-12-16, the light node above, bee `504405b7b`) the same six uploads were made through the envelope and through bee's port: 1 byte and 10 kB with no `Swarm-Deferred-Upload` header, 600 kB deferred, 600 kB encrypted, 10 kB pinned and direct, and 600 kB with redundancy none. All 12 answered 201 with `Swarm-Tag`; bee's API logged only the six made on its own port, so the envelope served its six itself. The references were the same on both ports (except encrypted ones, whose key is random), each tag's root was its reference, the pinned reference was listed in `/pins`, and within about 3.5 minutes every tag's `synced` plus `seen` reached its `split` (`seen` counts chunks the network already had from the other port's upload). Each upload read back the same through the other port; some 600 kB reads first answered 503 and succeeded on a retry 30 seconds later, as the light node's download allowance refilled.
- **A tagged chunk and a stored SOC:** on testnet (2026-12-16, the same light node) each port took a tagged `POST /chunks` with the batch ID and one with a stamp from `POST /envelope/{address}` (tags from `POST /tags`), a deferred `POST /soc` and a pinned direct one. All 8 answered 201 with the chunk's reference and `Swarm-Tag`; bee's API logged only the four made on its own port. Every tag counted one chunk and was synced within about 10 seconds; the SOCs' tags kept the SOC's address (the chunks' an empty one, as bee's), both pinned SOCs were listed in `/pins`, and every chunk read back through the other port.
- **Stewardship:** on testnet (2026-12-16, the same light node) `PUT /stewardship/{address}` and `GET /stewardship/{address}` were sent through the envelope and through bee's port for a 10 kB `/bytes` and a `/bzz` upload, and for a pinned 200 kB `/bytes` and a pinned 30 kB `/bzz` upload. Every PUT answered 200 on both ports, and in the pushsync log each port's PUT pushed the same number of chunks (59 and 24 for the pinned ones); the batch's used slots did not change, as a re-stamped chunk keeps its index. Bee's API logged only the PUTs made on its own port. After the PUTs, GET answered `{"isRetrievable":true}` on both ports for all four references, some only on a second try about a minute later, and `false` for an unknown reference, whose PUT answered 500 on both ports. While the light node's download allowance was used up (`"sleeping to refresh overdraft balance"`, then "no peer found"), PUT answered 500 "re-upload failed" and GET `false` on both ports alike.
- **Tags:** on testnet (2026-12-16, the same light node) each port created a tag with `POST /tags` and made a deferred 10 kB `POST /bytes` under it, and the tag was read on both ports every 10 seconds: the envelope's answer was the same as bee's each time, and both showed the node's pusher syncing the tag's 4 chunks within 20–30 seconds (`synced` 4 of `split` 4). Listing with `after` and `limit`, `PATCH` with the reference (200 "ok"), `DELETE` (204) and the 404 after it answered the same on both ports, and bee's API logged none of the envelope port's 10 tag requests.
- **ACT on `/bytes`:** on testnet (2026-12-16, the same light node) each port made an ACT upload (`Swarm-Act: true`, deferred, not asking for encryption) and a second version under the history it returned. Both ports answered alike: 201, an 81-byte reference, `Swarm-Encryption-Forced: true`, the second upload keeping the history. Each of the four references decrypted and read back on both ports with the node's public key (`GET /addresses`), with the same ETag on both; a timestamp before the history gave 404 `act or history entry not found` on both. The tags had the same shape (6 chunks for a first upload, 3 for a second, the first one's tag naming the access control trie), and bee's API logged none of the envelope port's requests. The pusher synced the chunks it found peers for, for both ports' uploads alike ("no peer found" for the rest, as in task 13.1).
- **Grantee lists:** on testnet (2026-12-16, the same light node) a list of two grantees was created on each port and listed on both (the same keys), then updated from the other port (one added, one revoked: 200 and a new history), and the updated list read the same on both ports; revoking the removed key again gave 400 `revoked key not in grantee list` on both. Bee's API logged none of the envelope port's 8 grantee requests.
- **Feed lookup:** on testnet (2026-12-22, the same light node, bee `ad614b4d8`) a sequence feed with no updates answered 404 `no update found` on both ports; a deferred `POST /soc` of update 0 through the envelope was then found by `GET /feeds` on both ports with the same payload, `Swarm-Feed-Index`, `Swarm-Soc-Signature` and ETag, and `Swarm-Only-Root-Chunk` returned the wrapped chunk on both. A malformed owner was 400 on both; `HEAD` on the envelope port was bee's 405. Bee's API logged the envelope port's `HEAD` and none of its `GET /feeds` requests. Until the deferred SOC had synced, both ports answered 404 for about a minute, then 200.
- **Names on `/chunks` and `/grantee`:** on testnet (2026-12-22, the same light node, envelope `4d65f98`, bee `ad614b4d8`) `swarm.eth` resolved on both ports to the same address; `GET /bytes`, `/chunks` and `/grantee` by that name answered the same on both ports (404: this testnet node does not hold the mainnet site). A deferred chunk upload then read back through `GET /chunks` by hex and by CID with the same body. A grantee list created through the envelope listed the same keys by hex and by CID; `PATCH /grantee` by that CID added a key (200) and the updated list read the same on both ports. Bee's API logged none of the envelope port's named `/chunks` or `/grantee` requests, and none of them reached bee's stamping.
- **Retrieving a real chunk in-process:** this needs peers. The isolated node has none, so T4 shows the path, not a successful fetch.
- **CI:** GitHub Actions runs on every pull request and push to `main`. `ci.yml`: build, vet, lint, a compile for every release platform, unit tests with the race detector on Linux, unit tests on macOS and Windows, and the conformance suite against bee and the envelope on an isolated node with a test-only postage batch. `docker.yml` builds the image when its inputs change; `codeql.yml` scans the code. Because `go.mod` uses `replace => ../bee`, the workflows check out ethersphere/bee at the commit in `BEE_COMMIT` next to the envelope. The manual tests above are still manual.
