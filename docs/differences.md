# Deliberate differences from bee

The envelope aims at the same answers as bee's API, route for route: status, message, headers and body. The conformance suite (`test/conformance`) checks this on both ports. This page lists the cases where the envelope answers differently on purpose, and why. Anything not listed here that differs from bee is a bug.

Only routes the envelope serves itself can differ. Requests it leaves to bee (malformed input, `Swarm-Cache: false`, names that don't resolve, `*.swarm.localhost`, the routes it doesn't serve) reach bee unchanged. The list of routes the envelope serves is in [run-and-test.md](run-and-test.md).

None of these changes what a client has to do: bee-js and bee-dashboard turn every status from 400 up into one error and don't branch on the code or the message (checked in the Bee Diet client review, task 5.3).

## Answers

| # | Route | Case | Envelope | Bee | Why | Pinned by |
|---|---|---|---|---|---|---|
| D1 | Direct `POST /bytes`, direct `POST /bzz` (single file or directory), direct `POST /feeds` | The batch goes, or stops being usable, while the upload's chunks are pushed | 422 "batch not usable yet or does not exist" | 500 "could not sync chunk", or 201 if the batch is gone when bee's pusher looks | Bee's 201 reports success for chunks it never pushed. 422 is bee's own answer for that batch before an upload | `TestBytesPostErrors` "batch unusable at the push" |
| D2 | `POST /chunks` | The batch goes between the node's check and the push | 400 "invalid batch id" | 201, for a chunk it never pushed | Same as D1 | `TestChunkPostErrors` "batch gone before the push" |
| D7 | `POST /chunks` with a caller's stamp | The stamp's bucket or index doesn't fit the batch | 400 "stamp is invalid" | Accepts it; the push fails later | The Chunk RPC SWIP checks stamps on entry; the network would refuse the chunk anyway | `TestChunkPostErrors` "wrong bucket" |
| D9 | `POST /pss/send` | Push sync gets a shallow receipt (a node outside the target neighborhood took the chunk) | Pushes again first, as every direct upload does; 201 if a later push lands in the neighborhood, 500 "pss send failed" if none does | 500 "pss send failed" at once | The envelope pushes through the node's `Put`, which retries shallow receipts. The other cases where bee's PSS fails at once (no peers, startup warmup, the node itself the closest) answer as bee | No test |

## Side effects

| # | Route | Case | Envelope | Bee | Why | Pinned by |
|---|---|---|---|---|---|---|
| D3 | `PUT /stewardship` | A failed re-upload; and every re-upload | After a failed one, saves the batch's counters. Every one puts the re-uploaded chunks in the node's cache | Saves the counters only after a re-upload that went through; reads the chunks it pushes without caching them | Counters are saved the same way after every upload (as after a failed `POST /bytes`), so a stamp issued is never forgotten. The cache: the node's `Get` always caches (the SWIP leaves caching control for later) | No test |
| D4 | `GET /bytes`, `GET /bzz`, `GET /soc` | A chunk is recovered from erasure-coded parity | Not put in the node's cache | Cached | The node's RPC has no way to cache a chunk yet (`CacheChunk`, migration step 2a). The response is the same | No test |
| D8 | `POST /bytes` with ACT, `POST` and `PATCH /grantee` | The ACT encryption or the grantee update fails | Drops the chunks the request stored | Leaves its upload session open | The envelope's upload helper ends every upload once, committed or aborted (`internal/envapi/upload.go`) | No test |
| D10 | `GET /pins/check` (all pins) | A check of every pin runs through bee's port | A check through the envelope's port can still run (429 only for a second one on the same port) | 429 for a second one | Each port keeps its own guard; bee's guard is inside bee's API, out of the envelope's reach. Goes away when bee's user API is turned off | `TestPinCheckAllOnce` (the envelope's guard) |

## Failures bee doesn't survive

| # | Route | Case | Envelope | Bee | Pinned by |
|---|---|---|---|---|---|
| D5 | `GET /bzz` | A v2 feed whose wrapped chunk is missing | 404 "bzz download: feed pointing to the wrapped chunk not found" | Panics in the handler; the client sees the connection close | No test |

## Logs

| # | What | Envelope | Bee |
|---|---|---|---|
| D6 | Requests and failures on the envelope's own routes | Logged under the `envelope` logger: access as "envelope api access", failures at error level with bee's messages | Under `node/api` |

## Metrics and tracing

| # | What | Envelope | Bee |
|---|---|---|---|
| D11 | Requests on the envelope's own routes | Not counted in bee's API metrics on `/metrics` (`bee_api_request_count`, `bee_api_response_duration_seconds`, `bee_api_response_code_count`, and the content, upload and download duration and speed histograms), and no tracing spans | Counted, and traced on the upload routes |

This is a gap, not a choice: the envelope has no metrics or tracing of its own yet. Dashboards built on bee's API metrics see only the requests the envelope forwards. The node's own metrics (push, retrieval, the store) still count the work these routes do through the node's RPC.

Requests the envelope forwards are logged by bee only. The access log of a route therefore depends on which of the two served it; `test/conformance/run.sh` uses that to check which routes the envelope served.

## Not differences

These can look like differences but match bee:

- **PSS send fails at once without peers, while uploads wait for peers.** Bee's PSS pushes with push sync itself and fails at once; its uploads go through the pusher, which waits. The envelope does the same for each.
- **PSS send on a full node without peers always fails.** Such a node never ends its startup warmup, and bee's push sync refuses pushes during it. Bee answers 500, and so does the envelope.
- **Files with an empty content type are served without `X-Content-Type-Options: nosniff`.** Bee does the same, so browsers can sniff them.
- **Requests the envelope leaves to bee** answer as bee does, because bee answers them.
