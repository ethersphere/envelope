# envelope

The envelope runs a Swarm bee node in-process and serves the higher-level
HTTP API on top of it. It is part of the "Bee Diet" effort to move
user-facing features out of bee and behind a small chunk interface.

Today the envelope:

- embeds bee through its command hooks (`bee start` plus the envelope's
  flags, subcommands and post-start hook);
- owns the node's stamping state (`internal/stamping`): bee opens it through
  the envelope (`cmd.WithOpenStamping`) instead of itself, from the same
  `<data-dir>/stamperstore` in bee's format, so the data dir still works with
  plain bee. Bee's own upload routes, still reached through the proxy, stamp
  with this same state, so every batch's counters are kept once;
- serves its own API on `--envelope-api-addr` (default `127.0.0.1:1733`,
  loopback only like bee's `--api-addr`; use `0.0.0.0:1733` to listen on all
  interfaces);
- forwards every request it doesn't serve itself to bee's API unchanged, so its
  port exposes bee's whole API, except routes it serves in-process through
  the node's RPC service: `GET /chunks/{address}`, `GET` and `HEAD
  /bytes/{address}` and `GET` and `HEAD /bzz/{address}/{path}` (joined with
  bee's joiner and manifests), and direct uploads (no tag)
  to `POST /chunks` and `POST /soc/{owner}/{id}` with either a stamp the
  client signed (`Swarm-Postage-Stamp`) or a batch ID
  (`Swarm-Postage-Batch-Id`), which the envelope stamps itself with the node's
  stamping state (`node.Stamping`); and the stamp reads `GET /stamps`,
  `GET /stamps/{batch_id}` and `GET /stamps/{batch_id}/buckets`, the label
  update `PATCH /stamps/{batch_id}` and `GET /batches`, from the same
  state; and the batch writes (buy `POST /stamps/{amount}/{depth}`, top up and
  dilute), sent with bee's postage contract client through the node's
  transaction service, so a bought batch is in the same state at once; and
  stamp signing `POST /envelope/{address}`, from the same state.

## Bee dependency

`go.mod` replaces `github.com/ethersphere/bee/v2` with `../bee`, so a bee
checkout must sit next to this repository, on the
[`cli-embedding-poc`](https://github.com/ethersphere/bee/tree/cli-embedding-poc)
branch of ethersphere/bee. Bee's `master` does not have the hooks yet.

[`BEE_COMMIT`](BEE_COMMIT) holds the bee commit the envelope is tested with.
CI, CodeQL, the Docker image and the release build all use it, and
`envelope-info` prints the bee version and commit a binary embeds. To move to
a newer bee, push the bee change first, then put its commit in `BEE_COMMIT`
in the same pull request as the envelope change that needs it.

The envelope answers as bee's API does, so it copies bee's messages, limits
and handlers. The JSON helpers in `pkg/jsonhttp`, the header names in
`internal/envapi/headers.go`, and the envelope-layer packages under `pkg`
(`file`, `manifest`, `feeds`, `replicas`, `traversal`, the trojan half of
`pss`, `bigint`, `resolver`, `log/httpaccess`, `encryption/store` and
`encryption/elgamal`) are copies of bee's, so the envelope API does not
import those bee packages. `pkg/encryption` itself stays in bee: the node's
storer still reads `encryption.ReferenceSize`. `node.Stewardship` takes
bee's `redundancy.Level`, so the stewardship check converts the envelope's
copy of that type. The tests in `internal/envapi/beecopy_test.go` read bee's
source and fail after a bump that changes what the envelope copied: they
name the bee function, message, value or copied file and the envelope code
to update.

## Build and run

```sh
make binary            # dist/envelope
./dist/envelope start --help
./dist/envelope envelope-info
```

All of bee's commands and flags work as in bee; `start` also takes
`--envelope-api-addr`.

`envelope-info` prints the envelope's git commit and the bee version it
embeds.

## Configuration

The same as bee's: flags, then `BEE_*` environment variables, then the YAML
config file (`--config`, default `$HOME/.bee.yaml`), then defaults. The
envelope's own options follow the same rules:

| Flag | Environment | YAML key | Default |
|---|---|---|---|
| `--envelope-api-addr` | `BEE_ENVELOPE_API_ADDR` | `envelope-api-addr` | `127.0.0.1:1733` |
| `--envelope-upload-store` | `BEE_ENVELOPE_UPLOAD_STORE` | `envelope-upload-store` | `false` |

`printconfig` lists them with bee's options.

With `--envelope-upload-store`, new deferred and pinned uploads wait in the
envelope's own store (`envelope-uploads` in the data directory) instead of the
node's, and the envelope hands their chunks to the node, which pushes them.
See [docs/run-and-test.md](docs/run-and-test.md#the-envelopes-own-upload-store).

bee's own API (`--api-addr`, default `127.0.0.1:1633`) keeps running; the
envelope forwards the routes it does not serve itself to it. Keep it on
localhost so that clients only reach the envelope.

## Docker

```sh
docker build -t envelope .                                 # bee at BEE_COMMIT
docker build --build-arg BEE_REF=<bee ref> -t envelope .    # another bee commit or branch
docker run -e BEE_ENVELOPE_API_ADDR=:1733 -p 127.0.0.1:1733:1733 -p 1634:1634 \
  -v bee-data:/home/bee/.bee envelope start ...
```

The image follows bee's: same user (uid 999) and data volume
(`/home/bee/.bee`), so a bee volume mounts unchanged, and no API address is
set. The envelope API keeps its default, `127.0.0.1:1733`, which a published
port can't reach; `-e BEE_ENVELOPE_API_ADDR=:1733` makes it listen on all of
the container's interfaces. The envelope passes through bee's whole API,
wallet and withdraw included, so publish it on the host's loopback
(`-p 127.0.0.1:1733:1733`, as above) unless something else guards it. Bee's
API stays on `127.0.0.1:1633` and is not exposed.

## Release builds

```sh
make release-binaries   # dist/release: linux, macOS and Windows binaries + SHA256SUMS
```

The "Release build" workflow (run by hand, or on a `v*` tag) builds the
binaries and the Docker image and keeps them as workflow artifacts. It
publishes nothing.

## Run and test

How to run one isolated node and check the envelope by hand: [docs/run-and-test.md](docs/run-and-test.md).

## Development

```sh
make build        # compile all packages
make build-cross  # compile for every release platform (Linux, macOS, Windows)
make test         # unit tests (make test-race for the race detector)
make vet
make lint         # golangci-lint, see .golangci.yml
make format       # gofumpt
make fuzz FUZZPKG=./internal/envapi/...   # fuzz each target for FUZZTIME (10s)
make fuzz-regression                      # replay the fuzz seed corpus only
GETH=… make dev-node                      # dev chain + node kept up for manual tests
```

Changes go through pull requests (agreed, not enforced: `main` has no branch
protection). PR titles follow
[Conventional Commits](https://www.conventionalcommits.org) as in bee
(`commitlint.config.js`), so a squash merge leaves a conventional commit on
`main`. Code copied from bee lints as it does in bee: `.golangci.yml` carries
bee's exclusions. Its dependencies still have to be added to `go.mod`.

## Layout

| Path | What |
|---|---|
| `cmd/envelope` | `main` and the `cmd` package that builds the command line on top of bee's |
| `internal/envapi` | the envelope's HTTP API: proxy to bee and in-process routes |
| `internal/stamping` | opens the node's stamping state (stamper store and stamp issuers) for bee and the envelope |
| `internal/uploadstore` | the envelope's own store for deferred uploads and their tags (`--envelope-upload-store`) |
| `internal/uploadqueue` | hands the chunks of `internal/uploadstore` to the node (`Chunks.Put`), which pushes them |
| `internal/uploads` | the envelope's and the node's upload stores as one: new uploads go to the envelope's, tags of the node's stay usable |
| `pkg/jsonhttp` | bee's JSON HTTP helpers, copied so the envelope API no longer imports bee's `pkg/jsonhttp` |
| `pkg/file`, `pkg/manifest`, `pkg/feeds`, `pkg/replicas`, `pkg/traversal`, `pkg/pss`, `pkg/bigint`, `pkg/resolver`, `pkg/log/httpaccess`, `pkg/encryption/store`, `pkg/encryption/elgamal` | bee envelope-layer packages, copied so the envelope API uses its own copies |
| `docs` | how to run and test |
| `scripts` | `stamping-check.sh`: checks the envelope's stamping by hand against a running node (dev chain or testnet) |
