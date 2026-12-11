# envelope

The envelope runs a Swarm bee node in-process and serves the higher-level
HTTP API on top of it. It is part of the "Bee Diet" effort to move
user-facing features out of bee and behind a small chunk interface.

Today the envelope:

- embeds bee through its command hooks (`bee start` plus the envelope's
  flags, subcommands and post-start hook);
- serves its own API on `--envelope-api-addr` (default `127.0.0.1:1733`,
  loopback only like bee's `--api-addr`; use `0.0.0.0:1733` to listen on all
  interfaces);
- forwards every request it doesn't serve itself to bee's API unchanged, so its
  port exposes bee's whole API, except two routes it serves in-process
  through the node's RPC service: `GET /chunks/{address}`, and `POST /chunks`
  with a stamp the client signed (`Swarm-Postage-Stamp`, no tag).

## Bee dependency

`go.mod` replaces `github.com/ethersphere/bee/v2` with `../bee`, so a bee
checkout must sit next to this repository, on the
[`cli-embedding-poc`](https://github.com/ethersphere/bee/tree/cli-embedding-poc)
branch of ethersphere/bee. Bee's `master` does not have the hooks yet.

## Build and run

```sh
make binary            # dist/envelope
./dist/envelope start --help
./dist/envelope envelope-info
```

All of bee's commands and flags work as in bee; `start` also takes
`--envelope-api-addr`.

## Run and test

How to run one isolated node and check the envelope by hand: [docs/run-and-test.md](docs/run-and-test.md).

## Development

```sh
make build    # compile all packages
make test     # unit tests (make test-race for the race detector)
make vet
make lint     # golangci-lint, see .golangci.yml
make format   # gofumpt
```

## Layout

| Path | What |
|---|---|
| `cmd/envelope` | `main` and the `cmd` package that builds the command line on top of bee's |
| `internal/envapi` | the envelope's HTTP API: proxy to bee and in-process routes |
| `docs` | how to run and test |
