# Envelope: how to run it and how to test it

Checked against envelope `24ebc83` and bee `cli-embedding-poc` @ `7042c54e1`.

What you get: one binary, `envelope`, that runs a bee node in-process and opens a second HTTP port (the envelope API, default `:1733`) next to bee's own API (`:1633`):

- **The whole bee API** is reachable on the envelope port: requests are forwarded to bee's API unchanged, WebSockets included.
- **`GET /chunks/{address}`** is served in-process through bee's `node.RPCService`, not over bee's HTTP API.
- **`/envelope/ping`** is the envelope's own route.

## 1. Get the code

The envelope's `go.mod` has `replace github.com/ethersphere/bee/v2 => ../bee`, so bee must sit next to the envelope, on the `cli-embedding-poc` branch. Run the commands below from the folder that holds both clones.

```sh
git clone https://github.com/ethersphere/envelope.git
git clone -b cli-embedding-poc https://github.com/ethersphere/bee.git
# later: git -C bee pull && git -C envelope pull
```

Bee's `master` doesn't have the hooks or `RPCService`, so the envelope doesn't build against it.

## 2. Build

```sh
cd envelope
GOWORK=off make binary                     # → dist/envelope
./dist/envelope version                    # e.g. 2.8.4-rc2-7042c54e1
./dist/envelope envelope-info              # envelope: bee is embedded in-process as a Go module
cd ..
```

`GOWORK=off` keeps a `go.work` higher up the tree from interfering.

## 3. Unit tests and checks

```sh
# envelope
cd envelope
GOWORK=off make test                       # or: go test -race ./...
GOWORK=off make vet lint                   # lint: 0 issues expected

# bee: the RPC service
cd ../bee
go test ./pkg/node/ -run TestRPCService
cd ..
```

Known problem: `go test ./cmd/bee/cmd/...` doesn't compile on `cli-embedding-poc`. It was already broken before the `RPCService` commit: `export_test.go` redeclares names that `cmd.go` now exports.

What the envelope tests cover:

| Test | Checks |
|---|---|
| `TestRequestsForwardedToBee` | Many bee routes (`/chunks`, `/health`, `/bytes`, `/bzz`, `/v1/…`, pins, stamps, feeds, `/metrics`) reach a fake bee unchanged, and its response comes back unchanged |
| `TestUpgradeForwardedToBee` | A WebSocket-style upgrade passes through, and data flows both ways |
| `TestChunkWritePassthrough`, `TestChunksBeeUnavailable` | `POST /chunks` headers and body; 502 when bee's API is down |
| `TestChunkGetDirect` | In-process `GET /chunks/{address}`: found, not found, no peers, bad address |
| `TestParseVerbosity` and others | Logging levels |

## 4. Run one isolated node

Ultra-light mode with no bootnodes: no blockchain, no connections out, nothing to fund. Run only one node at a time.

```sh
export S=/tmp/envelope-test            # throwaway data dir
cd envelope
./dist/envelope start \
  --data-dir $S/data --password testpass \
  --node-mode ultra-light --bootnode "" \
  --api-addr 127.0.0.1:1633 --p2p-addr 127.0.0.1:1634 \
  --envelope-api-addr 127.0.0.1:1733 \
  --verbosity info
```

In the log you should see bee's lines, then this one:

```
"level"="info" "logger"="envelope" "msg"="envelope api listening" "address"="127.0.0.1:1733"
```

Run the tests below from a second terminal.

## 5. Manual tests

**T1: the envelope answers**
```sh
curl -s http://127.0.0.1:1733/envelope/ping        # pong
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

**T4: `GET /chunks` goes in-process, not over bee's HTTP API.** Start the node with `--verbosity debug` instead of `info` and save the log (`… 2>&1 | tee $S/out.log`). Then:
```sh
A=1111111111111111111111111111111111111111111111111111111111111111
B=2222222222222222222222222222222222222222222222222222222222222222
curl -s http://127.0.0.1:1733/chunks/$A            # through the envelope
curl -s http://127.0.0.1:1633/chunks/$B            # straight to bee
grep -o '"uri"="/chunks/[0-9a-f]*"' $S/out.log
```

Expected:
- both requests return 503 "no usable peer" (no peers, so the chunk can't be fetched);
- bee's access log lists only `/chunks/2222…`, which proves the envelope's request never went through bee's HTTP API.

**T5: other chunk routes are still proxied**
```sh
curl -s -I http://127.0.0.1:1733/chunks/$A | head -1     # HEAD → bee's local check → 404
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

## What this doesn't cover yet

- **Uploads and stamps:** these need a light or full node with a blockchain RPC endpoint and a postage batch.
- **Retrieving a real chunk in-process:** this needs peers. The isolated node has none, so T4 shows the path, not a successful fetch.
- **CI:** none yet. `go.mod` uses `replace => ../bee`.
