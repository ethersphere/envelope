# Transport benchmarks

The envelope calls the node in-process. Before moving to another transport, we want to know what it would cost. `BenchmarkTransport` measures that, and the numbers below are the starting point to compare with.

```sh
make bench-transport    # about 30 seconds
```

The node in the benchmark keeps its chunks in memory and does nothing else. So the numbers show the cost of reaching the node, not the speed of a real node, its disk or the network.

## In-process baseline

Apple M4 (10 cores), Go 1.27.4, 2026-12-22. Median of 5 runs.

| Benchmark | What it does | Time |
|---|---|---|
| `get/one` | read one chunk at a time | 13 ns per chunk |
| `get/parallel` | 160 callers reading chunks | 3 ns per chunk |
| `put/one` | write one chunk at a time | 19 ns per chunk |
| `put/parallel` | 160 callers writing chunks | 14 ns per chunk |
| `file/download` | `GET /bytes` of a 10 MB file | 2.1 ms |
| `file/upload` | direct `POST /bytes` of a 10 MB file | 92 ms |

- In-process, a chunk call is just a function call, so nearly all the time of another transport's chunk call is its own cost.
- The parallel times are total time divided by the number of calls, not how long one call takes.
- A 10 MB file is about 2,600 chunk calls. The file times include the envelope's own work, such as splitting and stamping an upload.

## Compare another transport

1. Add it to `benchTransports` in `internal/envapi/transport_bench_test.go`.
2. Run `make bench-transport` on one machine, with nothing else running. It measures every transport in the list, in-process included.
3. The cost of the transport is its time minus the in-process time.

Compare only numbers from the same machine and the same run.
