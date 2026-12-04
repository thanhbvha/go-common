# DataLoader benchmarks

Measured on a development workstation (amd64) with an in-memory map fetch
function and `MaxBatch: 100`. Command:
`go test ./graphql -run '^$' -bench . -benchmem -benchtime=10x -count=1`.

| Unique keys per LoadAll | ns/op | B/op | allocs/op | Backend calls/op |
| --- | ---: | ---: | ---: | ---: |
| 1 | 1,503,490 | 1,422 | 23 | 1 |
| 100 | 46,990 | 24,659 | 153 | 1 |
| 1,000 | 309,340 | 298,676 | 1,279 | 10 |

The default batch window is 1 ms and full batches dispatch immediately, so a
single-key miss is dominated by that window. Backend latency, database
contention, authorization and network costs are absent.

| Scenario | ns/op | B/op | allocs/op | Backend calls/op |
| --- | ---: | ---: | ---: | ---: |
| Primed cache hit | 70 | 0 | 0 | 0 |
| 1,000 input keys, 10 unique | 1,563,630 | 35,745 | 45 | 1 |
| Parallel isolated requests, 4 input keys / 3 unique | 160,680 | 2,189 | 32 | 1 |

The separate resource benchmark uses 1,000 unique keys and a simulated 1 ms
backend delay. It sampled a peak of 20 additional goroutines during backend
execution (4,650,640 ns/op). This includes batch timers and runtime noise and
is not a universal bound. The wrapper enforces at most four concurrently
executing backend batches; unit tests also verify that limit and deduplication
under concurrent callers.

These are short, ten-iteration development measurements, not statistically
significant production capacity estimates or latency percentiles. Repeat with
`-count=3` or more on an otherwise idle host and representative backend load
before setting SLOs.

Functional gates include request/query limits, error privacy, pagination,
request isolation, metric labels and balanced in-flight counts, all four adapter
contexts, panic/cancellation behavior and race checks.
