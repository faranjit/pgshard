# Keyed-read benchmark

Run `make bench` from the repository root with Make, a POSIX shell and Docker Compose v2. The first run downloads the pinned images and Go modules. Compose starts two PostgreSQL 18.7 shards, builds the current checkout with Go 1.26.12 into a distroless image and runs pgbench 18.7 from a separate client container. A private Compose project keeps the benchmark apart from the development stack. The databases use temporary storage, and the target removes the containers, network and proxy image when it exits.

## Workload

The setup inserts 10,000 rows with even primary keys into shard0 and runs `ANALYZE`. Both connections must return row 4 before timing starts. The [pgbench script](lookup.sql) chooses an even key using a fixed random seed. With two shards, all of these queries route to shard0.

Each route gets 100 warm-up transactions. The client then runs three pairs of measurements, direct first and through pgshard second. Each measurement uses the simple query protocol, one client, one thread and 1,000 transactions with seed 42. pgbench prints the average latency and transactions per second (TPS) for each run. Its TPS figure excludes the initial client connection time.

## Example measurements

Measured on 2026-12-05 with pgshard at `849bfcc`. The host ran Docker Desktop on macOS 27.2, Docker Engine 29.5.2 and an Apple M1 Pro. The Docker VM had 10 CPUs and 7.8 GiB of memory. All six runs completed 1,000 of 1,000 transactions.

| Round | Direct latency (ms) | Direct TPS | Proxy latency (ms) | Proxy TPS |
| --- | ---: | ---: | ---: | ---: |
| 1 | 0.043 | 22,997 | 2.407 | 415 |
| 2 | 0.087 | 11,557 | 2.399 | 417 |
| 3 | 0.088 | 11,340 | 2.371 | 422 |

These measurements describe single-client keyed reads on this host. To compare revisions, run the same target on each checkout on the same machine.
