# Keyed-read benchmark

Run `make bench` from the repository root with Make, a POSIX shell and Docker Compose v2. The first run downloads the pinned images and Go modules. Compose starts two PostgreSQL 18.7 shards, builds the current checkout with Go 1.26.5 and runs pgbench 18.7 from a separate client container. A private Compose project keeps the benchmark apart from the development stack. The databases use temporary storage, and the target removes the containers and network when it exits.

## Workload

The setup inserts 10,000 rows with even primary keys into shard0 and runs `ANALYZE`. Both connections must return row 4 before timing starts. The [pgbench script](lookup.sql) chooses an even key using a fixed random seed. With two shards, all of these queries route to shard0.

Each route gets 100 warm-up transactions. The client then runs three pairs of measurements, direct first and through pgshard second. Each measurement uses the simple query protocol, one client, one thread and 1,000 transactions with seed 42. pgbench prints the average latency and transactions per second (TPS) for each run. Its TPS figure excludes the initial client connection time.

## Example measurements

Measured on 2026-12-02 with pgshard at `58da0ce`. The host ran Docker Desktop on Windows with the WSL2 Linux backend, Docker Engine 29.7.2 and an AMD Ryzen 7 7840H. The Docker VM had 16 logical CPUs and 15.2 GiB of memory. All six runs completed 1,000 of 1,000 transactions.

| Round | Direct latency (ms) | Direct TPS | Proxy latency (ms) | Proxy TPS |
| --- | ---: | ---: | ---: | ---: |
| 1 | 0.202 | 4,960 | 4.988 | 200 |
| 2 | 0.224 | 4,464 | 5.739 | 174 |
| 3 | 0.223 | 4,476 | 6.190 | 162 |

These measurements describe single-client keyed reads on this host. To compare revisions, run the same target on each checkout on the same machine.
