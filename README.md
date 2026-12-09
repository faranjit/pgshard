# pgshard

A Postgres wire protocol proxy in Go. Clients connect to it and think they are
talking to Postgres. It parses the SQL, decides which shard owns the data, and
forwards the query there.

It also works as a governance layer for AI agents that talk to Postgres. Every
connection carries an agent identity, a policy decides which operations and
tables that agent may use, and every decision goes to an audit log.

**Status: experimental. Not ready for production.** There is no authentication,
no connection pooling and no transaction support yet. See
[Known limitations](#known-limitations).

## Status

Working:

- Postgres startup handshake, including the SSL request that psql sends first
- Protocol version negotiation. Clients asking for 3.2 get downgraded to 3.0
- Simple query protocol (`Q` messages)
- Shard routing for `INSERT`, `SELECT`, `UPDATE` and `DELETE`, using the real
  Postgres parser
- Fan-out for keyless SELECTs, including ORDER BY on a plain column and LIMIT
- Agent identity attached to each connection
- Per-agent policy from `pgshard.yaml`. Unknown agents are denied
- A dead shard returns an error (`08006`) and the session stays open
- A slow or paused shard fails after `query_timeout` (`57014`) instead of hanging

- Audit log: one JSON line per allow, deny or reject on stdout, with agent,
  operation, tables, shards and timing in microseconds (`duration_us`). A
  keyed query the shard rejects is still an allow, with the shard's SQLSTATE.
  A query that does not parse, or holds more than one statement, is a reject
  with a fixed reason and no SQL, because the parser's message can quote a
  literal from the query. The client still gets the full message. An empty
  query is not an error: it is an allow with no SQLSTATE, no SQL and no
  reason, because no statement was parsed, and the client gets
  `EmptyQueryResponse` then `ReadyForQuery`.
  With an OTLP endpoint set, each record is also exported as an
  OpenTelemetry log record linked to its trace
- OpenTelemetry traces for each query and each shard step, on stdout, or over
  OTLP HTTP when an endpoint is set. The query span is Ok for an allow with no
  SQLSTATE, and Error for a deny, reject, shard failure or backend error

Not working yet: everything in [Known limitations](#known-limitations).

## Quick start

Needs Go 1.26 and Docker. Two Postgres instances come up with docker compose.
Copy the example env file first:

```
cp .env.example .env
docker compose up -d
go run ./cmd/pgshard
```

The proxy listens on `:6161`. Shards run on `5432` and `5433`.

```
psql "postgresql://pgshard@localhost:6161/pgshard_dev"
```

Queries time out after 5s by default (`query_timeout` in `pgshard.yaml`). That
covers dial, startup, and reading the result. `PGSHARD_DEBUG=1` also logs the
raw SQL of each query to stderr. It is off by default.

The schema in `init/01-schema.sql` is created on both shards:

```sql
CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT NOT NULL);
```

Routing is `id % 2`, so `id=4` goes to shard0 and `id=7` goes to shard1. You can
check by querying each shard directly on 5432 and 5433.

For a direct-to-shard versus through-proxy latency and throughput comparison, run
`make bench`. The [benchmark guide](bench/README.md) has the workload and a measured baseline.

## Exporting traces and audit logs

With no OTLP endpoint set, nothing leaves the machine. Spans are printed to
stdout and audit records are JSON lines on stdout.

Set an endpoint and pgshard exports over OTLP HTTP. Any OTLP-compatible backend
works. Configuration is the standard OpenTelemetry environment variables only:

| Variable                             | Use                                |
| ------------------------------------ | ---------------------------------- |
| `OTEL_EXPORTER_OTLP_ENDPOINT`        | Base URL for traces and logs       |
| `OTEL_EXPORTER_OTLP_HEADERS`         | Auth token and other headers       |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Traces only. Full URL              |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT`   | Logs only. Full URL                |
| `OTEL_EXPORTER_OTLP_LOGS_HEADERS`    | Logs only, e.g. a separate dataset |
| `OTEL_SERVICE_NAME`                  | Defaults to `pgshard`              |

Each signal is decided on its own. Traces go over OTLP if the base or the
traces endpoint is set, and to stdout otherwise. Logs work the same way. The
audit JSON line on stdout is always written.

The exporter adds `/v1/traces` and `/v1/logs` to the base endpoint. A
per-signal endpoint is used as is, so it needs the full path, for example
`http://localhost:4318/v1/logs`.

To see what pgshard sends, start the local collector. It prints every span and
log record it receives:

```
docker compose --profile otel up -d
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 go run ./cmd/pgshard
docker compose logs -f otel-collector
```

Each audit log record carries the trace ID and span ID of the query's root
span, so a backend can open the trace from the record. If only
`OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` is set, spans still go to stdout, so the
log records in the backend carry trace IDs whose traces are not there.

## Agent identity

A client says who it is through the libpq `options` parameter:

```
-c pgshard.agent_id=billing-bot
```

Three ways to send it. The URI form needs the space and the `=` percent encoded,
because libpq splits URI query parameters on `=`:

```
psql "postgresql://pgshard@localhost:6161/pgshard_dev?options=-c%20pgshard.agent_id%3Dbilling-bot"

psql "host=localhost port=6161 dbname=pgshard_dev user=pgshard options='-c pgshard.agent_id=billing-bot'"

PGOPTIONS="-c pgshard.agent_id=billing-bot" psql "postgresql://pgshard@localhost:6161/pgshard_dev"
```

`PGOPTIONS` is the one a real agent process would use, since it sets identity
without touching the connection string the app already has.

The proxy logs the identity on connect and on every query:

```
conn=3 agent=billing-bot client=[::1]:54448 connected
conn=3 agent=billing-bot shard=shard1 query="SELECT * FROM users WHERE id = 7"
```

The name `pgshard.agent_id` has a dot in it, so Postgres accepts it as a custom
setting. The startup message replays to the shard unchanged, which means the
shard can read the identity too. This query has no table, so it runs on shard0,
like `SELECT 1`:

```sql
SELECT current_setting('pgshard.agent_id');
```

**This is attribution, not authentication.** Nothing verifies the claim. Any
client can call itself any agent. Real verification needs the proxy to hold its
own backend credentials, which is the same blocker as the auth problem below.

## Policy

Agents are a whitelist in `pgshard.yaml`. Each one lists the operations and
tables it may use. `*` means any.

```yaml
agents:
  - id: "-" # clients that send no identity
    operations: [SELECT]
    tables: [users]
  - id: billing-bot
    operations: [SELECT, INSERT]
    tables: [users]
```

The rules:

- If no agents are configured, governance is off and every query is allowed.
- If agents are configured, an agent that is not listed is denied everything.
- Only `SELECT`, `INSERT`, `UPDATE` and `DELETE` can be allowed. Anything else
  (`TRUNCATE`, `DROP`, `BEGIN`) is denied.
- One statement per message. `SELECT 1; DELETE FROM users` is rejected, so a
  second statement cannot slip past the check.
- Tables are checked anywhere in the statement: FROM, joins, subqueries,
  and the target of a write.
- `WITH` clauses are denied. A CTE name can shadow a real table name.
- Functions must be on a built-in allowlist: count, sum, min, max, avg,
  now, lower, upper, current_setting. `current_setting` is allowed only
  when the key is a string constant starting with `pgshard.` (case
  insensitive). This applies to every agent, including `*`.

A denied query gets SQLSTATE `42501` and the session stays open. The check runs
before routing, so a denied query never reaches a shard.

## Design

```
psql / agent
    |
    | Postgres wire protocol
    v
+--------------------+
|      pgshard       |
|                    |
|  identity          |
|  protocol codec    |
|  SQL parser (AST)  |
|  policy            |
|  shard router      |
|  scatter / merge   |
|  audit + traces    |
+--------------------+
    |            |
    v            v
 shard0      shard1
```

Routing and policy are two different decisions made from the same parsed
statement. That is why governance lives in this repo instead of a second one.
It reuses the wire codec, the connection handling and the parser rather than
shipping them twice. See [ARCHITECTURE.md](ARCHITECTURE.md) for the request
flow and the reasoning behind these choices.

Decisions worth knowing:

- **Real SQL parsing, not regexes.** `pg_query_go` wraps the actual Postgres
  parser, so the proxy sees the same tree Postgres would.
- **Protocol 3.0 only.** Accepting 3.2 while implementing none of it would be a
  lie, so the proxy negotiates down instead.
- **Shards are plain Postgres.** No cloud, no Kubernetes.
- **Fail before sending, not after.** If a shard is down or rejects the
  startup, the client gets an error and keeps its session. If a shard fails
  halfway through a result, the session ends, because the client may already
  hold part of a response.

## Known limitations

These are real and mostly known:

- **No authentication, either side.** The proxy sends `AuthenticationOk` to
  anyone. The shards run with `POSTGRES_HOST_AUTH_METHOD=trust` in dev. The
  proxy delays the backend connection until it knows the query, so it cannot
  answer a SCRAM challenge on the client's behalf. The fix is the proxy holding
  its own backend credentials, which is what PgBouncer and vtgate do.
- **A new backend connection per query.** Dial, replay startup, re-auth, run,
  close. This is most of the latency, and it means `BEGIN` and `COMMIT` land on
  different connections. Multi-statement transactions do not work.
- **Scatter is SELECT only.** A keyless SELECT on a table is fanned out.
  A plain `ORDER BY` is merged after each shard has sorted, and `LIMIT` cuts
  that merge. The command tag is the number of rows sent. `LIMIT` with no
  `ORDER BY` returns any n rows. `SELECT 1` goes to shard 0 so it does not
  return one row per shard. text, varchar, and char compare as bytes, so a
  non-C collation can disagree. int2, int4, and int8 compare as numbers.
  Other types are rejected. So are `ORDER BY` of an expression, an ordinal,
  or `USING`, a column that is not in the select list, `OFFSET`,
  `FETCH FIRST ... WITH TIES`, and a non-integer `LIMIT`. Aggregates
  (including nested ones), DISTINCT, GROUP BY, windows, subqueries, CTEs,
  and set operations are still rejected. A keyed `ORDER BY` is still done by
  the one shard. A shard error or timeout fails the whole query. Fan-out
  buffers every row. With a `LIMIT`, each shard returns at most that many.
  Without one, there is still no cap.
- **Routing is narrow.** `INSERT` with a literal key, and `SELECT`, `UPDATE` or
  `DELETE` with exactly `WHERE id = <int>` (or `users.id = <int>`).
  `WHERE name = 'a'` fans out. `WHERE 4 = id` is treated as keyless SELECT, and
  is rejected for UPDATE and DELETE. Changing the shard key with
  `UPDATE ... SET id = ...` is rejected, because the row would stay on the
  wrong shard.
- **Keyed statements with a subquery are rejected.**
  `UPDATE users SET name = (SELECT max(name) FROM users) WHERE id = 7` would
  read only shard1's users. A smarter rule would allow a subquery that is
  itself keyed to the same shard. Not built yet.
- **The function allowlist is strict.** `extract`, `substring` and `trim` are
  denied. There is no per-agent `functions:` list in YAML yet.
- **Policy matches bare names.** Allowing `users` also allows
  `other_schema.users`. Allowing `lower` also allows `myschema.lower`.
- **Config does not reload.** Changing `pgshard.yaml` needs a restart.
- **OTLP export is best effort.** Spans and audit records are batched and sent
  off the query path, so a slow or stopped backend does not stall queries. The
  cost is that they can be lost. A batch sent to a backend that refuses the
  connection is dropped with no retry. When the queue (2048) is full:
  - log records: the oldest are dropped, and a "dropped log records" warning
    goes to stderr.
  - spans: new spans are dropped with no warning.
  On shutdown pgshard waits at most
  5s per signal to flush, so 10s with both failing. The audit JSON line on stdout is the durable record. The log
  exporter (`otlploghttp`) is not v1 yet, so its API may still change.
- **A scatter shard error can still look like success.** When one shard
  rejects a fan-out query, the audit record has no SQLSTATE and the query
  span is Ok. The keyed path reads the shard's SQLSTATE. Scatter does not
  yet (#28).
- **An interrupted reply is Error on the span only.** If a shard or the
  client drops mid-reply, the query span is Error, but the audit record
  reads as a clean allow with no SQLSTATE (#32).
- **Simple query protocol only.** Prepared statements and the extended query
  protocol are not implemented.
- **No `BackendKeyData` or `ParameterStatus`.** `\conninfo` shows backend PID 0,
  so query cancellation cannot work at all. For a sharded proxy there is no
  single backend PID to hand out, which is a real design problem, not an
  oversight.

## Roadmap

Planned work is tracked in GitHub Issues. The `now` label is work in
progress. The `later` label waits until the cloud run is written up.

Next is a cloud run: CI/CD, infrastructure as code, and k3s on one VM.
After that, reusing backend connections is likely first. On a warm keyed
query, connecting to the shard takes about 75% of the time, and the
startup replay alone costs more than twice the query.

## Layout

```
cmd/pgshard        entry point
internal/agent     agent identity from startup options
internal/config    YAML config: listen address, shard key, shards, agents
internal/policy    per-agent allow rules
internal/protocol  wire format: messages, startup, errors
internal/proxy     listener, session, query loop
internal/query     SQL parsing: one AST walk for tables, functions and flags
internal/router    shard selection from the parsed statement
internal/scatter   fan-out and merge for keyless SELECTs
```

## Contributing

Issues and pull requests are welcome. The [contributing guide](CONTRIBUTING.md)
explains how to run the checks, verify wire changes with `psql`, discuss new
dependencies and send a pull request.

## License

Apache License 2.0. See [LICENSE](LICENSE).
