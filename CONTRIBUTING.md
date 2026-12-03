# Contributing to pgshard

If a change needs a new dependency, open an issue first and explain why the existing dependencies or the standard library are insufficient.

## Run the checks

Start from a fork of the current `main` branch. Use the Go version declared in [go.mod](go.mod) or newer, and have a C compiler available. The PostgreSQL parser uses cgo.

From the repository root, run:

```sh
go test ./...
go vet ./...
```

Format changed Go files with `gofmt`. For changes to cancellation, connection handling or concurrency, also run `go test -race ./...`. CI runs Staticcheck as well. Use the version pinned in [the CI workflow](.github/workflows/ci.yml) before running `staticcheck ./...`.

## Check wire changes with psql

Start the two development shards with the sample environment, then start the proxy in the foreground:

```sh
docker compose --env-file .env.example up -d shard0 shard1
go run ./cmd/pgshard
```

In a second terminal, connect through the proxy using the database and user from [.env.example](.env.example). For example, these queries exercise a keyed read and a scatter read under the read-only policy for an unidentified client:

```sh
psql -X -v ON_ERROR_STOP=1 "host=localhost port=6161 user=pgshard dbname=pgshard_dev sslmode=disable" \
  -c 'SELECT id FROM users WHERE id = 4' \
  -c 'SELECT id FROM users ORDER BY id LIMIT 2'
```

An empty `users` table is sufficient for this connectivity check. Also exercise the query or client behavior your patch changes. Include the SQL and the result you observed in the PR. Stop the foreground proxy with Ctrl+C, then run `docker compose --env-file .env.example down` to stop the development shards.

## Open a pull request

Create a topic branch, commit the change and its regression test when applicable, and push the branch to your fork. Open a pull request against `faranjit/pgshard:main`. Link the issue, explain the observable difference, and list the checks you ran so a reviewer can repeat them.
