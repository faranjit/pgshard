# Build stage: Go toolchain and gcc for cgo (pg_query_go). Not shipped.
FROM golang:1.26.12-trixie@sha256:d4ca7b1da911392371dfaa6475e733b7a6426da36ab8d28ccc7b0899c8191cf9 AS build
WORKDIR /src
# Modules first, so code changes do not re-download dependencies.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 go build -trimpath -buildvcs=false -o /out/pgshard ./cmd/pgshard

# Runtime: glibc and CA certs only. No OpenSSL (Go does its own TLS), no shell, non-root.
FROM gcr.io/distroless/base-nossl-debian13:nonroot@sha256:4006ac92504be607b70de01d1f64f38288c69fcd8faa820f6d3aed266ea32ac5
COPY --from=build /out/pgshard /pgshard
COPY bench/pgshard.yaml /etc/pgshard/pgshard.yaml
ENTRYPOINT ["/pgshard", "-config", "/etc/pgshard/pgshard.yaml"]
