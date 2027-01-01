# CLAUDE.md

Small Go service: `POST /topics/{topic}/messages` forwards the body verbatim to
Kafka (optional key in `X-Kafka-Key`) and waits for an all-ISR ack, so the HTTP
status is the real produce result. Deliberately minimal: no auth, no batching.
API and config are documented in `README.md`; design rationale in `docs/superpowers/specs/`.

## Commands

```bash
go test -race ./...                                     # unit tests, no deps
go vet ./... && gofmt -l .                              # should print nothing
docker compose -f compose.ci.yaml up -d --wait kafka    # broker on localhost:9092
go test -race -tags=integration ./internal/producer/    # needs that broker
```

## Layout

`cmd/app/main.go` wires `internal/config` (env vars) → `internal/producer`
(franz-go) → `internal/server` (HTTP). `server` declares the `Producer` interface
and never imports `producer`; add methods the handlers need to that interface.

## Easy to break

- Register routes as `mux.Handle(pattern, route(h))`. Without `route(...)` the
  handler's body is replaced by a JSON error.
- `produceErrorStatus` maps errors: unknown topic 404, too large 413, timeout 504,
  everything else 502. An expired `KAFKA_PRODUCE_TIMEOUT` is `kgo.ErrRecordTimeout`,
  not `context.DeadlineExceeded`.
- Keep `UniformBytesPartitioner`: the default pins keyless records to one partition.
- Topics are never auto-created; tests must create their own.
- franz-go's batch cap (1,000,012 bytes) is below the 1 MiB `BRIDGE_MAX_BODY_BYTES`
  default, so it is the effective limit.
- Delivery is at-least-once: a client retry after a timeout can duplicate.

## Conventions

- Standard library first; franz-go is the only substantive dependency.
- Write the failing test first. Commit prefixes: `feat:`, `fix:`, `test:`, `docs:`, `ci:`.
- `main` requires a PR with passing checks. Don't push to it directly, even if
  your account can bypass the rule.
- API changes must update `openapi.yaml`; CI fails on any lint warning.

## Dependency bumps

Read the upstream diff, not just the changelog: franz-go patch releases can change
produce behavior. To compare versions without Docker, use `franz-go/pkg/kfake` in a
scratch copy, with the same kfake commit on both sides. Repeat timing-sensitive
tests; single runs of broker-outage tests have been misleading.

## Releasing

1. In a PR, bump the version in `README.md` (two places) and `openapi.yaml`.
2. After merge, wait for CI on `main`, then push a signed annotated tag `X.Y.Z`
   (no `v`) on that commit. The tag message becomes the top of the release notes.
3. The tag triggers `release.yml`: GHCR image first, then the GitHub release.
