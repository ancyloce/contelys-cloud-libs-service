# Shared Service Library

The shared service library (`github.com/ancyloce/contelys-cloud-libs-service`) provides common Go infrastructure packages imported by Contelys Cloud **deployables**. It holds no domain logic and is not deployed on its own.

## Packages

| Package | Responsibility |
| --- | --- |
| `barrier` | **Write barrier** for **registered domain services**: `goose` migrations, `READ COMMITTED` transaction `Check` against stored **minimum authority versions**, and HTTP `Handler` for `PUT /internal/v1/minimum-authority-versions/{kind}/{id}` |
| `config` | Generic YAML configuration loader (`Store[T]`, `Snapshot[T]`) with revision/SHA-256 digest tracking, custom validation, and allowlisted live reload (`Watch`/`Reload`, returning `ErrRestartRequired` on non-live changes) |
| `database` | Sizes a domain service's `pgxpool` by the connection budget of ADR 0036 (`PoolConfig`): 10 connections in all, one fewer in the pool beside River's listening connection; refuses an address that sets `pool_max_conns` |
| `health` | HTTP `Handler` serving `GET /livez`, `GET /readyz` (concurrent checks with a 1s deadline and required vs. advisory flags), and `GET /revision` |
| `idempotency` | HTTP `Idempotency-Key` middleware and PostgreSQL-backed claim/response store for create `POST`s, with `goose` migrations and retention cleanup |
| `inbox` | At-least-once Kafka event consumer (CloudEvents headers) committing each event's effect atomically with its PostgreSQL inbox marker, plus dead-letter handling, retention, lag metrics, and tracing |
| `jobqueue` | River job queue setup over a deployable's PostgreSQL pool (`pgx/v5` + `goose` migrations), per-queue concurrency, leader-elected non-overlapping periodic jobs, and OpenTelemetry instrumentation |
| `outbox` | Transactional outbox (`Write` inside the caller's `pgx.Tx` with UUIDv7 IDs, Protobuf payloads, and W3C trace context) and advisory-locked Kafka `Relay` with CloudEvents headers and `outbox.lag` metric |
| `roles` | Organization Access role-lookup client with read caching, fresh checks for protected writes returning membership authority versions for `barrier`, and `Role.AtLeast` checks |
| `telemetry` | W3C Trace Context setup (`otelhttp` `Handler` and `Transport`, whose spans name the route of the shared operation in place of a path that names a principal) and JSON `slog.Logger` attaching `trace_id` and `span_id` from context |
| `tokens` | Verifies Identity-issued **internal tokens** and **workload tokens** against cached JWKS (`Verifier`, HTTP middleware) and acquires/renews outbound workload tokens per target (`Holder`) |

## Usage & Conventions

- **Versioned consumption**: Deployables require a tagged release of `github.com/ancyloce/contelys-cloud-libs-service` in their `go.mod` (no local `replace` directives; `go.work` is never committed).
- **Go version & stack**: Targets Go `1.27.0` (see [go.mod](go.mod)) over `pgx/v5`, `goose/v3`, `river`, `franz-go`, `go-jose/v4`, Protobuf, and OpenTelemetry.
- **Starter template (`template/`)**: A separate nested Go module (`github.com/ancyloce/contelys-cloud-libs-service/template`) under `template/` provides a minimal deployable skeleton wiring `config`, `telemetry`, and `health`. The `lint` target runs [tools/template-version.sh](tools/template-version.sh) to verify that [template/go.mod](template/go.mod) pins this repository's latest `v*` tag — update `template/go.mod` whenever tagging a new library version.

## Development & Verification

From the **parent repository** root (targets defined in [project.json](project.json)):

```sh
npx nx run libs-service:lint  # go vet, gofmt, template go vet, tools/template-version.sh
npx nx run libs-service:test  # package tests (including template/; uses testcontainers-go & kfake)
npx nx run libs-service:build # compile check for library and template/
```

Standalone inside this **sub-repository**:

```sh
GOWORK=off go test ./...
(cd template && GOWORK=off go test ./...)
GOWORK=off go vet ./...
(cd template && GOWORK=off go vet ./...)
GOWORK=off go build -o /dev/null ./...
(cd template && GOWORK=off go build -o /dev/null ./...)
bash tools/template-version.sh
```

### Directory Layout

- `barrier/`, `config/`, `database/`, `health/`, `idempotency/`, `inbox/`, `jobqueue/`, `outbox/`, `roles/`, `telemetry/`, `tokens/` — Exported packages and their `*_test.go` suites.
- `internal/` — Unexported helpers shared across packages (and `roles/internal/gen/` for the generated Organization Access client).
- `template/` — Separate Go module with the deployable starter template (`cmd/template/`, `internal/interfaces/httpapi/`).
- `tools/` — Repository checks (`template-version.sh`), and `delivery-model/`, a TLA+ model of event delivery from the outbox to the inbox that `bash tools/delivery-model/check.sh` checks with TLC (needs Java 11 or later).

## Related Documents

Paths below resolve in a parent-repository checkout (some design and glossary files are not committed to this sub-repository):

- `docs/LAYOUT.md` — Repository layout, versioning, and Nx target conventions (parent repository).
- `GLOSSARY.md` — Canonical domain terminology (parent repository).
- `CODING_STANDARDS.md` — Go coding and testing standards (parent repository).
