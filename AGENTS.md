# MonoTelemetry Node.js SDK

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available. The shared SDK contracts cover field precedence, propagation and delivery failures.

## Delivery diagnostics

Keep `emit` free of delivery status returns. Let `emitAsync`, `flush` and `shutdown` resolve with `void` even on delivery failure. Use `warn` from `src/diagnostics.ts` for diagnostics.

## Verification

Install dependencies with `npm ci --ignore-scripts`. Run `npm test` to compile TypeScript and run the Node.js tests. After a build, use `npm pack --ignore-scripts --dry-run` to inspect the published files.

See [CI](.github/workflows/ci.yml) for the services and environment variables used in integration tests.
