# MonoTelemetry Node.js SDK

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available.

## Documentation

- Describe each package entry point with `@packageDocumentation`. Use JSDoc on every package export and public member. Document overloads, constructors, inherited methods and methods returned by factories in the published declarations.
- Give each public function, method and constructor an `@example` with a fenced `ts` snippet. Import the published package or subpath. Await asynchronous work and shut down owned resources.
- `npm test` checks the built declarations, type-checks the examples and runs them in isolated Node.js processes. For a focused check, run `npm run build` followed by `node scripts/check-docs.mjs`.

## Async context and delivery

- Use the shared `AsyncLocalStorage` instances in `src/runtime.ts`. Bind work with `run` and check that overlapping async tasks keep their own context and emitter across `await`.
- Handle both synchronous throws and rejected promises from sinks. Report delivery failures with `warn` from `src/diagnostics.ts`. Keep application exceptions and rejections visible to the caller.
- Track writes returned by sinks until they settle. Verify that `flush()` waits for outstanding writes and that `shutdown()` drains them before closing owned resources.

## Verification

Install dependencies with `npm ci --ignore-scripts`. Run `npm test` to compile TypeScript and run the Node.js tests. After a build, use `npm pack --ignore-scripts --dry-run` to inspect the published files.

See [CI](.github/workflows/ci.yml) for the services and environment variables used in integration tests.
