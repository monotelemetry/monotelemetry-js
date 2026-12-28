# MonoTelemetry Node.js SDK

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available.

## Documentation

- Keep the [README](README.md) runnable from a fresh project. Show installation, two related events, how to verify terminal output, a task boundary, sink selection and shutdown. Link to the SDK guide for integrations.
- Use the same upload and indexing example as the other SDKs and the website. Show an explicit sink, identify fields shared across events and explain when the language captures context.
- Document caller-visible behavior at the public API. Include required imports, setup and cleanup in examples. Use only public entry points. Keep examples offline and make any required external client explicit.
- Describe each package entry point with `@packageDocumentation`. Use JSDoc on every package export and public member. Document overloads, constructors, inherited methods and methods returned by factories in the published declarations.
- Give each public function, method and constructor an `@example` with a fenced `ts` snippet. Import the published package or subpath. Await asynchronous work and shut down owned resources.
- `npm test` checks the built declarations, type-checks the examples and runs them in isolated Node.js processes. For a focused check, run `npm run build` followed by `node scripts/check-docs.mjs`.

## Delivery diagnostics

Use `warn` from `src/diagnostics.ts`.

## Verification

Install dependencies with `npm ci --ignore-scripts`. Run `npm test` to compile TypeScript and run the Node.js tests. After a build, use `npm pack --ignore-scripts --dry-run` to inspect the published files.

See [CI](.github/workflows/ci.yml) for the services and environment variables used in integration tests.
