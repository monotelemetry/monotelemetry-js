# Changelog

## v0.0.2 (2026-12-28)

### Breaking changes

- Direct event fields share one input type. In strict TypeScript, narrow a caught value with `error instanceof Error` before passing `{ error }`. A top-level `Error` keeps its details under any field name.
- Terminal output omits source fields by default. Pass `{ showSource: true }` to include them. Use `JSONSink` to keep body, source and context fields separate.

### Features and fixes

- Write one event per line with `JSONSink`. Drain pending writes on shutdown and handle delayed stream errors without closing the caller's stream.
- Ignore empty context keys and preserve the values seen at emission time for asynchronous sinks.
- Skip oversized BigQuery rows without dropping neighboring rows.

## v0.0.1 (2026-12-27)

- Record events with `@monotelemetry/node` and use `scope(fields).run(work)` to carry context across asynchronous calls.
- Propagate W3C Baggage and Trace Context through HTTP and gRPC integrations.
- Send events to the terminal, databases or OpenTelemetry. Capture records from Pino, Winston and OpenTelemetry spans.
