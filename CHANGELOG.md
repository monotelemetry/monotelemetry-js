# Changelog

## v0.0.1 (2026-12-27)

- Record events with `@monotelemetry/node` and use `scope(fields).run(work)` to carry context across asynchronous calls.
- Propagate W3C Baggage and Trace Context through HTTP and gRPC integrations.
- Send events to the terminal, databases or OpenTelemetry. Capture records from Pino, Winston and OpenTelemetry spans.
