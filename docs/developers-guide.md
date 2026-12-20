# Developer guide

## Thinking-mode retry

The `sse-guard` crate classifies the exact missing-`reasoning_content` error
and permits at most one retry for the first eligible Messages attempt. The
policy uses the existing 300-second request budget. A released SSE response
cannot be replayed. The design record is [ADR 0001](adr/0001-thinking-mode-retry.md).

`anthropic_wire::thinking_error` recognizes complete JSON and SSE error
envelopes. `thinking::retry_thinking` is the pure eligibility policy and
returns a `Decision`. `stream_observer` recognizes complete, error and
incomplete outcomes after SSE release. `telemetry::StreamSink` owns the
observer and emits redacted, request-correlated outcomes. The Wasm adapter
classifies the response, applies retry decisions before release and reports
released-stream outcomes afterward.

For HTTP 400 responses, Wasm marks a matched rejection with
`x-surplus-thinking-checked`. The Lua upstream filter runs later on each
attempt, consumes and removes this marker before applying its broader legacy
400 rules. An incomplete inspection at the size or time limit also sets
the marker, so a partial rejection cannot trigger a legacy retry.
This order protects the one-retry limit when an error also matches
an older Lua rule.

The `serde_json` dependency parses the structured rejection envelope. Run the
Rust gates with `make all`. The offline Envoy integration test requires
PyYAML, Podman and VidaiMock 0.5.0 and runs with
`python3 -I tests/thinking.py`. The retry model requires FizzBee 0.5.4 and runs
with `fizz Thinking.fizz` in a scratch copy of the tests directory.
See the [README](../README.md)
for its scratch-directory example and model scope.
