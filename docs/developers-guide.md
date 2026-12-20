# Developer guide

## Thinking-mode retry

The `sse-guard` crate classifies the exact missing-`reasoning_content` error
and permits at most one retry for the first eligible Messages attempt. The
policy uses the existing 300-second request budget. A released SSE response
cannot be replayed. The design record is [ADR 0001](adr/0001-thinking-mode-retry.md).

`anthropic_wire::thinking_error` recognizes complete JSON error
envelopes. The SSE decoder joins data fields at a blank delimiter before
classification. `thinking::retry_first_attempt` is the pure eligibility policy and
returns a `Decision`. `stream_observer` recognizes complete, error and
incomplete outcomes after SSE release. `stream_observer::StreamSink` owns the
observer and returns a report. The guard records redacted outcomes. The Wasm adapter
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

## Envoy contract

The Messages virtual host in `surplus-envoy.yaml` sets
`include_request_attempt_count: true`. The guard reads
`x-envoy-attempt-count` in `on_http_request_headers`. Only the canonical value
`1` permits a thinking-mode retry. See the [counter names](../README.md#thinking-mode-retries)
for the stable decision and outcome fields.

The `proptest` development dependency drives `sse-guard/src/properties.rs`.
It checks identifier syntax, exact error envelopes, stable prefix decisions
and chunk-independent observation. The `stream_policy` and `diagnostic`
modules compute actions and telemetry fields without Envoy host calls.

## Module boundaries

- `budget` owns `RETRY_BUDGET_SECS` (300), `MAX_HOLD_SECS` (240) and
  `within_budget(started_at, now, budget_secs)`, moved from `classify`.
- `http_translation` owns `is_messages_path` and `messages_post`. They check
  the rewritten endpoint and HTTP method. Its `request` function combines
  that result with the attempt number and start time to build a `Request`.
  `Phase::from_headers` maps response status and content type to the
  rejection, buffered reply, held stream or pass phase.
- `sse::Decoder` produces an `Event` at each complete data delimiter for
  both held and released streams. `classify` owns `classify`, `classify_json`,
  `body_kind` and `is_error_event`. Path and time rules live outside it.
  `Prefix` distinguishes waiting and passing from a rejection `Verdict`.
- `stream_policy::Hold` checks inspection limits. `decide_body` accepts a
  translated `BodyKind` even for a header-only reply. `decide_stream` accepts
  a classified prefix. Both return typed outcomes without logging.
- `telemetry::Correlation` records decisions and outcomes with attempt and
  request identifiers. The released-stream sink can only return observations.
  It cannot rewrite a response.
