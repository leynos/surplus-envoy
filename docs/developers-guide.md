# Developer guide

## Upstream TLS

After `make build`, run `python3 -I tests/upstream_tls.py` with OpenSSL, PyYAML
and Podman. Loopback fixtures exercise P-384 and P-256 under TLS 1.2 and RSA
under TLS 1.3. An untrusted certificate and a trusted certificate for another
name must both fail verification.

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
the marker, so a partial rejection cannot trigger a legacy retry. That legacy
predicate can rewrite a 400 containing both `extra_forbidden` and `reasoning`
to 503. Other 400s that match neither the thinking-mode rule nor any legacy
predicate pass through. The Wasm marker suppresses the legacy fallback when
inspection found or could not rule out the thinking-mode rejection.
This order protects the one-retry limit when an error also matches
an older Lua rule.

The `serde_json` dependency parses the structured rejection envelope. Run the
Rust gates with `make all`. The offline Envoy integration test requires PyYAML,
Podman and VidaiMock 0.5.0 and runs with `python3 -I tests/thinking.py`. It
uses synthetic sellers only. It checks request preservation, request counts,
redacted logs and counters for retry, pass and stream outcomes.

Run the model with FizzBee 0.5.4. Copy it to a scratch directory so generated
files stay outside the checkout.

```bash
scratch=$(mktemp -d)
cp tests/Thinking.fizz "$scratch/"
(cd "$scratch" && fizz Thinking.fizz)
```

The model follows a Messages request through Wasm classification, the legacy
Lua rules, backoff and the start of another attempt. The attempt counter can
reach three if a retry rule breaks. It samples the observed clock at each
decision, including missing and backwards readings. It does not model physical
elapsed time or eventual delivery. It assumes correct event classification
and an accurate release signal from Envoy. Unrelated retryable failures are
outside the thinking-mode two-attempt bound.

With the default limits of 100 actions and two concurrent actions, FizzBee
0.5.4 explored 318 nodes and 269 unique states. All four invariants held. The
four reachability checks found successful recovery, a persistent overlapping
rejection, a pass at the inspection limit and an attempt starting after
expiry during backoff.

These independent changes to scratch copies produced the expected
counterexample:

| Change | Violated invariant |
| --- | --- |
| Remove the release check in Wasm | `NoReplayAfterRelease` |
| Allow a decision on attempt two | `Bounded` |
| Ignore the Lua marker on an eligible second overlap | `Bounded` |
| Remove the clock check in Wasm | `RespectDeadline` |
| Retry unrelated invalid input | `PreservePermanentErrors` |
| Leave a size- or time-limited overlap unmarked | `RespectDeadline` |
| Repeat that mutation with only the bound invariant | `Bounded` |

## Envoy contract

Envoy stats include counters named `surplus.<reason>.<phase>.<decision>` for
`thinking_history`, `no_sellers`, `rejected_content`, `unexplained_422` and
`non_message`. Decisions are `retry` or `pass`. Stream outcomes use
`surplus.stream_outcome.<result>`. Phases and results match the journal. Only
logs carry request IDs, attempt numbers and the `error_type` of a failed
stream. `response::ErrorType` limits that value to a short identifier. It stays
out of the counter names because the seller chooses it. The offline test reads
counters on its own loopback admin listener. The deployed configuration leaves
the admin interface disabled.

The Messages virtual host in `surplus-envoy.yaml` sets
`include_request_attempt_count: true`. The guard reads
`x-envoy-attempt-count` in `on_http_request_headers`. Only the canonical value
`1` permits a thinking-mode retry. See the stats and counters above for the
stable decision and outcome fields.

The `proptest` development dependency drives `sse-guard/src/properties.rs`.
It checks identifier syntax, exact error envelopes, stable prefix decisions
and chunk-independent observation. The `stream_policy` and `diagnostic`
modules compute actions and telemetry fields without Envoy host calls.

## Module boundaries

- `budget` owns `RETRY_BUDGET_SECS` (300), `INSPECTION_BUDGET_SECS` (240) and
  `within_budget(started_at, now, budget_secs)`, moved from `classify`.
- `http_translation` owns `is_messages_path` and `messages_post`. They check
  the rewritten endpoint and HTTP method. Its `request` function combines
  that result with the attempt number and start time to build a `Request`.
  `response_phase` maps response status and content type to the
  rejection, buffered reply, held stream or pass phase.
- `sse::Decoder` and `anthropic_wire::decode_event` decode complete SSE events
  into `EventKind` values for held and released stream handling. A buffered
  prefix may be observed again after release.
  `anthropic_wire::classify_prefix` is re-exported as `classify` and owns
  prefix classification. `anthropic_wire::body_kind` handles JSON bodies.
  `anthropic_wire::error_type` reads the type from an error event.
  The `response` module owns the decoded facts. `Prefix` distinguishes waiting and
  passing from a rejection `Verdict`.
- `buffering::Hold` checks inspection limits. `stream_policy::route_headers`
  releases a header-only stream as incomplete. `decide_body` accepts a
  translated `BodyKind` even for a header-only reply. `decide_stream` accepts
  a classified prefix. Both return typed outcomes without logging.
  `Outcome::reported_thinking` prevents duplicate diagnostics on release.
  A parse failure yields `BodyKind::Unclassified`. The guard passes it
  through. `stream_policy::suppress_fallback` chooses whether to mark the
  rejection so that Lua cannot retry it.
- `stream_observer::Observation` carries the outcome of a released stream. Its
  `error_type` is set only when the outcome is an error. `diagnostic::outcome`
  formats an observation for the journal without Envoy host calls.
- `telemetry::Correlation` records decisions and outcomes with attempt and
  request identifiers. The released-stream sink can only return observations.
  It cannot rewrite a response.
