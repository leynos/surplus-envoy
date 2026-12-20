# ADR 0001: Bounded thinking-mode retry

## Status

Proposed

## Decision

For a Messages request, recognize only the exact `invalid_request_error` that
requires passing back `reasoning_content`. Permit one replay on the first
upstream attempt when the request start time is known and the observed
whole-second Unix time is within the existing 300-second budget. Preserve the
request body. Do not retry after an SSE response has been released.

Wasm marks a matched HTTP rejection with `x-surplus-thinking-checked`. The
later Lua filter consumes and removes this header before evaluating its
broader legacy rules. This keeps overlapping legacy matches from triggering
an additional replay.

The Envoy retry policy performs the replay after a status rewrite.
Envoy owns attempt counting. The guard relies on the virtual host setting
`include_request_attempt_count` to replace `x-envoy-attempt-count`.

## Consequences

A missing or invalid attempt header prevents a thinking-mode retry.
A repeated rejection passes through, and one extra upstream request may incur
a charge. Clock adjustments affect the observed budget. Backoff may begin an
eligible retry after the decision window. Released-stream logs report the
observed terminal protocol outcome but cannot establish client delivery or
provider billing.
