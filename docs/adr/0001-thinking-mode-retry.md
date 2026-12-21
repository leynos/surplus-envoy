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

## Adapter responsibilities

The Wasm guard owns the Envoy callback context. Keep reads of the current
response buffer and changes to the held status in that context. Moving these
operations into policy would give the policy access to a response after
release. The guard reads released bytes in bounded slices and forwards them
to the sink. The sink returns observations without access to the host.
Only the guard applies a retry decision, and only before release. Budget
checks, header translation and decisions remain independently testable.
