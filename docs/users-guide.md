# User guide

## Thinking-mode retries

The proxy recognizes the exact `invalid_request_error` that says the request
must pass back `reasoning_content`. It can retry this rejection once, on the
first attempt of a Messages `POST`, when the response is an HTTP 400, a held
server-sent event (SSE) error, or a non-streaming JSON response. Unrelated 400
responses pass through. The request body is preserved and the proxy does not
create or log model reasoning.

The retry decision requires a known request start time and a whole-second Unix
clock reading at or after that start and less than 300 seconds later. Clock
adjustments affect this observed interval. Envoy backoff can start an eligible
retry after that decision window. A response already released as SSE cannot
be replayed. A repeated matching rejection passes through. The one additional
upstream attempt may be billable.

## Journal correlation

Search the journal for `thinking_history`. Its `phase` is `http_400`,
`http_200`, `held_sse` or `released_sse`. Match its request ID to Envoy's
downstream access record to find the final status and number of upstream
attempts. A `retry` decision records eligibility for replay. A later `pass`
for the same ID means a subsequent rejection passed through, including when
an SSE response retained status 200.

For a released SSE response, match `stream_outcome` with the same request ID.
`complete` means a terminal `message_stop` event was observed, `error` means
an error event was observed, and `incomplete` means the stream ended without
either. These are observed protocol outcomes. They do not prove delivery to
the client or establish provider billing.

Warnings contain no response excerpts. The access record provides the actual
attempt count. Local tests use synthetic sellers and cannot establish billing
behaviour at a provider.

Wasm passes through a Messages 400 if its inspection exceeds 64 KiB or
the hold deadline. This also suppresses legacy fallback retries. After
release the observer reads lines of up to 64 KiB without holding delivery.
Longer lines can lose specific diagnostics. Completion requires the blank
line terminating the event.
