# surplus-envoy

*A local Envoy proxy that quietly retries the Surplus Intelligence failures
Claude Code would otherwise give up on.*

Claude Code talks to `http://127.0.0.1:4000`; the proxy forwards each request
to `https://api.surplusintelligence.ai/anthropic/` and retries the responses
that a second attempt usually fixes.

> **This is a worked example, not an installable tool.** It is written for
> Rocky Linux 10, running as a rootless Podman container through Quadlet and
> a systemd user unit. It is not packaged, and installing it as-is is not
> supported. To use it, point Claude, Codex or a similar coding agent at this
> repository and ask it to adapt the setup to your own system.

______________________________________________________________________

## Why surplus-envoy?

Surplus routes each request to one of many backends, and some failures depend
only on which backend answered. Claude Code ends the turn on the first one.
The proxy retries these, with jittered exponential backoff from 2 s to 30 s
and up to 20 retries, about four and a half minutes on average:

- **Transient errors**: any 5xx, connection failures, `404` and `429`.
- **Rejected `reasoning` field**: a `400` whose body names `extra_forbidden`
  and `reasoning`, from a backend that rejects the field Surplus itself adds.
- **List-form message content**: a `400` with `string_type` and
  `Input should be a valid string`, from a backend that accepts a message's
  `content` only as a plain string.
- **Thinking history rejection**: one retry for the specific
  `invalid_request_error` saying that `reasoning_content` must be passed
  back in thinking mode. The same tool conversation can succeed unchanged
  against a different simulated backend. Live logs cannot establish which
  seller rejected it or whether a real replay will succeed.
- **No available sellers**: Surplus answers `200 text/event-stream` straight
  away, sends heartbeats while it looks for a seller, and only then reports
  "No available sellers" as the first event. By then the status line has gone,
  so an ordinary retry policy cannot act on it.
- **A reply that is not a Message**: when its stream fails, Claude Code
  retries once without streaming. Surplus has answered that request with
  `200 application/json` and a body that is not a Message, which Claude Code
  rejects as "body is JSON but not a Message". The filter holds the reply
  until its body shows `"type":"message"`, and turns a complete body without
  one, including an empty one, into a `503`.

An unrelated `400`, such as an over-long prompt, still fails immediately.

______________________________________________________________________

## How it runs on Rocky 10

The steps below are reference material: they record how the proxy is built
and run on the Rocky Linux 10 host it was written for. Treat them as a
starting point for your coding agent rather than as install instructions.

### Requirements

- Rootless Podman with Quadlet support (systemd user services).
- Rust with the `wasm32-wasip1` target: `rustup target add wasm32-wasip1`.
  The crate uses the 2024 edition.
- `make`.

### Build the filter

```bash
make build
```

This compiles the `sse-guard` Wasm filter to
`sse-guard/target/wasm32-wasip1/release/sse_guard.wasm`.

### Install and start the user service

The quadlet mounts the config and filter from `~/.config`, so copy all three
files into place:

```bash
cp surplus-envoy.yaml ~/.config/surplus-envoy.yaml
cp sse-guard/target/wasm32-wasip1/release/sse_guard.wasm \
  ~/.config/surplus-sse-guard.wasm
mkdir -p ~/.config/containers/systemd
cp surplus-retry.container ~/.config/containers/systemd/
systemctl --user daemon-reload
systemctl --user start surplus-retry
```

The container publishes port 4000 on `127.0.0.1` only. Its `[Install]`
section has `WantedBy=default.target`, so the service also starts with your
user session. After changing the config or filter, copy it again and run
`systemctl --user restart surplus-retry`.

### Point Claude Code at the proxy

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:4000
claude
```

Keep supplying your Surplus credentials as you do now: the proxy forwards
authentication headers unchanged and does not log them. Envoy sets
`x-envoy-attempt-count` on each upstream attempt.

### Read the logs

```bash
journalctl --user -u surplus-retry
```

The container logs to the journal, so the logs survive container restarts.
Envoy writes one JSON record per Claude Code request (`"kind":"downstream"`)
and one per upstream attempt (`"kind":"upstream"`), so retries are easy to
count. Each rewritten or passed-through error is also logged as a warning.

______________________________________________________________________

## How it works

- **Retry policy**: the route in `surplus-envoy.yaml` retries on `5xx`,
  `connect-failure`, `404` and `429`. The cluster allows up to 256 concurrent
  retries, since Envoy's default of 3 left most outage `404`s unretried.
- **Lua upstream filter**: runs on every attempt before the router's retry
  decision. It reads only `400` bodies and rewrites the older backend-specific
  rejections above to `503`, so the `5xx` policy retries them. It asks for
  `identity` encoding so a compressed body cannot hide the match.
- **`sse-guard` Wasm filter**: for a `200 text/event-stream` response it holds
  the headers and buffers heartbeats until the first `data:` line. A
  recognised transient error becomes a `503` before release. At most
  64 KiB is held by Wasm. On the Messages endpoint the guard also inspects
  plain `400` responses and non-streaming `200 application/json` replies.
  A complete non-Message reply normally becomes a `503`.

### Thinking-mode retries

The guard reads the error envelope without changing the request or inventing
reasoning. Only the first attempt of a Messages POST can trigger this retry.
The decision uses whole Unix seconds. A missing start time, a clock reading
before request start or an observed elapsed time of 300 seconds or more
prevents a rewrite. Clock adjustments can change the observed interval.
Backoff can take an eligible retry past the decision deadline.

A second identical rejection passes through, including one wrapped in a JSON
`200`. Other retry rules still share the route budget. Wasm marks a matched
HTTP rejection with `x-surplus-thinking-checked`. Lua consumes and removes
that internal header before its broader rules can act on extra fields in the
same rejection. A released stream cannot be replayed. A rejection can cost
one extra upstream request. Local tests cannot measure billing.

Look for `thinking_history` in the journal. The phase identifies `http_400`,
`http_200`, `held_sse` or `released_sse`. A `retry` decision makes the
response eligible for replay. Join its request ID to the downstream access
record for the actual attempt count and status. A later `pass` for that ID
indicates another rejection, even if SSE retained status 200. Warnings omit
body excerpts. For a released stream, match the same request ID to
`stream_outcome`. A terminal `message_stop` indicates completion, an error
event indicates failure and a stream ending without either is incomplete.
This measures the observed protocol outcome. It cannot confirm delivery to
the client or provider billing.

______________________________________________________________________

## Development

The Makefile wraps the gates. Run them all before committing:

```bash
make all
```

| Target      | What it does                                               |
| ----------- | ---------------------------------------------------------- |
| `build`     | Build the Wasm filter (release, `wasm32-wasip1`)           |
| `test`      | Run the classifier unit tests                              |
| `lint`      | Run Clippy on the host and Wasm builds, denying warnings   |
| `fmt`       | Format the Rust sources                                    |
| `check-fmt` | Check Rust formatting                                      |
| `validate`  | Validate `surplus-envoy.yaml` with the built filter        |
| `clean`     | Remove the Cargo build output                              |

*Table 1: Makefile targets.*

`validate` runs Envoy's own config check inside the
`docker.io/envoyproxy/envoy:v1.39.6` image, the same image the quadlet uses.
`make all` runs `check-fmt`, `lint`, `test`, `build` and `validate`.

______________________________________________________________________

### Reproduce the thinking-mode failure offline

After `make all`, run `python3 -I tests/thinking.py` with PyYAML, Podman
and VidaiMock 0.5.0. The test creates a loopback listener and substitutes a
scripted upstream for Surplus. It checks the same submitted tool history
on every attempt, final output, redacted warnings and request counts.
The first synthetic seller can reject the same payload the second accepts.
Persistent failures, unrelated validation errors and late errors test the
limits of this workaround. No provider account is used.

Run the abstract retry model with FizzBee 0.5.4 from the repository root.
Use a scratch copy to keep generated files outside the checkout.

```bash
scratch=$(mktemp -d)
cp tests/Thinking.fizz "$scratch/"
(cd "$scratch" && fizz Thinking.fizz)
```

### What the model checks

The model follows one Messages request through Wasm classification, the
legacy Lua rules, backoff and the start of another attempt. The attempt
counter can reach three if a retry rule breaks. The model samples the
observed clock independently at each decision, including missing and
backwards readings. It makes no claim about physical elapsed time or
eventual delivery. It assumes correct event classification and an accurate
release signal from Envoy. The wire tests exercise those boundaries
separately. Unrelated retryable failures are outside the two-attempt bound.

With the default limits of 100 actions and two concurrent actions,
FizzBee 0.5.4 explored 288 nodes and 242 unique states. All four invariants
held. The three reachability checks found successful recovery, a persistent
overlapping rejection and an attempt starting after expiry during backoff.

The following independent changes to scratch copies each produced the
expected counterexample.

| Change | Violated invariant |
| --- | --- |
| Remove the release check in Wasm | `NoReplayAfterRelease` |
| Allow a decision on attempt two | `Bounded` |
| Ignore the Lua marker on an eligible second overlap | `Bounded` |
| Remove the clock check in Wasm | `RespectDeadline` |
| Retry unrelated invalid input | `PreservePermanentErrors` |

## Licence

ISC — see [LICENSE](LICENSE) for details.

______________________________________________________________________

## Contributing

Spotted a new Surplus failure that a retry would fix? Contributions are
welcome. Please include the response that triggered it (with credentials
removed) and make sure `make all` passes.
