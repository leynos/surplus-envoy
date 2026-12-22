"""Exercise the actual Envoy filters with synthetic VidaiMock sellers."""

import copy
import http.client
import json
import re
import shutil
import socket
import subprocess
import tempfile
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeAlias
from uuid import uuid4

import yaml

Record: TypeAlias = dict[str, Any]
Outcomes: TypeAlias = list[tuple[str, str, str]]
Decisions: TypeAlias = list[tuple[str, str, str]]
Mock: TypeAlias = subprocess.Popen[bytes]

ROOT = Path(__file__).resolve().parents[1]
ERROR = json.dumps(
    {
        "type": "error",
        "error": {
            "type": "invalid_request_error",
            "message": "The `reasoning_content` in the thinking mode must be passed back "
            "to the API. (request_id: 00000000-0000-0000-0000-000000000001).",
        },
        "request_id": "private-marker",
    }
)
START = 'event: message_start\ndata: {"type":"message_start","message":{"id":"msg_test"}}\n\n'
FAIL = f"event: error\ndata: {ERROR}\n\n"
GENERIC_ERROR = (
    'event: error\ndata: {"type":"error","error":{"type":"api_error",'
    '"message":"synthetic seller error"}}\n\n'
)
OVERLAP = json.loads(ERROR)
OVERLAP["error"]["detail"] = [
    {"type": "extra_forbidden", "loc": ["body", "reasoning_content"]}
]
OVERLAP_ERROR = json.dumps(OVERLAP)
ESCAPED = OVERLAP_ERROR.replace("reasoning_content", r"reasoning\u005fcontent")
DEEP_MESSAGE = (
    '{"type":"message","content":[{"type":"tool_use","input":{"deep":'
    + "[" * 160
    + "0"
    + "]" * 160
    + "}}]}"
)
NESTED = json.dumps({"detail": {"type": "message"}, **json.loads(ERROR)})
MALFORMED = json.dumps({"detail": "No available sellers", **json.loads(ERROR)})
LARGE_ERROR = json.dumps({**OVERLAP, "padding": "x" * 70000})
ACCEPT_BODY = json.dumps(
    {
        "id": "msg_test",
        "type": "message",
        "content": [{"type": "text", "text": "synthetic accepted"}],
    }
)
PROVIDER = """
name: synthetic-sellers
matcher: "^/anthropic/v1/messages"
priority: 100
response_body: '{"type":"message"}'
scenarios:
  dir: sellers
  key: >-
    {%- set sc = headers["x-scenario"] -%}
    {%- set n = headers["x-envoy-attempt-count"] | default(value="1") | int -%}
    {%- if sc is ending_with("generic-once") and n > 1 -%}generic{%- elif sc is ending_with("incomplete-once") and n > 1 -%}incomplete{%- elif sc is ending_with("once") and n > 1 -%}ok{%- else -%}{{ sc }}{%- endif -%}
stream: { enabled: true, frame_format: raw }
"""


@dataclass(frozen=True)
class Scenario:
    name: str
    stream: bool
    status: int
    attempts: int
    outcome: str | None = None
    decisions: tuple[tuple[str, str], ...] = ()
    error_type: str = ""


SCENARIOS = (
    Scenario("ok", False, 200, 1),
    Scenario("deep", False, 200, 1),
    Scenario("once", False, 200, 2, decisions=(("http_400", "retry"),)),
    Scenario(
        "once",
        True,
        200,
        2,
        "complete",
        (("held_sse", "retry"),),
    ),
    Scenario(
        "always",
        False,
        400,
        2,
        decisions=(("http_400", "retry"), ("http_400", "pass")),
    ),
    Scenario(
        "always",
        True,
        200,
        2,
        "error",
        (("held_sse", "retry"), ("held_sse", "pass")),
        "invalid_request_error",
    ),
    Scenario(
        "escaped",
        False,
        400,
        2,
        decisions=(("http_400", "retry"), ("http_400", "pass")),
    ),
    Scenario(
        "encoded",
        False,
        200,
        2,
        decisions=(("http_200", "retry"), ("http_200", "pass")),
    ),
    Scenario(
        "nested", False, 200, 2, decisions=(("http_200", "retry"), ("http_200", "pass"))
    ),
    Scenario("malformed", True, 200, 1, "error", error_type="<missing>"),
    Scenario("large", False, 400, 1),
    Scenario("invalid", False, 400, 1),
    Scenario(
        "wrapped",
        False,
        200,
        2,
        decisions=(("http_200", "retry"), ("http_200", "pass")),
    ),
    Scenario("legacy-once", False, 200, 2),
    Scenario(
        "overlap",
        False,
        400,
        2,
        decisions=(("http_400", "retry"), ("http_400", "pass")),
    ),
    Scenario(
        "generic-once",
        True,
        200,
        2,
        "error",
        (("held_sse", "retry"),),
        "api_error",
    ),
    Scenario(
        "incomplete-once",
        True,
        200,
        2,
        "incomplete",
        (("held_sse", "retry"),),
    ),
    Scenario(
        "late",
        True,
        200,
        1,
        "error",
        (("released_sse", "pass"),),
        "invalid_request_error",
    ),
)

EXPECTED_BODIES = {
    "always": ERROR,
    "invalid": ERROR.replace("thinking mode", "wrong mode"),
    "wrapped": ERROR,
    "overlap": OVERLAP_ERROR,
    "large": LARGE_ERROR,
    "nested": NESTED,
    "deep": DEEP_MESSAGE,
    "escaped": ESCAPED,
    "encoded": ESCAPED,
}


def _fixtures(folder: Path) -> None:
    """Write the scripted seller scenarios."""
    (folder / "providers").mkdir()
    (folder / "providers/sellers.yaml").write_text(PROVIDER)
    cases = folder / "scenarios/sellers"
    cases.mkdir(parents=True)
    for name in ("once", "always"):
        (cases / f"{name}.body").write_text(ERROR)
        (cases / f"{name}.status").write_text("400")
        (cases / f"stream-{name}.sse").write_text(": heartbeat\n\n" + FAIL)
    (cases / "wrapped.body").write_text(ERROR)
    (cases / "legacy-once.body").write_text('{"error":"extra_forbidden: reasoning"}')
    (cases / "legacy-once.status").write_text("400")
    (cases / "escaped.body").write_text(ESCAPED)
    (cases / "escaped.status").write_text("400")
    (cases / "encoded.body").write_text(ESCAPED)
    (cases / "deep.body").write_text(DEEP_MESSAGE)
    (cases / "nested.body").write_text(NESTED)
    (cases / "malformed.sse").write_text(
        f"event: error\ndata: {MALFORMED}\ndata: junk\n\n"
    )
    (cases / "large.body").write_text(LARGE_ERROR)
    (cases / "large.status").write_text("400")
    (cases / "overlap.body").write_text(OVERLAP_ERROR)
    (cases / "overlap.status").write_text("400")
    (cases / "invalid.body").write_text(ERROR.replace("thinking mode", "wrong mode"))
    (cases / "invalid.status").write_text("400")
    (cases / "late.sse").write_text(START + ":vidai-delay 80\n" + FAIL)
    (cases / "generic-once.sse").write_text(": heartbeat\n\n" + FAIL)
    (cases / "generic.sse").write_text(START + GENERIC_ERROR)
    (cases / "incomplete-once.sse").write_text(": heartbeat\n\n" + FAIL)
    (cases / "incomplete.sse").write_text(
        START + 'event: content_block_delta\ndata: {"type":"content_block_delta"}\n\n'
    )
    (cases / "ok.body").write_text('{"type":"message","id":"msg_test","content":[]}')
    (cases / "ok.sse").write_text(
        START + 'event: message_stop\ndata: {"type":"message_stop"}\n\n'
    )


def _fixed_profile(folder: Path, status: int, response_body: str) -> None:
    """Write a fixed seller profile independent of the attempt count."""
    providers = folder / "providers"
    providers.mkdir(parents=True)
    provider = {
        "name": "fixed-seller",
        "matcher": "^/anthropic/v1/messages",
        "priority": 100,
        "response_body": response_body,
        "status_code": str(status),
    }
    (providers / "fixed.yaml").write_text(yaml.safe_dump(provider))


def _endpoint(port: int) -> Record:
    """Describe a loopback cluster endpoint."""
    return {
        "endpoint": {
            "address": {"socket_address": {"address": "127.0.0.1", "port_value": port}}
        }
    }


def _config(
    folder: Path, listener: int, scripted: int, fixed_sellers: tuple[int, int]
) -> int:
    """Adapt the production filters for a local test."""
    resources = yaml.safe_load((ROOT / "surplus-envoy.yaml").read_text())[
        "static_resources"
    ]
    server = resources["listeners"][0]
    server["address"]["socket_address"] = {
        "address": "127.0.0.1",
        "port_value": listener,
    }
    hcm = server["filter_chains"][0]["filters"][0]["typed_config"]
    host = hcm["route_config"]["virtual_hosts"][0]
    host["routes"][0]["route"]["retry_policy"]["retry_back_off"] = {
        "base_interval": "0.010s",
        "max_interval": "0.020s",
    }
    cluster = resources["clusters"][0]
    # Envoy runs upstream response filters in reverse order. Wasm must
    # decide before Lua considers legacy matches.
    options = next(iter(cluster["typed_extension_protocol_options"].values()))
    names = [f["name"] for f in options["http_filters"]]
    assert names.index("envoy.filters.http.lua") < names.index(
        "envoy.filters.http.wasm"
    ), "Lua must run after Wasm on responses"
    del cluster["transport_socket"]
    cluster["type"] = "STATIC"
    cluster["load_assignment"]["endpoints"][0]["lb_endpoints"] = [_endpoint(scripted)]

    fixed_cluster = copy.deepcopy(cluster)
    fixed_cluster["name"] = "fixed_sellers"
    fixed_cluster["lb_policy"] = "ROUND_ROBIN"
    fixed_cluster["load_assignment"]["cluster_name"] = "fixed_sellers"
    fixed_cluster["load_assignment"]["endpoints"] = [
        {"lb_endpoints": [_endpoint(port_number) for port_number in fixed_sellers]}
    ]
    route = copy.deepcopy(host["routes"][0])
    route["match"]["headers"] = [
        {"name": "x-test-profile", "exact_match": "fixed-sellers"}
    ]
    route["route"]["cluster"] = "fixed_sellers"
    route["route"]["retry_policy"]["retry_host_predicate"] = [
        {
            "name": "envoy.retry_host_predicates.previous_hosts",
            "typed_config": {
                "@type": "type.googleapis.com/envoy.extensions.retry.host.previous_hosts.v3.PreviousHostsPredicate"
            },
        }
    ]
    route["route"]["retry_policy"]["host_selection_retry_max_attempts"] = 2
    host["routes"].insert(0, route)
    resources["clusters"].append(fixed_cluster)
    admin = _port()
    address = {"socket_address": {"address": "127.0.0.1", "port_value": admin}}
    (folder / "envoy.yaml").write_text(
        json.dumps({"static_resources": resources, "admin": {"address": address}})
    )
    shutil.copyfile(
        ROOT / "sse-guard/target/wasm32-wasip1/release/sse_guard.wasm",
        folder / "sse_guard.wasm",
    )
    return admin


def _conversation(stream: bool) -> Record:
    """Build an opaque synthetic tool conversation."""
    return {
        "model": "synthetic",
        "max_tokens": 4096,
        "stream": stream,
        "thinking": {"type": "enabled", "budget_tokens": 1024},
        "tools": [{"name": "lookup", "input_schema": {"type": "object"}}],
        "messages": [
            {"role": "user", "content": "Lookup"},
            {
                "role": "assistant",
                "content": [
                    {
                        "type": "thinking",
                        "thinking": "synthetic-opaque-thinking-payload",
                        "signature": "synthetic-signature-not-from-a-provider",
                    },
                    {
                        "type": "tool_use",
                        "id": "tool_1",
                        "name": "lookup",
                        "input": {},
                    },
                ],
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "tool_1",
                        "content": "42",
                    },
                ],
            },
        ],
    }


def _scenario_header(scenario: str, stream: bool) -> str:
    """Select the fixture for a request."""
    if stream and scenario in ("once", "always"):
        return "stream-" + scenario
    return scenario


def _send_request(
    proxy: int, scenario: str, body: Record, profile: str | None = None
) -> tuple[http.client.HTTPResponse, bytes]:
    """Send one Messages request through Envoy."""
    client = http.client.HTTPConnection("127.0.0.1", proxy, timeout=10)
    try:
        client.request(
            "POST",
            "/v1/messages?beta=true",
            json.dumps(body),
            {
                "content-type": "application/json",
                "x-scenario": _scenario_header(scenario, body["stream"]),
                "x-envoy-attempt-count": "99",
                "x-request-id": str(uuid4()),
                **({"x-test-profile": profile} if profile else {}),
            },
        )
        response = client.getresponse()
        return response, response.read()
    finally:
        client.close()


def _recorded_requests(seller: int) -> list[Record]:
    """Read and clear the mock request log."""
    monitor = http.client.HTTPConnection("127.0.0.1", seller, timeout=5)
    try:
        monitor.request("GET", "/seen?clear=1")
        seen = json.load(monitor.getresponse())
    finally:
        monitor.close()
    if isinstance(seen, dict):
        return next(v for v in seen.values() if isinstance(v, list))
    return seen


def _assert_upstream_requests(seen: list[Record], body: Record, count: int) -> str:
    """Check attempt order, replay fidelity and correlation."""
    actual = [r["headers"]["x-envoy-attempt-count"] for r in seen]
    expected = [str(i + 1) for i in range(count)]
    assert actual == expected, f"expected upstream attempts {expected}, got {actual}"
    assert all(r["message"] == body and not r["truncated"] for r in seen), (
        "upstream history changed or capture was truncated"
    )
    thinking, tool = body["messages"][1]["content"]
    assert thinking["type"] == "thinking", "thinking block missing before tool use"
    assert thinking["thinking"] == "synthetic-opaque-thinking-payload", (
        "opaque thinking payload changed"
    )
    assert thinking["signature"] == "synthetic-signature-not-from-a-provider", (
        "synthetic signature changed"
    )
    assert tool["type"] == "tool_use", "tool use missing after thinking block"
    request_ids = {r["headers"]["x-request-id"] for r in seen}
    assert len(request_ids) == 1, f"expected one request ID, got {len(request_ids)}"
    return request_ids.pop()


def _assert_count(scenario: str, data: bytes, marker: bytes, expected: int) -> None:
    """Report marker counts without exposing the response body."""
    actual = data.count(marker)
    assert actual == expected, (
        f"{scenario}: expected {expected} occurrences of {marker!r}, got {actual}"
    )


def _assert_response(
    scenario: str, stream: bool, response: http.client.HTTPResponse, data: bytes
) -> None:
    """Check downstream status metadata and event counts."""
    assert response.getheader("x-surplus-thinking-checked") is None, (
        "internal overlap marker leaked downstream"
    )
    if not stream and scenario in EXPECTED_BODIES:
        assert json.loads(data) == json.loads(EXPECTED_BODIES[scenario]), (
            f"{scenario}: buffered response changed"
        )
    if stream:
        assert response.headers.get_content_type() == "text/event-stream", (
            f"{scenario}: expected an SSE response"
        )
        _assert_count(scenario, data, b"event: message_stop", int(scenario == "once"))
    messages = int(
        scenario
        in ("ok", "once", "late", "legacy-once", "generic-once", "incomplete-once")
    )
    _assert_count(scenario, data, b"msg_test", messages)
    rejections = int(
        scenario
        in (
            "always",
            "invalid",
            "late",
            "wrapped",
            "overlap",
            "large",
            "escaped",
            "encoded",
            "nested",
            "malformed",
        )
    )
    _assert_count(scenario, data, b"private-marker", rejections)


def exercise(proxy: int, seller: int) -> tuple[Outcomes, Decisions]:
    """Run all scripted cases and collect expected diagnostics.

    Parameters
    ----------
    proxy : int
        Loopback proxy port.
    seller : int
        VidaiMock listener port.

    Returns
    -------
    tuple[Outcomes, Decisions]
        Expected stream outcomes and retry decisions.

    Raises
    ------
    AssertionError
        The observed status or request count differs from the script.
    """
    outcomes = []
    decisions = []
    for scenario in SCENARIOS:
        body = _conversation(scenario.stream)
        response, data = _send_request(proxy, scenario.name, body)
        seen = _recorded_requests(seller)
        print(scenario.name, scenario.stream, response.status, len(seen), flush=True)
        assert (response.status, len(seen)) == (scenario.status, scenario.attempts), (
            f"{scenario.name}: expected {(scenario.status, scenario.attempts)}, got {(response.status, len(seen))}"
        )
        observed_id = _assert_upstream_requests(seen, body, scenario.attempts)
        _assert_response(scenario.name, scenario.stream, response, data)
        decisions.extend(
            (phase, decision, observed_id) for phase, decision in scenario.decisions
        )
        if scenario.outcome:
            outcomes.append((scenario.outcome, scenario.error_type, observed_id))
    return outcomes, decisions


def _check_fixed_seller(seller: int, body: Record, status: int) -> bytes:
    """Verify a seller directly before testing proxy routing."""
    request_id = str(uuid4())
    client = http.client.HTTPConnection("127.0.0.1", seller, timeout=5)
    try:
        client.request(
            "POST",
            "/anthropic/v1/messages?beta=true",
            json.dumps(body),
            {"content-type": "application/json", "x-request-id": request_id},
        )
        response = client.getresponse()
        data = response.read()
    finally:
        client.close()
    seen = _recorded_requests(seller)
    assert response.status == status, (
        f"expected seller status {status}, got {response.status}"
    )
    assert response.getheader("x-surplus-thinking-checked") is None, (
        "fixed seller returned an internal marker"
    )
    assert len(seen) == 1, f"expected one direct request, got {len(seen)}"
    assert seen[0]["message"] == body, "fixed seller received different history"
    assert seen[0]["headers"]["x-request-id"] == request_id, "direct request ID changed"
    return data


def _route_fixed_request(proxy: int, body: Record) -> None:
    """Check that the fixed route delivers the accepting response."""
    response, data = _send_request(proxy, "fixed", body, profile="fixed-sellers")
    assert response.status == 200, f"fixed route expected 200, got {response.status}"
    assert response.getheader("x-surplus-thinking-checked") is None, (
        "fixed route leaked the internal marker"
    )
    assert json.loads(data) == json.loads(ACCEPT_BODY), (
        "fixed route changed accepted response"
    )


def _independent_seller_check(proxy: int, accepting: int, rejecting: int) -> str:
    """Verify one unchanged replay between independent sellers."""
    body = _conversation(False)
    assert json.loads(_check_fixed_seller(accepting, body, 200)) == json.loads(
        ACCEPT_BODY
    ), "accepting seller changed its fixed reply"
    assert json.loads(_check_fixed_seller(rejecting, body, 400)) == json.loads(ERROR), (
        "rejecting seller changed its fixed reply"
    )

    # Round robin may start at either endpoint. A direct success must use
    # exactly one attempt and leave the rejecting seller next in rotation.
    _route_fixed_request(proxy, body)
    rejected = _recorded_requests(rejecting)
    accepted = _recorded_requests(accepting)
    if not rejected:
        _assert_upstream_requests(accepted, body, 1)
        _route_fixed_request(proxy, body)
        rejected = _recorded_requests(rejecting)
        accepted = _recorded_requests(accepting)
    assert len(rejected) == len(accepted) == 1, (
        f"expected one request per seller, got {len(rejected)} rejected and {len(accepted)} accepted"
    )
    return _assert_upstream_requests(rejected + accepted, body, 2)


def _port() -> int:
    """Choose a free loopback port."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _start_mock(folder: Path, seller: int) -> Mock:
    """Launch a synthetic seller with request capture."""
    return subprocess.Popen(
        [
            "vidaimock",
            "--host",
            "127.0.0.1",
            "--port",
            str(seller),
            "--config-dir",
            folder,
            "--seen",
        ],
        stdout=subprocess.DEVNULL,
    )


def _start_proxy(folder: Path) -> str:
    """Start the test Envoy container."""
    return subprocess.check_output(
        [
            "podman",
            "run",
            "-d",
            "--network",
            "host",
            "-v",
            f"{folder}/envoy.yaml:/etc/envoy/envoy.yaml:ro,Z",
            "-v",
            f"{folder}/sse_guard.wasm:/etc/envoy/sse_guard.wasm:ro,Z",
            "docker.io/envoyproxy/envoy:v1.39.6",
            "-c",
            "/etc/envoy/envoy.yaml",
            "--concurrency",
            "1",
        ],
        text=True,
    ).strip()


def _wait_for_service(service: int) -> None:
    """Wait for a loopback listener to accept a connection."""
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", service), timeout=1).close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"test listener unavailable {service}")


def _assert_diagnostics(
    container: str, outcomes: Outcomes, decisions: Decisions
) -> None:
    """Verify redaction and correlate logs with observed attempts."""
    logs = subprocess.check_output(
        ["podman", "logs", container], stderr=subprocess.STDOUT
    )
    assert b"synthetic-opaque-thinking-payload" not in logs, (
        "thinking payload leaked into logs"
    )
    assert b"synthetic-signature-not-from-a-provider" not in logs, (
        "signature leaked into logs"
    )
    assert b"private-marker" not in logs, "private marker leaked into logs"
    assert b"synthetic seller error" not in logs, "error message leaked into logs"
    assert b"reasoning_content" not in logs, "reasoning field leaked into logs"
    assert b"Surplus stream failed after release" not in logs, (
        "misleading released stream warning"
    )
    pattern = rb"thinking_history phase=(\w+) decision=(\w+) request_id=([0-9a-f-]{36})"
    logged_decisions = re.findall(pattern, logs)
    expected_decisions = [
        (phase.encode(), decision.encode(), request_id.encode())
        for phase, decision, request_id in decisions
    ]
    assert Counter(logged_decisions) == Counter(expected_decisions), (
        f"expected decisions {expected_decisions}, got {logged_decisions}"
    )
    stream_pattern = rb"Surplus stream_outcome result=(complete|error|incomplete)(?: error_type=(\S+))? request_id=([0-9a-f-]{36})"
    logged_outcomes = re.findall(stream_pattern, logs)
    expected_outcomes = [
        (result.encode(), error_type.encode(), request_id.encode())
        for result, error_type, request_id in outcomes
    ]
    assert Counter(logged_outcomes) == Counter(expected_outcomes), (
        f"expected outcomes {expected_outcomes}, got {logged_outcomes}"
    )
    assert len({request_id for _, _, request_id in logged_outcomes}) == len(outcomes), (
        "duplicate stream outcome for a request"
    )


def _check_counters(admin: int, decisions: Decisions, outcomes: Outcomes) -> None:
    """Compare Envoy counters with the expected event totals."""
    client = http.client.HTTPConnection("127.0.0.1", admin, timeout=5)
    try:
        client.request("GET", "/stats?format=json&filter=surplus")
        stats = json.loads(client.getresponse().read())["stats"]
    finally:
        client.close()
    expected = Counter(
        f"surplus.thinking_history.{phase}.{decision}"
        for phase, decision, _ in decisions
    )
    expected.update(f"surplus.stream_outcome.{result}" for result, _, _ in outcomes)
    for name, value in expected.items():
        observed = [
            entry["value"] for entry in stats if entry.get("name", "").endswith(name)
        ]
        assert observed == [value], (name, value, observed)


def _stop_services(container: str | None, mocks: list[Mock]) -> None:
    """Remove the test proxy and stop every started mock."""
    try:
        if container:
            subprocess.run(
                ["podman", "rm", "-f", container],
                check=True,
                stdout=subprocess.DEVNULL,
            )
    finally:
        for mock in mocks:
            mock.terminate()
            mock.wait(timeout=10)


def main(folder: Path) -> None:
    """Exercise real proxy filters with isolated synthetic sellers.

    Parameters
    ----------
    folder : Path
        Temporary fixture directory.

    Raises
    ------
    AssertionError
        The proxy violates a scenario or telemetry expectation.
    """
    proxy, scripted, accepting, rejecting = _port(), _port(), _port(), _port()
    script_folder = folder / "scripted"
    accept_folder = folder / "accepting"
    reject_folder = folder / "rejecting"
    script_folder.mkdir()
    accept_folder.mkdir()
    reject_folder.mkdir()
    _fixtures(script_folder)
    _fixed_profile(accept_folder, 200, ACCEPT_BODY)
    _fixed_profile(reject_folder, 400, ERROR)
    admin = _config(script_folder, proxy, scripted, (rejecting, accepting))
    for path in (script_folder / "envoy.yaml", script_folder / "sse_guard.wasm"):
        path.chmod(0o644)
    mocks: list[Mock] = []
    container = None
    try:
        for directory, address in (
            (script_folder, scripted),
            (accept_folder, accepting),
            (reject_folder, rejecting),
        ):
            mocks.append(_start_mock(directory, address))
        container = _start_proxy(script_folder)
        for service in (scripted, accepting, rejecting, proxy):
            _wait_for_service(service)
        outcomes, decisions = exercise(proxy, scripted)
        fixed_id = _independent_seller_check(proxy, accepting, rejecting)
        decisions.append(("http_400", "retry", fixed_id))
        _assert_diagnostics(container, outcomes, decisions)
        _check_counters(admin, decisions, outcomes)
    finally:
        _stop_services(container, mocks)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as scratch:
        main(Path(scratch))
