"""Exercise the actual Envoy filters with synthetic VidaiMock sellers."""

import http.client
import json
import re
import shutil
import socket
import subprocess
import tempfile
import time
from collections import Counter
from pathlib import Path

import yaml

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
    {%- if sc is ending_with("once") and n > 1 -%}ok{%- else -%}{{ sc }}{%- endif -%}
stream: { enabled: true, frame_format: raw }
"""


def fixtures(folder):
    (folder / "providers").mkdir()
    (folder / "providers/sellers.yaml").write_text(PROVIDER)
    cases = folder / "scenarios/sellers"
    cases.mkdir(parents=True)
    for name in ("once", "always"):
        (cases / f"{name}.body").write_text(ERROR)
        (cases / f"{name}.status").write_text("400")
        (cases / f"stream-{name}.sse").write_text(
            ": heartbeat\n\n:vidai-delay 30\n" + FAIL
        )
    (cases / "wrapped.body").write_text(ERROR)
    (cases / "legacy-once.body").write_text('{"error":"extra_forbidden: reasoning"}')
    (cases / "legacy-once.status").write_text("400")
    (cases / "invalid.body").write_text(ERROR.replace("thinking mode", "wrong mode"))
    (cases / "invalid.status").write_text("400")
    (cases / "late.sse").write_text(START + ":vidai-delay 80\n" + FAIL)
    (cases / "ok.body").write_text('{"type":"message","id":"msg_test","content":[]}')
    (cases / "ok.sse").write_text(
        START + 'event: message_stop\ndata: {"type":"message_stop"}\n\n'
    )


def config(folder, listener, seller):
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
    del cluster["transport_socket"]
    cluster["type"] = "STATIC"
    endpoint = cluster["load_assignment"]["endpoints"][0]["lb_endpoints"][0]["endpoint"]
    endpoint["address"]["socket_address"] = {
        "address": "127.0.0.1",
        "port_value": seller,
    }
    (folder / "envoy.yaml").write_text(json.dumps({"static_resources": resources}))
    shutil.copyfile(
        ROOT / "sse-guard/target/wasm32-wasip1/release/sse_guard.wasm",
        folder / "sse_guard.wasm",
    )


def exercise(proxy, seller):
    for scenario, stream, status, count in [
        ("ok", False, 200, 1),
        ("once", False, 200, 2),
        ("once", True, 200, 2),
        ("always", False, 400, 2),
        ("always", True, 200, 2),
        ("invalid", False, 400, 1),
        ("wrapped", False, 200, 2),
        ("legacy-once", False, 200, 2),
        ("late", True, 200, 1),
    ]:
        body = {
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
        client = http.client.HTTPConnection("127.0.0.1", proxy, timeout=10)
        client.request(
            "POST",
            "/v1/messages?beta=true",
            json.dumps(body),
            {
                "content-type": "application/json",
                "x-scenario": "stream-" + scenario
                if stream and scenario != "late"
                else scenario,
                "x-envoy-attempt-count": "99",
            },
        )
        response = client.getresponse()
        data = response.read()
        client.close()
        monitor = http.client.HTTPConnection("127.0.0.1", seller, timeout=5)
        monitor.request("GET", "/seen?clear=1")
        seen = json.load(monitor.getresponse())
        monitor.close()
        if isinstance(seen, dict):
            seen = next(v for v in seen.values() if isinstance(v, list))
        print(scenario, stream, response.status, len(seen), flush=True)
        assert (response.status, len(seen)) == (status, count)
        assert [r["headers"]["x-envoy-attempt-count"] for r in seen] == [
            str(i + 1) for i in range(count)
        ]
        assert all(r["message"] == body and not r["truncated"] for r in seen)
        if not stream and scenario in ("always", "invalid", "wrapped"):
            assert json.loads(data) == json.loads(
                ERROR.replace("thinking mode", "wrong mode")
                if scenario == "invalid"
                else ERROR
            )
        if stream:
            assert response.headers.get_content_type() == "text/event-stream"
            assert data.count(b"event: message_stop") == int(scenario == "once")
        assert data.count(b"msg_test") == int(
            scenario in ("ok", "once", "late", "legacy-once")
        )
        assert data.count(b"private-marker") == int(
            scenario in ("always", "invalid", "late", "wrapped")
        )


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def main(folder):
    proxy, seller = port(), port()
    fixtures(folder)
    config(folder, proxy, seller)
    for path in (folder / "envoy.yaml", folder / "sse_guard.wasm"):
        path.chmod(0o644)
    mock = subprocess.Popen(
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
    container = None
    try:
        container = subprocess.check_output(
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
        for service in (seller, proxy):
            for _ in range(100):
                try:
                    socket.create_connection(("127.0.0.1", service), timeout=1).close()
                    break
                except OSError:
                    time.sleep(0.1)
            else:
                raise RuntimeError(f"test listener unavailable {service}")
        exercise(proxy, seller)
        logs = subprocess.check_output(
            ["podman", "logs", container], stderr=subprocess.STDOUT
        )
        assert b"private-marker" not in logs
        assert b"reasoning_content" not in logs
        assert b"Surplus stream failed after release" not in logs
        decisions = re.findall(
            rb"thinking_history phase=(\w+) decision=(\w+) request_id=([0-9a-f-]{36})",
            logs,
        )
        assert Counter((phase, decision) for phase, decision, _ in decisions) == {
            (b"http_400", b"retry"): 2,
            (b"http_400", b"pass"): 1,
            (b"held_sse", b"retry"): 2,
            (b"held_sse", b"pass"): 1,
            (b"http_200", b"retry"): 1,
            (b"http_200", b"pass"): 1,
            (b"released_sse", b"pass"): 1,
        }
        assert len({key for _, _, key in decisions}) == 6
    finally:
        try:
            if container:
                subprocess.run(
                    ["podman", "rm", "-f", container],
                    check=True,
                    stdout=subprocess.DEVNULL,
                )
        finally:
            mock.terminate()
            mock.wait(timeout=10)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as scratch:
        main(Path(scratch))
