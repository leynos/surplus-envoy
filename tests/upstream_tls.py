"""Exercise the Surplus cluster against loopback-only TLS servers."""

import http.client
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
HOST = "api.surplusintelligence.ai"
LOCAL = "127.0.0.1"


class Models(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        self.send_response(200 if self.path == "/anthropic/v1/models" else 404)
        self.end_headers()


def certificate(folder: Path, key: str, host: str) -> ssl.SSLContext:
    """Create a self-signed fixture with a DNS SAN."""
    cert = folder / "cert.pem"
    private = folder / "key.pem"
    options = (
        [key]
        if key.startswith("rsa:")
        else ["ec", "-pkeyopt", f"ec_paramgen_curve:{key}"]
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-nodes",
            "-days",
            "1",
            "-newkey",
            *options,
            "-keyout",
            str(private),
            "-out",
            str(cert),
            "-subj",
            "/CN=fixture",
            "-addext",
            f"subjectAltName=DNS:{host}",
        ],
        check=True,
        stderr=subprocess.PIPE,
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, private)
    return context


def configure(folder: Path, upstream: int, trusted: bool) -> int:
    """Keep the real transport policy, replacing only the test trust anchor."""
    config = yaml.safe_load((ROOT / "surplus-envoy.yaml").read_text())
    resources = config["static_resources"]
    (listener,) = resources["listeners"]
    with socket.socket() as sock:
        sock.bind((LOCAL, 0))
        port = sock.getsockname()[1]
    listener["address"]["socket_address"].update(address=LOCAL, port_value=port)
    manager = listener["filter_chains"][0]["filters"][0]["typed_config"]
    route = manager["route_config"]["virtual_hosts"][0]["routes"][0]["route"]
    del route["retry_policy"]
    (cluster,) = resources["clusters"]
    endpoint = cluster["load_assignment"]["endpoints"][0]["lb_endpoints"][0]
    endpoint["endpoint"]["address"]["socket_address"].update(
        address=LOCAL, port_value=upstream
    )
    tls = cluster["transport_socket"]["typed_config"]["common_tls_context"]
    if trusted:
        tls["validation_context"]["trusted_ca"] = {
            "inline_string": (folder / "cert.pem").read_text()
        }
    proxy = folder / "envoy.yaml"
    proxy.write_text(yaml.safe_dump(config))
    wasm = folder / "sse_guard.wasm"
    shutil.copyfile(
        ROOT / "sse-guard/target/wasm32-wasip1/release/sse_guard.wasm", wasm
    )
    for path in (proxy, wasm):
        path.chmod(0o644)
    return port


def probe(port: int) -> int:
    for _ in range(100):
        with closing(http.client.HTTPConnection(LOCAL, port, timeout=5)) as client:
            try:
                client.connect()
            except ConnectionRefusedError:
                time.sleep(0.1)
                continue
            client.request("GET", "/v1/models")
            return client.getresponse().status
    raise RuntimeError("Envoy did not start")


def exercise(
    key: str, version: ssl.TLSVersion, host: str = HOST, trusted: bool = True
) -> None:
    with tempfile.TemporaryDirectory() as tmp, HTTPServer((LOCAL, 0), Models) as server:
        folder = Path(tmp)
        context = certificate(folder, key, host)
        context.minimum_version = context.maximum_version = version
        names = []
        context.set_servername_callback(lambda sock, name, ctx: names.append(name))
        server.socket = context.wrap_socket(server.socket, server_side=True)
        port = configure(folder, server.server_port, trusted)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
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
            try:
                status = probe(port)
                expected = 200 if trusted and host == HOST else 503
                print(key, version.name, host, trusted, status)
                assert names == [HOST] and status == expected, (names, status)
                if expected == 503:
                    logs = subprocess.check_output(
                        ["podman", "logs", container], stderr=subprocess.STDOUT
                    )
                    assert b"CERTIFICATE_VERIFY_FAILED" in logs
            finally:
                subprocess.run(
                    ["podman", "rm", "-f", container],
                    check=True,
                    stdout=subprocess.DEVNULL,
                )
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    exercise("secp384r1", ssl.TLSVersion.TLSv1_2)
    exercise("prime256v1", ssl.TLSVersion.TLSv1_2)
    exercise("rsa:2048", ssl.TLSVersion.TLSv1_3)
    exercise("secp384r1", ssl.TLSVersion.TLSv1_2, host="wrong.invalid")
    exercise("secp384r1", ssl.TLSVersion.TLSv1_2, trusted=False)
