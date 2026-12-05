"""The federated postman UI in a browser (decision notes 61 and 97): `schedr ui` listing
postmen, each one a stand-in serving a fixed view on its view port, proven by the UI's token.

Federation acme served by two postmen (acme-1 and acme-2), federation globex by one; both
federations trust each other, all three on one Kafka bus.
"""

from __future__ import annotations

import datetime
import http.server
import json
import os
import re
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from playwright.sync_api import Page, expect

REPO = Path(__file__).resolve().parents[3]
TOKEN = "the-federated-postman-ui-token"


def _view(
    postman: str, federation: str, key: str, trusts: str, deployment: str
) -> dict[str, object]:
    return {
        "id": postman,
        "federation": federation,
        "version": "1.4.0",
        "copy": "c",
        "key": key,
        "at": "2026-12-05T12:00:00Z",
        "buses": [{"name": "main", "kind": "kafka", "brokers": ["k:9092"], "prefix": "schedr-"}],
        "peers": [{"name": trusts, "fingerprints": [f"key-of-{trusts}"]}],
        "deployments": [
            {
                "name": deployment,
                "sender": deployment,
                "listening": [{"listened": "orders.", "messages": ["trusted"]}],
            }
        ],
        "counts": [
            {"name": "orders.paid", "from_deployment": deployment, "taken": 2, "delivered": 0}
        ],
        "unverified": [],
        "copies": [{"copy": "c", "received_at": "2026-12-05T11:59:50Z"}],
        "counted": "copies",
    }


VIEWS = {
    "acme-1": _view("acme-1", "acme", "key-of-acme", "globex", "acme-eu"),
    "acme-2": _view("acme-2", "acme", "key-of-acme", "globex", "acme-us"),
    "globex": _view("globex-postman", "globex", "key-of-globex", "acme", "globex-lab"),
}


def _serve(view: dict[str, object]) -> tuple[http.server.HTTPServer, int]:
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path != "/view" or self.headers.get("x-schedr-ui-token") != TOKEN:
                self.send_response(403)
                self.end_headers()
                return
            # Its round just ended, as a live postman's (an older one is warned about).
            now = datetime.datetime.now(datetime.UTC).isoformat().replace("+00:00", "Z")
            body = json.dumps({**view, "at": now}).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            del format, args

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, server.server_address[1]


@pytest.fixture(scope="module")
def federated(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    """The federated postman UI's address."""
    work = tmp_path_factory.mktemp("federated")
    token = work / "view-token"
    token.write_text(TOKEN)
    servers = []
    config = '[ui]\nbind = "127.0.0.1"\nport = 0\n[ops]\nport = 0\n'
    for name, view in VIEWS.items():
        server, port = _serve(view)
        servers.append(server)
        config += (
            f'[[ui.postmen]]\nname = "{name}"\nurl = "http://127.0.0.1:{port}"\n'
            f'token_file = "{token}"\n'
        )
    (work / "ui.toml").write_text(config)
    binary = os.environ.get("SCHEDR_BIN", str(REPO / "target" / "debug" / "schedr"))
    log = work / "ui.log"
    with log.open("w") as out:
        process = subprocess.Popen(
            [binary, "--config", str(work / "ui.toml"), "ui"],
            env={"PATH": f"{Path(sys.executable).parent}:/usr/bin:/bin", "HOME": str(work)},
            stdout=out,
            stderr=subprocess.STDOUT,
        )
    try:
        deadline = time.monotonic() + 60
        url = None
        while time.monotonic() < deadline and url is None:
            found = re.search(r"schedr ui: on (http://[0-9.:]+)", log.read_text())
            if process.poll() is not None:
                raise AssertionError(f"schedr ui exited:\n{log.read_text()[-4000:]}")
            url = found.group(1) if found else None
            time.sleep(0.2)
        assert url, f"no address in the log:\n{log.read_text()[-4000:]}"
        yield url
    finally:
        process.terminate()
        process.wait(timeout=30)
        for server in servers:
            server.shutdown()


def test_the_federated_ui_draws_two_federations_their_trust_and_two_postmen_as_two(
    page: Page, federated: str
) -> None:
    page.emulate_media(reduced_motion="reduce")
    page.goto(federated + "/")
    # Both federations, a block each; acme served by two postmen, drawn as two.
    expect(page.locator("svg.postman-map text.federation-label")).to_have_text(["acme", "globex"])
    postmen = page.locator("svg.postman-map a.node.postman text:not(.sub)")
    expect(postmen).to_have_text(["acme-1", "acme-2", "globex-postman"])
    deployments = page.locator("svg.postman-map a.node.deployment text:not(.sub)")
    expect(deployments).to_have_text(["acme-eu", "acme-us", "globex-lab"])
    # One broker; each postman's line to it; trust both ways (each acme postman to globex's,
    # and back), no warning.
    expect(page.locator("svg.postman-map a.node.broker")).to_have_count(1)
    expect(page.locator("svg.postman-map path.bus")).to_have_count(3)
    expect(page.locator("svg.postman-map path.trust")).to_have_count(4)
    trust = page.locator("svg.postman-map path.trust").evaluate_all(
        "(paths) => paths.map((p) => p.getAttribute('d'))"
    )
    assert len(set(trust)) == 4, f"each direction its own line: {trust}"
    expect(page.locator("ul.map-warnings")).to_have_count(0)
    # The filter sits outside what is read again every 15 s, so typing in it survives.
    expect(page.locator("#live form.map-filter")).to_have_count(0)
    expect(page.locator("form.map-filter")).to_have_count(1)
    # The header links to the map alone.
    expect(page.locator("header nav a")).to_have_text(["Postmen"])
    # A postman's panel under the map.
    panel = page.locator("section.node-config.open")
    page.locator("svg.postman-map a.node.postman", has_text="acme-2").click()
    expect(panel.locator(".panel-head h2")).to_have_text("Postman acme-2 · acme")
    expect(panel).to_contain_text("globex (key-of-globex)")
    map_box = page.locator(".map-frame").bounding_box()
    below = panel.bounding_box()
    assert map_box is not None
    assert below is not None
    assert below["y"] >= map_box["y"] + map_box["height"]
    # Zoom: the wheel narrows what is shown; fit all brings the whole map back.
    svg = page.locator("svg.postman-map")
    whole = svg.get_attribute("viewBox")
    svg.hover()
    page.mouse.wheel(0, -400)
    page.wait_for_function(
        "(whole) => document.querySelector('svg.postman-map').getAttribute('viewBox') !== whole",
        arg=whole,
    )
    page.locator("[data-map-fit]").click()
    expect(svg).to_have_attribute("viewBox", whole or "")
    # A map of another size, as after a refresh (a postman answering again), is fitted again,
    # not shown through the old view.
    page.mouse.wheel(0, -400)
    page.evaluate(
        """() => {
            const map = document.querySelector('svg.postman-map');
            map.dataset.width = String(Number(map.dataset.width) + 500);
            document.dispatchEvent(new Event('htmx:afterSettle'));
        }"""
    )
    width = svg.get_attribute("data-width")
    expect(svg).to_have_attribute("viewBox", f"0 0 {width} {svg.get_attribute('data-height')}")
    # The name filter.
    page.goto(federated + "/?prefix=people.")
    expect(page.locator("svg.postman-map a.node.deployment")).to_have_count(0)
