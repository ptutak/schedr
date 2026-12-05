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
    # One bus, a line across the map labelled at its left; each postman's wire to it; trust
    # both ways one outline around both federations, no trust lines, no warning (decision
    # note 98).
    expect(page.locator("svg.postman-map path.busline")).to_have_count(1)
    expect(page.locator("svg.postman-map a.node.bus")).to_have_count(1)
    expect(page.locator("svg.postman-map path.bus")).to_have_count(3)
    expect(page.locator("svg.postman-map rect.trust-outline")).to_have_count(1)
    expect(page.locator("svg.postman-map path.trust")).to_have_count(0)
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
    expect(panel.locator("dt", has_text="Trusted by")).to_have_count(1)
    map_box = page.locator(".map-frame").bounding_box()
    below = panel.bounding_box()
    assert map_box is not None
    assert below is not None
    assert below["y"] >= map_box["y"] + map_box["height"]
    # The name filter.
    page.goto(federated + "/?prefix=people.")
    expect(page.locator("svg.postman-map a.node.deployment")).to_have_count(0)


def test_the_map_zooms_by_the_wheel_its_buttons_and_keys(page: Page, federated: str) -> None:
    page.goto(federated + "/")
    # Zoom (decision note 98, by Panzoom): the wheel, the buttons and the keys over the map
    # change its transform; Fit and 0 bring the whole map back.
    svg = page.locator("svg.postman-map")
    shown = "() => document.querySelector('svg.postman-map').style.transform"
    changed = "(was) => document.querySelector('svg.postman-map').style.transform !== was"
    page.wait_for_function("() => document.querySelector('svg.postman-map').style.transform")
    whole = page.evaluate(shown)
    svg.hover()
    page.mouse.wheel(0, -400)
    page.wait_for_function(changed, arg=whole)
    page.locator(".map-nav [data-fit]").click()
    page.wait_for_function(f"() => ({shown})() === {whole!r}")
    page.locator(".map-nav [data-zoom-in]").click()
    page.wait_for_function(changed, arg=whole)
    svg.hover()
    for key in ["+", "ArrowRight"]:
        page.keyboard.press("0")
        page.wait_for_function(f"() => ({shown})() === {whole!r}")
        page.keyboard.press(key)
        page.wait_for_function(changed, arg=whole)
    # Horizontal scrolling doesn't zoom (Codex's third round on it).
    page.keyboard.press("0")
    page.mouse.wheel(300, 0)
    page.wait_for_timeout(200)
    assert page.evaluate(shown) == whole
    # A refresh keeps the view while the map keeps its size; one of another size (a postman
    # answering again) starts whole.
    page.mouse.wheel(0, -400)
    page.wait_for_function(changed, arg=whole)
    zoomed = page.evaluate(shown)
    refresh = """(wider) => {
        const frame = document.querySelector('.map-frame'), copy = frame.cloneNode(true);
        const map = copy.querySelector('svg.postman-map');
        map.style.transform = '';
        if (wider) map.dataset.width = String(Number(map.dataset.width) + 500);
        frame.replaceWith(copy);
        document.dispatchEvent(new Event('htmx:afterSettle'));
    }"""
    page.evaluate(refresh, False)
    page.wait_for_function(f"() => ({shown})() === {zoomed!r}")
    page.evaluate(refresh, True)
    page.wait_for_function(f"() => ({shown})() === {whole!r}")


def test_the_point_under_the_pointer_stays_and_keys_follow_a_refresh(
    page: Page, federated: str
) -> None:
    # Codex's review of decision note 98: a map whose proportions differ from its frame's is
    # drawn with margins, which zoom and drag ignored (the point under the pointer moved); the
    # keys acted on the frame a refresh had replaced.
    page.set_viewport_size({"width": 1600, "height": 420})
    page.goto(federated + "/")
    svg = page.locator("svg.postman-map")
    box = svg.bounding_box()
    assert box is not None
    x, y = box["x"] + box["width"] * 0.3, box["y"] + 15
    under = """([x, y]) => {
        const map = document.querySelector('svg.postman-map');
        const p = new DOMPoint(x, y).matrixTransform(map.getScreenCTM().inverse());
        return [p.x, p.y];
    }"""
    before = page.evaluate(under, [x, y])
    page.wait_for_function("() => document.querySelector('svg.postman-map').style.transform")
    whole = page.evaluate("() => document.querySelector('svg.postman-map').style.transform")
    page.mouse.move(x, y)
    page.mouse.wheel(0, -400)
    page.wait_for_function(
        "(whole) => document.querySelector('svg.postman-map').style.transform !== whole",
        arg=whole,
    )
    after = page.evaluate(under, [x, y])
    assert abs(after[0] - before[0]) < 1, (before, after)
    assert abs(after[1] - before[1]) < 1, (before, after)
    # A refresh replaces the frame under a pointer that doesn't move; a key acts on the new one.
    page.keyboard.press("0")
    page.evaluate(
        """() => {
            const frame = document.querySelector('.map-frame');
            frame.replaceWith(frame.cloneNode(true));
            document.dispatchEvent(new Event('htmx:afterSettle'));
        }"""
    )
    page.wait_for_function("() => document.querySelector('svg.postman-map').style.transform")
    shown = page.evaluate("() => document.querySelector('svg.postman-map').style.transform")
    page.keyboard.press("ArrowRight")
    page.wait_for_function(
        "(shown) => document.querySelector('svg.postman-map').style.transform !== shown",
        arg=shown,
    )


def test_a_drag_moves_the_map_with_the_pointer_from_anywhere(page: Page, federated: str) -> None:
    # Codex's second round on decision note 98: the point under the pointer follows a drag, on
    # a map shown with margins too; a drag starting on a box pans and opens no panel (it didn't
    # pan at all), a click on it still opens it.
    page.set_viewport_size({"width": 1600, "height": 420})
    page.goto(federated + "/")
    under = """([x, y]) => {
        const map = document.querySelector('svg.postman-map');
        const p = new DOMPoint(x, y).matrixTransform(map.getScreenCTM().inverse());
        return [p.x, p.y];
    }"""
    svg = page.locator("svg.postman-map")
    box = svg.bounding_box()
    assert box is not None
    node = page.locator("svg.postman-map a.node.postman").first.bounding_box()
    assert node is not None
    # Each drag kept inside the window: past its edge no pointer events come.
    # The box first: the first drag moves it from where it was measured.
    for x, y in [
        (node["x"] + node["width"] / 2, node["y"] + node["height"] / 2),
        (box["x"] + box["width"] * 0.15, box["y"] + box["height"] * 0.3),
    ]:
        grabbed = page.evaluate(under, [x, y])
        page.mouse.move(x, y)
        page.mouse.down()
        page.mouse.move(x + 50, y + 15, steps=5)
        page.mouse.move(x + 100, y + 30, steps=5)
        page.mouse.up()
        moved = page.evaluate(under, [x + 100, y + 30])
        assert abs(moved[0] - grabbed[0]) < 1, (grabbed, moved)
        assert abs(moved[1] - grabbed[1]) < 1, (grabbed, moved)
    expect(page.locator("section.node-config.open")).to_have_count(0)
    page.locator(".map-nav [data-fit]").click()
    page.locator("svg.postman-map a.node.postman").first.click()
    expect(page.locator("section.node-config.open")).to_have_count(1)


SHOWN = "() => document.querySelector('svg.postman-map').style.transform"
REFRESH = """() => {
    const frame = document.querySelector('.map-frame'), copy = frame.cloneNode(true);
    copy.querySelector('svg.postman-map').style.transform = '';
    frame.replaceWith(copy);
    document.dispatchEvent(new Event('htmx:afterSettle'));
}"""


def test_fit_and_a_double_click_after_a_refresh(page: Page, federated: str) -> None:
    # Codex's fourth round on decision note 98: Fit after a refresh brought back the view kept
    # when the drawing was made, not the whole map; a double-click put the federation off the
    # frame (Panzoom scales the root SVG about its centre).
    page.goto(federated + "/")
    page.wait_for_function(SHOWN)
    whole = page.evaluate(SHOWN)
    svg = page.locator("svg.postman-map")
    svg.hover()
    page.mouse.wheel(0, -400)
    page.wait_for_function(f"() => ({SHOWN})() !== {whole!r}")
    page.evaluate(REFRESH)
    page.wait_for_function(f"() => ({SHOWN})() !== {whole!r}")
    page.locator(".map-nav [data-fit]").click()
    page.wait_for_function(f"() => ({SHOWN})() === {whole!r}")
    frame = svg.bounding_box()
    assert frame is not None
    block = page.locator("svg.postman-map g.federation > rect").first
    block.dblclick(position={"x": 6, "y": 6})
    page.wait_for_function(f"() => ({SHOWN})() !== {whole!r}")
    shown = block.bounding_box()
    assert shown is not None
    middle = (frame["x"] + frame["width"] / 2, frame["y"] + frame["height"] / 2)
    centre = (shown["x"] + shown["width"] / 2, shown["y"] + shown["height"] / 2)
    assert abs(centre[0] - middle[0]) < 3, (centre, middle)
    assert abs(centre[1] - middle[1]) < 3, (centre, middle)


def test_a_drag_held_through_a_refresh_leaves_the_new_drawing_alone(
    page: Page, federated: str
) -> None:
    # Codex's fourth round on decision note 98: a replaced drawing's Panzoom stayed bound, a
    # drag held through the refresh moved it and overwrote the kept view.
    page.goto(federated + "/")
    page.wait_for_function(SHOWN)
    box = page.locator("svg.postman-map").bounding_box()
    assert box is not None
    x, y = box["x"] + box["width"] * 0.15, box["y"] + box["height"] * 0.3
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x + 40, y + 10, steps=5)
    page.evaluate(REFRESH)
    page.wait_for_timeout(100)
    restored = page.evaluate(SHOWN)
    page.mouse.move(x + 120, y + 30, steps=5)
    page.mouse.up()
    page.wait_for_timeout(100)
    assert page.evaluate(SHOWN) == restored
    page.evaluate(REFRESH)
    page.wait_for_function(f"() => ({SHOWN})() === {restored!r}")


def test_a_key_click_after_a_drag_released_outside_opens_its_panel(
    page: Page, federated: str
) -> None:
    # Codex's fourth round on decision note 98: a drag released outside the map left its click
    # to be swallowed, and the next one, from the keyboard, opened nothing.
    page.goto(federated + "/")
    page.wait_for_function(SHOWN)
    box = page.locator("svg.postman-map").bounding_box()
    assert box is not None
    x, y = box["x"] + box["width"] * 0.15, box["y"] + box["height"] * 0.3
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x + 30, y + 5, steps=5)
    page.mouse.move(x + 30, 2, steps=5)
    page.mouse.up()
    page.locator("svg.postman-map a.node.postman").first.focus()
    page.keyboard.press("Enter")
    expect(page.locator("section.node-config.open")).to_have_count(1)


def test_a_zoom_button_pressed_with_a_small_move_still_zooms(page: Page, federated: str) -> None:
    # Codex's fifth round on decision note 98: a press on a button moving a few pixels was taken
    # for a drag and its click swallowed.
    page.goto(federated + "/")
    page.wait_for_function(SHOWN)
    whole = page.evaluate(SHOWN)
    button = page.locator(".map-nav [data-zoom-in]").bounding_box()
    assert button is not None
    x, y = button["x"] + 4, button["y"] + button["height"] / 2
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x + button["width"] - 8, y, steps=4)
    page.mouse.up()
    page.wait_for_function(f"() => ({SHOWN})() !== {whole!r}")


def test_a_refresh_shows_the_kept_view_from_its_first_frame(page: Page, federated: str) -> None:
    # The user, 2026-12-05: the maps blinked at each refresh, the new drawing shown whole for a
    # frame or two before its view came back; it is set up before it is painted now.
    page.goto(federated + "/")
    page.wait_for_function(SHOWN)
    whole = page.evaluate(SHOWN)
    page.locator("svg.postman-map").hover()
    page.mouse.wheel(0, -400)
    page.wait_for_function(f"() => ({SHOWN})() !== {whole!r}")
    zoomed = page.evaluate(SHOWN)
    first = page.evaluate(
        """() => new Promise((done) => {
            const frame = document.querySelector('.map-frame'), copy = frame.cloneNode(true);
            copy.querySelector('svg.postman-map').style.transform = '';
            frame.replaceWith(copy);
            requestAnimationFrame(() =>
                done(document.querySelector('svg.postman-map').style.transform));
        })"""
    )
    assert first == zoomed


def test_the_kept_place_survives_two_refreshes(page: Page, federated: str) -> None:
    # Codex's review of the blink fix: Panzoom's queued first change, with its start values,
    # overwrote the kept place after one refresh, so the second showed the map moved back.
    page.goto(federated + "/")
    page.wait_for_function(SHOWN)
    whole = page.evaluate(SHOWN)
    page.locator("svg.postman-map").hover()
    page.mouse.wheel(0, -400)
    page.keyboard.press("ArrowRight")
    page.keyboard.press("ArrowDown")
    page.wait_for_timeout(200)
    moved = page.evaluate(SHOWN)
    assert moved != whole
    for _ in range(2):
        page.evaluate(REFRESH)
        page.wait_for_timeout(200)
        assert page.evaluate(SHOWN) == moved
