"""``schedr.api``: requests through the agent inside a task, a fake one in ``task_context``."""

import asyncio
from datetime import UTC, datetime
from typing import Any

import pytest

import schedr
from schedr import api
from schedr.runner.task import api_caller
from schedr.testing import task_context


class _Agent:
    def __init__(self, answer: dict[str, Any]) -> None:
        self.answer = answer
        self.asked: list[dict[str, Any]] = []

    def ask(self, message: dict[str, Any]) -> dict[str, Any]:
        self.asked.append(message)
        return self.answer

    def send(self, message: dict[str, Any]) -> None:
        del message


_STORED = {
    "id": "e1",
    "name": "paid",
    "key": "o-1",
    "data": {"amount": 12},
    "at": "2026-11-08T10:00:00Z",
    "posted_at": "2026-11-08T10:00:01Z",
    "posted_by": "task:shop/r1/pay",
    "local": True,
    "own": True,
}


def test_a_call_goes_to_the_agent_and_its_answer_comes_back() -> None:
    agent = _Agent({"type": "api_answer", "status": 201, "body": _STORED})
    client = api.Client(caller=api_caller(agent))
    event = client.post_event("paid", key="o-1", data={"amount": 12}, idempotency_key="k1")
    assert agent.asked == [
        {
            "type": "api_call",
            "method": "POST",
            "path": "/api/v1/events",
            "body": {"name": "paid", "key": "o-1", "data": {"amount": 12}},
            "idempotency_key": "k1",
        }
    ]
    assert event.id == "e1"
    assert event.posted_by == "task:shop/r1/pay"
    assert event.at == datetime(2026, 11, 8, 10, tzinfo=UTC)


def test_an_error_status_is_an_api_error_with_its_message() -> None:
    answer = {"type": "api_answer", "status": 403, "body": {"error": "not open to tasks"}}
    client = api.Client(caller=api_caller(_Agent(answer)))
    with pytest.raises(api.ApiError, match="403: not open to tasks") as raised:
        client.request("DELETE", "/api/v1/dags/x")
    assert raised.value.status == 403


def test_a_naive_at_is_refused_before_anything_is_sent() -> None:
    agent = _Agent({"type": "api_answer", "status": 201, "body": _STORED})
    client = api.Client(caller=api_caller(agent))
    with pytest.raises(ValueError, match="aware"):
        client.post_event("paid", key="o-1", at=datetime(2026, 11, 8))
    assert agent.asked == []


def test_a_list_asks_with_its_query() -> None:
    agent = _Agent({"type": "api_answer", "status": 200, "body": {"events": [_STORED]}})
    listed = api.Client(caller=api_caller(agent)).events(name="paid", limit=5)
    assert agent.asked[0]["path"] == "/api/v1/events?limit=5&name=paid"
    assert [e.key for e in listed] == ["o-1"]


def test_in_a_task_context_events_are_posted_to_its_values() -> None:
    with task_context(dag_id="shop", task_id="pay") as values:
        first = api.post_event("paid", key="o-1", data=1, idempotency_key="k")
        again = api.post_event("paid", key="o-1", data=1, idempotency_key="k")
        api.post_event("refunded", key="o-2")
        listed = api.events(name="paid")
        with pytest.raises(api.ApiError, match="403"):
            api.Client().request("GET", "/api/v1/dags")
    assert first == again
    assert [e["name"] for e in values.posted_events] == ["paid", "refunded"]
    assert values.posted_events[0]["posted_by"] == f"task:shop/{values.run_id}/pay"
    assert [e.id for e in listed] == [first.id]


@pytest.mark.parametrize(
    ("body", "error"),
    [
        ({"name": "team:paid", "key": "o-1"}, "name: event name `team:paid` contains `:`"),
        ({"name": "", "key": "o-1"}, "name: event name is empty"),
        ({"name": "orders.", "key": "o-1"}, "name: event name `orders.` has an empty segment"),
        ({"name": "a" * 201, "key": "o-1"}, "is longer than 200 bytes"),
        ({"name": "team:paid", "key": ""}, "name: event name `team:paid` contains `:`"),
        ({"name": "paid", "key": ""}, "key: an event's key has 1 to 1024 bytes"),
        ({"name": "paid", "key": "a\nb"}, "key: an event's key has 1 to 1024 bytes"),
        ({"name": 123, "key": "o-1"}, "the event: a name and a key"),
        ({"name": "paid", "key": 5}, "the event: a name and a key"),
    ],
)
def test_in_a_task_context_an_event_is_checked_as_the_api_does(
    body: dict[str, object], error: str
) -> None:
    # Decision note 60, agy's review of M5.4a: the test context answers as the API, 400 with
    # the API's message, in its order: the fields, the name, then the key.
    with task_context() as values:
        with pytest.raises(api.ApiError, match="400") as raised:
            api.Client().request("POST", "/api/v1/events", json=body)
        assert error in str(raised.value)
    assert values.posted_events == []


def test_the_async_calls_run_in_the_task_context() -> None:
    async def post() -> api.PostedEvent:
        await api.apost_event("paid", key="o-1")
        return (await api.aevents())[0]

    with task_context() as values:
        event = asyncio.run(post())
    assert event.id == values.posted_events[0]["id"]


def test_outside_a_task_without_a_server_it_says_what_to_give(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SCHEDR_SERVER", raising=False)
    monkeypatch.delenv("SCHEDR_CTX_FD", raising=False)
    with pytest.raises(RuntimeError, match="SCHEDR_SERVER"):
        api.Client()


def test_the_fake_refuses_a_key_sent_again_with_another_event() -> None:
    with task_context():
        api.post_event("paid", key="o-1", data=1, idempotency_key="k")
        with pytest.raises(api.ApiError, match="422"):
            api.post_event("paid", key="o-2", data=2, idempotency_key="k")


def test_a_note_of_the_agent_is_told_once_on_stderr(capsys: pytest.CaptureFixture[str]) -> None:
    answer = {"type": "api_answer", "status": 201, "body": _STORED, "note": "schedr: masked"}
    client = api.Client(caller=api_caller(_Agent(answer)))
    client.post_event("paid", key="o-1")
    client.post_event("paid", key="o-1")
    assert capsys.readouterr().err == "schedr: masked\n"


@pytest.mark.parametrize("path", [":9999/steal", ".evil.example/x", "@evil.example/x", "//evil/x"])
def test_a_path_that_could_name_another_host_is_refused(path: str) -> None:
    agent = _Agent({"type": "api_answer", "status": 200, "body": {}})
    with pytest.raises(ValueError, match="one `/`"):
        api.Client(caller=api_caller(agent)).request("GET", path)
    assert agent.asked == []


def test_in_a_task_context_a_message_is_sent_once_per_key() -> None:
    # Decision note 69: a task sends with schedr.send; the test context keeps what it sent.
    with task_context() as values:
        first = schedr.send("orders.paid", {"amount": 3}, key="o-1", idempotency_key="k")
        again = schedr.send("orders.paid", {"amount": 3}, key="o-1", idempotency_key="k")
        with pytest.raises(api.ApiError, match="422"):
            schedr.send("orders.paid", {"amount": 4}, key="o-1", idempotency_key="k")
        with pytest.raises(api.ApiError, match=r"400.*event name `orders:paid` contains `:`"):
            schedr.send("orders:paid", key="o-2")
    assert first == again
    assert first.name == "orders.paid"
    assert first.data == {"amount": 3}
    assert [m["key"] for m in values.sent_messages] == ["o-1"]
    assert values.posted_events == []


def test_a_message_is_sent_from_a_coroutine() -> None:
    async def send() -> api.SentMessage:
        return await schedr.asend("orders.paid", key="o-1")

    with task_context() as values:
        sent = asyncio.run(send())
    assert sent.id == values.sent_messages[0]["id"]


def test_a_parcel_and_a_reply_are_sent_from_a_task() -> None:
    # Decision 549 (`parcels/sending/from-code`, `parcels/replies/reply`): a task sends a
    # Parcel and answers a received one; the test context keeps what it sent.
    from schedr import ReceivedParcel  # noqa: PLC0415 (only this test reads one)

    received = ReceivedParcel(
        id="0193a000-0000-7000-8000-000000000001",
        sender="acme-us/prod-us",
        depot="orders",
        key=None,
        in_reply_to=None,
        data={"n": 1},
        received_at=datetime(2026, 12, 8, tzinfo=UTC),
    )
    with task_context() as values:
        sent = schedr.parcel(
            "acme-eu/prod-eu", "orders", {"n": 2}, key="o-2", annotations={"hop": "1"}
        )
        reply = received.reply({"ok": True}, annotations={"hop": "2"})
        schedr.send("orders.paid", key="o-2", annotations={"hop": "3"})
        with pytest.raises(api.ApiError, match="400"):
            api.Client().parcel(None, "orders", 1)
    assert [p["id"] for p in values.sent_parcels] == [sent, reply]
    assert values.sent_parcels[0]["to"] == "acme-eu/prod-eu"
    assert values.sent_parcels[0]["key"] == "o-2"
    assert values.sent_parcels[1]["reply_to"] == received.id
    assert values.sent_parcels[1]["data"] == {"ok": True}
    # Decision 556: annotations, from a Parcel, a reply and a message.
    assert [p["annotations"] for p in values.sent_parcels] == [{"hop": "1"}, {"hop": "2"}]
    assert values.sent_messages[0]["annotations"] == {"hop": "3"}


def test_a_parcel_goes_to_the_agent_as_the_api_takes_it() -> None:
    agent = _Agent({"type": "api_answer", "status": 201, "body": {"id": "p1"}})
    client = api.Client(caller=api_caller(agent))
    assert client.parcel("acme/eu", "inbox", [1], in_reply_to="x", wait_for="read") == "p1"
    assert agent.asked[0]["path"] == "/api/v1/parcels"
    assert agent.asked[0]["body"] == {
        "data": [1],
        "to": "acme/eu",
        "depot": "inbox",
        "in_reply_to": "x",
        "wait_for": "read",
    }


def test_a_task_context_checks_annotations_as_the_api_does() -> None:
    """agy's review of R1.5.2n: a test passed what the API refuses."""
    with task_context():
        sent = schedr.send("orders.paid", key="o-1", annotations={"hop": "1"})
        assert sent.annotations == {"hop": "1"}
        with pytest.raises(TypeError, match="annotation `a b`"):
            schedr.send("orders.paid", key="o-1", annotations={"a b": "1"})
        with pytest.raises(TypeError, match="33 annotations, over the 32"):
            schedr.parcel("a/b", "d", 1, annotations={f"k{i}": "" for i in range(33)})
        # agy's second review: never made into annotations, nor left out.
        odd: list[Any] = [["ab"], [], {1: "x"}]
        for given in odd:
            with pytest.raises(TypeError, match="annotation"):
                schedr.send("orders.paid", key="o-1", annotations=given)
        client = schedr.api.Client()
        parcel = {"to": "a/b", "depot": "d", "data": 1, "annotations": {"hop": "1"}}
        first = client.request("POST", "/api/v1/parcels", json=parcel, idempotency_key="k")
        again = client.request("POST", "/api/v1/parcels", json=parcel, idempotency_key="k")
        assert first == again
        other = parcel | {"annotations": {"hop": "2"}}
        with pytest.raises(api.ApiError, match="another Parcel"):
            client.request("POST", "/api/v1/parcels", json=other, idempotency_key="k")
        bad = parcel | {"annotations": {"a b": ""}}
        with pytest.raises(api.ApiError, match="annotation `a b`"):
            client.request("POST", "/api/v1/parcels", json=bad)
