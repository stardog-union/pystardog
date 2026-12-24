import asyncio
import datetime
import inspect
import json

import httpx
import pytest
import respx
from pydantic import ValidationError

from stardog.cloud import AsyncClient, Client
from stardog.cloud.api_v2 import ApiV2, VoiceboxTarget
from stardog.cloud.exceptions import (
    BadRequestException,
    NotFoundException,
    StardogCloudException,
)

# Nothing on v2 may use a deprecated part of the package.
pytestmark = [
    pytest.mark.filterwarnings("error::DeprecationWarning"),
    pytest.mark.filterwarnings("error::FutureWarning"),
]

BASE_URL = "https://cloud.stardog.com/api"
CONVERSATION_ID = "550e8400-e29b-41d4-a716-446655440000"

SALES = VoiceboxTarget(
    connection_id="3f2c",
    database="sales",
    model="sales-model",
    named_graphs=["urn:graph:orders"],
    reasoning=False,
)
SALES_BODY = {
    "connection_id": "3f2c",
    "database": "sales",
    "model": "sales-model",
    "named_graphs": ["urn:graph:orders"],
    "reasoning": False,
}
HR = VoiceboxTarget(connection_id="8a1d", database="hr")
HR_BODY = {"connection_id": "8a1d", "database": "hr"}

# The server sends more fields than VoiceboxAnswer reads, and sends ``pending`` on
# non-streaming answers too.
ANSWER = {
    "result": "There are 157 products.",
    "conversation_id": CONVERSATION_ID,
    "message_id": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
    "message_type": "answer",
    "success": True,
    "pending": False,
    "followup_examples": [],
    "actions": [
        {"type": "rewritten_query", "label": "Question", "value": "How many products?"},
        {"type": "sparql", "label": "SPARQL Query", "value": "SELECT * { ?s ?p ?o }"},
    ],
}

QUESTION_ENDPOINTS = [
    ("ask", "/v2/voicebox/ask"),
    ("generate_query", "/v2/voicebox/generate-query"),
    ("stream_ask", "/v2/voicebox/stream/ask"),
]

each_question_method = pytest.mark.parametrize("method, path", QUESTION_ENDPOINTS)


def call(method, *args, api=None, **kwargs):
    """Call a sync method, reading a stream to its end"""
    with Client() as client:
        api = client.api_v2(**{"token": "sdc_token", **(api or {})})
        result = getattr(api, method)(*args, **kwargs)
        if method == "stream_ask":
            with result as stream:
                return list(stream)
        return result


async def async_call(method, *args, api=None, **kwargs):
    """Call the async twin of a method, reading a stream to its end"""
    async with AsyncClient() as client:
        api = client.api_v2(**{"token": "sdc_token", **(api or {})})
        result = getattr(api, f"async_{method}")(*args, **kwargs)
        if method == "stream_ask":
            async with result as stream:
                return [event async for event in stream]
        return await result


@pytest.fixture(params=["sync", "async"])
def run(request):
    """Run a method in both its sync and async form"""
    if request.param == "sync":
        return call

    return lambda *args, **kwargs: asyncio.run(async_call(*args, **kwargs))


class EndlessStream(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A streamed answer that never finishes, and remembers being closed"""

    closed = False

    def __iter__(self):
        while True:
            yield (json.dumps({**ANSWER, "pending": True}) + "\n").encode()

    async def __aiter__(self):
        for line in self:
            yield line

    def close(self):
        self.closed = True

    async def aclose(self):
        self.closed = True


class ChunkedStream(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A streamed answer that arrives in the given chunks"""

    def __init__(self, chunks):
        self.chunks = chunks

    def __iter__(self):
        yield from self.chunks

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk


def mock_answer(path):
    return respx.post(f"{BASE_URL}{path}").mock(
        return_value=httpx.Response(200, json=ANSWER)
    )


def sent_body(route):
    return json.loads(route.calls.last.request.content)


class TestVoiceboxTarget:
    @pytest.mark.parametrize("fields", [{"connection_id": "3f2c"}, {"database": "hr"}])
    def test_needs_connection_and_database(self, fields):
        with pytest.raises(ValidationError, match="Field required"):
            VoiceboxTarget(**fields)

    def test_rejects_unknown_field(self):
        with pytest.raises(ValidationError, match="named_graph"):
            VoiceboxTarget(connection_id="3f2c", database="hr", named_graph=["urn:g"])

    def test_is_frozen(self):
        with pytest.raises(ValidationError, match="frozen"):
            HR.database = "sales"

    def test_copy_changes_only_the_given_fields(self):
        before = SALES.model_dump()
        copy = SALES.model_copy(update={"reasoning": True})
        assert copy.model_dump() == {**before, "reasoning": True}
        assert SALES.model_dump() == before

    @pytest.mark.parametrize("target", [SALES, HR])
    def test_copy_without_changes(self, target):
        copy = target.model_copy()
        assert copy == target
        assert copy.model_fields_set == target.model_fields_set

    @pytest.mark.parametrize(
        "update, message",
        [
            ({"named_graph": ["urn:graph:hr"]}, "named_graph"),
            ({"connection_id": None}, "connection_id"),
        ],
    )
    def test_copy_rejects_invalid_changes(self, update, message):
        with pytest.raises(ValidationError, match=message):
            SALES.model_copy(update=update)


class TestQuestions:
    @each_question_method
    @respx.mock
    def test_minimal_request(self, run, method, path):
        """A token alone is enough, and nothing that is unset is sent"""
        route = mock_answer(path)

        run(method, "How many?", CONVERSATION_ID)

        request = route.calls.last.request
        assert sent_body(route) == {
            "query": "How many?",
            "conversation_id": CONVERSATION_ID,
        }
        assert request.headers["Authorization"] == "Bearer sdc_token"
        assert "X-Client-Id" not in request.headers
        assert "X-SD-Auth-Token" not in request.headers

    @each_question_method
    @respx.mock
    def test_pinned_target(self, run, method, path):
        route = mock_answer(path)

        run(method, "How many?", api={"target": SALES})

        assert sent_body(route) == {"query": "How many?", **SALES_BODY}

    @each_question_method
    @respx.mock
    def test_pinned_target_is_sent_on_a_follow_up(self, run, method, path):
        route = mock_answer(path)

        run(
            method,
            "And in 2025?",
            conversation_id=CONVERSATION_ID,
            api={"target": SALES},
        )

        assert sent_body(route) == {
            "query": "And in 2025?",
            "conversation_id": CONVERSATION_ID,
            **SALES_BODY,
        }

    @each_question_method
    @respx.mock
    def test_call_target_replaces_the_pinned_one_whole(self, run, method, path):
        """The model, graphs and reasoning of the pinned target must not leak"""
        route = mock_answer(path)

        run(method, "Who joined?", target=HR, api={"target": SALES})

        assert sent_body(route) == {"query": "Who joined?", **HR_BODY}

    @each_question_method
    @respx.mock
    def test_call_target_on_a_follow_up(self, run, method, path):
        route = mock_answer(path)

        run(method, "Who left?", CONVERSATION_ID, target=HR, api={"target": SALES})

        assert sent_body(route) == {
            "query": "Who left?",
            "conversation_id": CONVERSATION_ID,
            **HR_BODY,
        }

    @respx.mock
    def test_none_in_a_target_is_not_sent(self, run):
        """The server rejects null for some fields"""
        route = mock_answer("/v2/voicebox/ask")
        target = HR.model_copy(
            update={"model": None, "named_graphs": None, "reasoning": None}
        )

        run("ask", "How many?", target=target)

        assert sent_body(route) == {"query": "How many?", **HR_BODY}

    @each_question_method
    @respx.mock
    def test_line_breaks_around_tokens_are_dropped(self, run, method, path):
        """httpx refuses them with an error that shows the token"""
        route = mock_answer(path)

        run(
            method,
            "How many?",
            stardog_auth_token_override="sd-token\n",
            api={"token": "sdc_token\r\n"},
        )

        headers = route.calls.last.request.headers
        assert headers["Authorization"] == "Bearer sdc_token"
        assert headers["X-SD-Auth-Token"] == "sd-token"

    @each_question_method
    @respx.mock
    def test_call_target_without_a_pinned_one(self, run, method, path):
        route = mock_answer(path)

        run(method, "How many?", target=SALES)

        assert sent_body(route) == {"query": "How many?", **SALES_BODY}

    @respx.mock
    def test_call_target_is_for_that_call_only(self):
        route = mock_answer("/v2/voicebox/ask")
        with Client() as client:
            api = client.api_v2("sdc_token", target=SALES)
            api.ask("Who joined?", target=HR)
            api.ask("How many?")

        assert sent_body(route) == {"query": "How many?", **SALES_BODY}

    @each_question_method
    @respx.mock
    def test_empty_and_false_are_sent(self, run, method, path):
        """What the caller sets is sent, also when it is falsy"""
        route = mock_answer(path)
        target = HR.model_copy(update={"named_graphs": [], "reasoning": False})

        run(method, "How many?", target=target)

        assert sent_body(route) == {
            "query": "How many?",
            **HR_BODY,
            "named_graphs": [],
            "reasoning": False,
        }

    @each_question_method
    @respx.mock
    def test_optional_headers(self, run, method, path):
        route = mock_answer(path)
        api = {"client_id": "pinned"}

        run(method, "How many?", stardog_auth_token_override="sd-token", api=api)
        headers = route.calls.last.request.headers
        assert headers["X-SD-Auth-Token"] == "sd-token"
        assert headers["X-Client-Id"] == "pinned"

        run(method, "How many?", client_id="on-call", api=api)
        assert route.calls.last.request.headers["X-Client-Id"] == "on-call"

    @each_question_method
    @respx.mock
    def test_client_id_cannot_be_positional(self, run, method, path):
        """On v1 it was the third argument"""
        with pytest.raises(TypeError, match="positional"):
            run(method, "How many?", CONVERSATION_ID, "my-client-id")

    @pytest.mark.parametrize("method, path", QUESTION_ENDPOINTS[:2])
    @respx.mock
    def test_answer(self, run, method, path):
        mock_answer(path)

        answer = run(method, "How many?")

        assert answer.content == ANSWER["result"]
        assert answer.conversation_id == ANSWER["conversation_id"]
        assert answer.message_id == ANSWER["message_id"]
        assert answer.interpreted_question == "How many products?"
        assert answer.sparql_query == "SELECT * { ?s ?p ?o }"
        assert answer.pending is None
        assert answer.success is True
        assert answer.message_type == "answer"
        assert answer.followup_examples == []

    @each_question_method
    @respx.mock
    def test_clarification(self, run, method, path):
        """Not an answer, although nothing failed"""
        clarification = {
            **ANSWER,
            "message_type": "request_for_clarification",
            "followup_examples": ["2024", "2025"],
        }
        respx.post(f"{BASE_URL}{path}").mock(
            return_value=httpx.Response(200, json=clarification)
        )

        result = run(method, "How many?")

        answer = result[-1] if method == "stream_ask" else result
        assert answer.success is True
        assert answer.message_type == "request_for_clarification"
        assert answer.followup_examples == ["2024", "2025"]

    @each_question_method
    @respx.mock
    def test_failed_answer(self, run, method, path):
        """Voicebox failing is a 200 with an error text as the answer"""
        failure = {**ANSWER, "result": "An error occurred.", "success": False}
        respx.post(f"{BASE_URL}{path}").mock(
            return_value=httpx.Response(200, json=failure)
        )

        result = run(method, "How many?")

        answer = result[-1] if method == "stream_ask" else result
        assert answer.success is False
        assert answer.content == "An error occurred."

    @respx.mock
    def test_stream(self, run):
        lines = [
            {**ANSWER, "result": "", "actions": [], "pending": True},
            {**ANSWER, "result": "There are", "pending": True},
            ANSWER,
        ]
        route = respx.post(f"{BASE_URL}/v2/voicebox/stream/ask").mock(
            return_value=httpx.Response(
                200, text="".join(json.dumps(line) + "\n" for line in lines)
            )
        )

        events = run("stream_ask", "How many?")

        assert [event.content for event in events] == [
            "",
            "There are",
            "There are 157 products.",
        ]
        assert [event.pending for event in events] == [True, True, False]
        # Longer than for the other calls, as on v1
        assert route.calls.last.request.extensions["timeout"]["read"] == 300

    @pytest.mark.parametrize("size", [1, 7, 4096])
    @pytest.mark.parametrize("end", ["", "\n", "\r\n\n"])
    @respx.mock
    def test_stream_only_splits_on_line_feeds(self, run, size, end):
        """Whatever the size of the chunks and however the stream ends"""
        text = "one\u2028two\u2029three\u0085four \U0001f600"
        lines = [{**ANSWER, "pending": True}, {**ANSWER, "result": text}]
        body = "\n".join(json.dumps(line, ensure_ascii=False) for line in lines)
        body = (body + end).encode()
        chunks = [body[i : i + size] for i in range(0, len(body), size)]
        respx.post(f"{BASE_URL}/v2/voicebox/stream/ask").mock(
            return_value=httpx.Response(200, stream=ChunkedStream(chunks))
        )

        events = run("stream_ask", "How many?")

        assert [event.pending for event in events] == [True, False]
        assert events[-1].content == text

    @respx.mock
    def test_leaving_a_stream_early_closes_it(self):
        body = EndlessStream()
        respx.post(f"{BASE_URL}/v2/voicebox/stream/ask").mock(
            return_value=httpx.Response(200, stream=body)
        )
        with Client() as client:
            with client.api_v2("sdc_token").stream_ask("How many?") as stream:
                next(stream)
                assert not body.closed
            assert body.closed

    @respx.mock
    def test_leaving_an_async_stream_early_closes_it(self):
        body = EndlessStream()
        respx.post(f"{BASE_URL}/v2/voicebox/stream/ask").mock(
            return_value=httpx.Response(200, stream=body)
        )

        async def leave_early():
            async with AsyncClient() as client:
                api = client.api_v2("sdc_token")
                async with api.async_stream_ask("How many?") as stream:
                    async for _ in stream:
                        break
                    assert not body.closed
                assert body.closed

        asyncio.run(leave_early())


class TestAccount:
    @respx.mock
    def test_whoami(self, run):
        route = respx.get(f"{BASE_URL}/v2/whoami").mock(
            return_value=httpx.Response(
                200,
                json={
                    "email": "sam@example.com",
                    "token": {
                        "type": "a_new_type",
                        "expires": "2026-09-30T00:00:00Z",
                        "new_field": 1,
                    },
                    "new_field": 1,
                },
            )
        )

        user = run("whoami")

        assert user.email == "sam@example.com"
        assert user.token.type == "a_new_type"
        assert user.token.expires == datetime.datetime(
            2026, 9, 30, tzinfo=datetime.timezone.utc
        )
        headers = route.calls.last.request.headers
        assert headers["Authorization"] == "Bearer sdc_token"
        assert "X-Client-Id" not in headers

    @respx.mock
    def test_connections(self, run):
        route = respx.get(f"{BASE_URL}/v2/connections").mock(
            return_value=httpx.Response(
                200,
                json={
                    "connections": [
                        {
                            "id": "0b1f2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
                            "name": "Mine",
                            "endpoint": "https://sd-1.stardog.cloud:5820",
                            "auth": "stored",
                            "workspace": {"type": "personal"},
                        },
                        {
                            "id": "1b1f2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
                            "name": "Shared",
                            "endpoint": "https://sd-2.stardog.cloud:5820",
                            "auth": "a_new_way",
                            "workspace": {
                                "type": "organization",
                                "name": "Acme",
                                "domain": "acme",
                                "new_field": 1,
                            },
                            "new_field": 1,
                        },
                    ]
                },
            )
        )

        mine, shared = run("connections")

        assert mine.id == "0b1f2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
        assert mine.name == "Mine"
        assert mine.endpoint == "https://sd-1.stardog.cloud:5820"
        assert mine.auth == "stored"
        assert mine.workspace.type == "personal"
        assert mine.workspace.name is None
        assert mine.workspace.domain is None
        assert shared.auth == "a_new_way"
        assert shared.workspace.type == "organization"
        assert shared.workspace.name == "Acme"
        assert shared.workspace.domain == "acme"
        headers = route.calls.last.request.headers
        assert headers["Authorization"] == "Bearer sdc_token"


class TestErrors:
    @each_question_method
    @respx.mock
    def test_error_names_the_field(self, run, method, path):
        """For a stream this is raised when it is opened"""
        respx.post(f"{BASE_URL}{path}").mock(
            return_value=httpx.Response(
                400,
                json={
                    "code": "invalid_request",
                    "message": "Request does not match the conversation.",
                    "details": [{"field": "database", "description": 'Must be "hr".'}],
                },
            )
        )

        with pytest.raises(BadRequestException, match='database: Must be "hr"'):
            run(method, "How many?", conversation_id=CONVERSATION_ID, target=SALES)

    @pytest.mark.parametrize("details", ["text", ["text"], {"field": "x"}, 5, [{}]])
    @respx.mock
    def test_details_of_another_shape_are_dropped(self, run, details):
        """A proxy can send errors of its own"""
        respx.get(f"{BASE_URL}/v2/whoami").mock(
            return_value=httpx.Response(
                400, json={"code": "x", "message": "Bad gateway", "details": details}
            )
        )

        with pytest.raises(BadRequestException) as error:
            run("whoami")

        assert str(error.value) == "Bad gateway"
        assert error.value.details == []

    @respx.mock
    def test_server_without_v2(self, run):
        respx.get(f"{BASE_URL}/v2/whoami").mock(
            return_value=httpx.Response(404, html="<html>Not Found</html>")
        )

        with pytest.raises(NotFoundException, match="does not offer the v2 API"):
            run("whoami")


def test_every_method_has_an_async_twin():
    methods = {
        name: inspect.signature(method)
        for name, method in inspect.getmembers(ApiV2, inspect.isfunction)
        if not name.startswith("_")
    }
    sync = {name for name in methods if not name.startswith("async_")}

    assert sync == {"whoami", "connections", "ask", "generate_query", "stream_ask"}
    assert set(methods) == sync | {f"async_{name}" for name in sync}
    for name in sync:
        twin = methods[f"async_{name}"]
        assert methods[name].parameters == twin.parameters


@pytest.mark.parametrize(
    "method", ["whoami", "connections", "ask", "generate_query", "stream_ask"]
)
def test_sync_method_with_an_async_client(method):
    api = AsyncClient().api_v2("token")
    arguments = [] if method in ("whoami", "connections") else ["How many?"]
    with pytest.raises(TypeError, match=rf"Use async_{method}\(\) instead"):
        result = getattr(api, method)(*arguments)
        with result:  # only a stream gets here, and fails when it is opened
            pass


def test_async_stream_with_a_sync_client():
    async def ask():
        async with Client().api_v2("token").async_stream_ask("How many?"):
            pass

    with pytest.raises(TypeError, match=r"Use stream_ask\(\) instead"):
        asyncio.run(ask())


@pytest.mark.parametrize("token", [None, ""])
def test_missing_token(token):
    with pytest.raises(ValueError, match="token is required"):
        Client().api_v2(token)


@pytest.mark.parametrize("token", ["secret\nline", "secret\x00", "\ufeffsecret"])
def test_a_token_that_cannot_be_sent_is_not_shown(token):
    api = Client().api_v2(token)
    with pytest.raises(ValueError) as error:
        api.whoami()
    assert "secret" not in repr(error.value)

    api = Client().api_v2("token")
    with pytest.raises(ValueError) as error:
        api.ask("How many?", stardog_auth_token_override=token)
    assert "secret" not in repr(error.value)


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(301, headers={"Location": "https://example.com/api"}),
        httpx.Response(200, html="<html>Stardog Cloud</html>"),
    ],
    ids=["redirect", "web page"],
)
@pytest.mark.parametrize("method", ["whoami", "ask", "stream_ask"])
@respx.mock
def test_wrong_address(run, method, response):
    respx.route().mock(return_value=response)
    with pytest.raises(StardogCloudException, match="Check the base_url"):
        run(method, *([] if method == "whoami" else ["How many?"]))


@pytest.mark.parametrize("timeout, expected", [(None, 300), (5, 5)])
@respx.mock
def test_stream_timeout(timeout, expected):
    route = respx.route().mock(return_value=httpx.Response(200, json=ANSWER))
    with Client(timeout=timeout) as client:
        with client.api_v2("token").stream_ask("How many?") as answers:
            list(answers)
    assert route.calls.last.request.extensions["timeout"]["read"] == expected

    async def ask():
        async with AsyncClient(timeout=timeout) as client:
            async with client.api_v2("token").async_stream_ask("How many?") as answers:
                return [answer async for answer in answers]

    asyncio.run(ask())
    assert route.calls.last.request.extensions["timeout"]["read"] == expected
