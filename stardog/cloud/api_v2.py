from __future__ import annotations

import contextlib
import datetime
import inspect
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Iterator,
    List,
    Mapping,
    Optional,
    cast,
)

if TYPE_CHECKING:
    from .client import BaseClient

import httpx
from pydantic import BaseModel, ConfigDict

from .exceptions import StardogCloudException
from .voicebox import VoiceboxAnswer, _VoiceboxBase


class VoiceboxTarget(BaseModel):
    """Where a question runs: a connection and database, and optionally the model,
    named graphs and reasoning to use there.

    The fields of a target cannot be reassigned, and its ``named_graphs`` list should not
    be edited. To get a variation of a target, use
    ``target.model_copy(update={"reasoning": True})``.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    connection_id: str
    """The id of the Stardog connection. :obj:`stardog.cloud.api_v2.ApiV2.connections` lists yours."""
    database: str
    """The Stardog database to ask about"""
    model: Optional[str] = None
    """The model within the Stardog database. The server uses ``default`` if not set. With the older Voicebox service, such as on a Launchpad with ``VOICEBOX_USE_LEGACY_SERVICE=true``, the question fails instead, so set it there."""
    named_graphs: Optional[List[str]] = None
    """The named graphs to query. The server uses all local graphs, which leaves out virtual graphs, if not set."""
    reasoning: Optional[bool] = None
    """Whether to query with reasoning. The server uses reasoning if not set."""

    def model_copy(
        self, *, update: Optional[Mapping[str, Any]] = None, deep: bool = False
    ) -> VoiceboxTarget:
        """Copy the target with some fields changed. Unlike in other pydantic models, the
        changes are validated, so a misspelled field is an error. The copy never shares
        anything with the original, so ``deep`` makes no difference."""
        return type(self)(**{**self.model_dump(exclude_unset=True), **(update or {})})


class CloudToken(BaseModel):
    """The token a request was made with."""

    model_config = ConfigDict(extra="allow")

    type: str
    """Where the token comes from: ``api_token`` or ``identity_provider``"""
    expires: datetime.datetime
    """When the token stops working"""


class CloudUser(BaseModel):
    """The user a token belongs to."""

    model_config = ConfigDict(extra="allow")

    email: str
    """The email address of the user's account"""
    token: CloudToken
    """The token the request was made with"""


class CloudWorkspace(BaseModel):
    """Where a connection lives."""

    model_config = ConfigDict(extra="allow")

    type: str
    """``personal`` or ``organization``"""
    name: Optional[str] = None
    """The name of the organization. Not set for a personal workspace."""
    domain: Optional[str] = None
    """The unique domain of the organization. Not set for a personal workspace."""


class CloudConnection(BaseModel):
    """A Stardog connection you can use."""

    model_config = ConfigDict(extra="allow")

    id: str
    """The id (UUID) of the connection, used as the ``connection_id`` of a :class:`stardog.cloud.api_v2.VoiceboxTarget`"""
    name: str
    """The display name of the connection. Names are not unique."""
    endpoint: str
    """The Stardog server the connection points to"""
    auth: str
    """How the connection signs in to Stardog. ``stored``: the server holds the credential.
    ``sso``: you may need to give ``stardog_auth_token_override`` with each question.
    ``browser``: the connection cannot be used from the API."""
    workspace: CloudWorkspace
    """Where the connection lives"""


class ApiV2Answer(VoiceboxAnswer):
    """An answer from the v2 API."""

    success: Optional[bool] = None
    """``False`` if Voicebox failed to answer. ``content`` then holds an error message
    instead of an answer; no exception is raised. ``True`` only means that nothing failed:
    stream events before the last one have it too, and ``message_type`` tells whether
    Voicebox found an answer."""
    message_type: Optional[str] = None
    """The kind of answer, such as ``answer``, ``not_found``, ``request_for_clarification``
    or ``failure``. Not set for stream events before the last one."""
    followup_examples: List[str] = []
    """Replies to suggest to the user, when Voicebox asks for clarification"""


class ApiV2(_VoiceboxBase):
    """Version 2 of the Stardog Cloud API. Create it with ``client.api_v2()``.

    Each question runs on one :class:`stardog.cloud.api_v2.VoiceboxTarget`: the one given
    with the call, or else the one this object was created with. A target given with a call
    replaces the other one whole; the two are never combined.

    The target is sent with every question, also when continuing a conversation. A
    conversation keeps the connection and database it started with, so the server refuses a
    question whose target has different ones.

    It does not keep the model, named graphs and reasoning. A follow-up that leaves out the
    target, or has one with other settings, is answered with those other settings and no
    error. To keep the settings of a conversation, use the same target for each question.
    """

    def __init__(
        self,
        client: BaseClient,
        token: str,
        *,
        target: Optional[VoiceboxTarget] = None,
        client_id: Optional[str] = None,
    ):
        """
        :param client: the Stardog Cloud API Client
        :param token: a user API token, or on Launchpad an access token from your identity provider
        :param target: where questions run, unless a call is given its own target
        :param client_id: optional label for the end user. Launchpad passes it on to Voicebox; Stardog Cloud ignores it. Unlike on v1, it does not keep the conversations of your users apart: they all belong to the account of the token, so keep track of who owns each ``conversation_id``.
        """
        if not token:
            raise ValueError("A token is required")

        self.client = client
        self.token = token
        self.target = target
        self.client_id = client_id

    def _require_sync_client(self, method: str) -> None:
        if inspect.iscoroutinefunction(self.client._get):
            raise TypeError(
                f"{method}() does not work with an AsyncClient. Use async_{method}() instead."
            )

    def _clean_token(self, token: str) -> str:
        """Remove the line break of a token that was read from a file. httpx refuses other
        unusual characters with an error that shows the token, so refuse them here."""
        token = token.strip()
        if not (token.isascii() and token.isprintable()):
            raise ValueError("The token has a line break or an unusual character in it")
        return token

    def _create_headers(self) -> dict:
        return {"Authorization": f"Bearer {self._clean_token(self.token)}"}

    def _create_question(
        self,
        question: str,
        conversation_id: Optional[str],
        target: Optional[VoiceboxTarget],
        client_id: Optional[str],
        stardog_auth_token_override: Optional[str],
    ) -> dict:
        """Create the body and headers of a question. Whatever is not set is left out,
        because the server rejects null for some fields."""
        body = {"query": question}
        if conversation_id is not None:
            body["conversation_id"] = conversation_id
        target = target or self.target
        if target is not None:
            body.update(target.model_dump(exclude_none=True))

        headers = self._create_headers()
        client_id = client_id or self.client_id
        if client_id:
            headers["X-Client-Id"] = client_id
        if stardog_auth_token_override:
            headers["X-SD-Auth-Token"] = self._clean_token(stardog_auth_token_override)

        return {"json": body, "headers": headers}

    def _check_address(self, response: httpx.Response) -> httpx.Response:
        """A wrong base URL, such as one without ``/api``, can lead to a web page."""
        content_type = response.headers.get("Content-Type", "")
        if response.is_redirect or content_type.startswith("text/html"):
            raise StardogCloudException(
                "The server sent a redirect or a web page instead of an API answer. "
                "Check the base_url of the client, for example https://<host>/api",
                response.status_code,
            )
        return response

    def _parse_user(self, response: httpx.Response) -> CloudUser:
        return CloudUser.model_validate(self._check_address(response).json())

    def _parse_connections(self, response: httpx.Response) -> List[CloudConnection]:
        return [
            CloudConnection.model_validate(connection)
            for connection in self._check_address(response).json()["connections"]
        ]

    def _parse_answer(self, response: httpx.Response) -> ApiV2Answer:
        """``pending`` is left out: it only has a meaning when streaming."""
        data = self._check_address(response).json()
        return self._parse_ndjson_line({**data, "pending": None})

    def _parse_ndjson_line(self, data: dict) -> ApiV2Answer:
        answer = super()._parse_ndjson_line(data)
        return ApiV2Answer(
            **dict(answer),
            success=data.get("success"),
            message_type=data.get("message_type"),
            followup_examples=data.get("followup_examples") or [],
        )

    def whoami(self) -> CloudUser:
        """
        Returns the user the token belongs to, and when the token expires.
        """
        self._require_sync_client("whoami")
        response = self.client._get("/v2/whoami", headers=self._create_headers())
        return self._parse_user(cast(httpx.Response, response))

    async def async_whoami(self) -> CloudUser:
        """
        Returns the user the token belongs to, and when the token expires.

        Async version of :obj:`stardog.cloud.api_v2.ApiV2.whoami`.
        """
        response = self.client._get("/v2/whoami", headers=self._create_headers())
        return self._parse_user(await self._ensure_response(response))

    def connections(self) -> List[CloudConnection]:
        """
        Returns the Stardog connections you can use.
        """
        self._require_sync_client("connections")
        response = self.client._get("/v2/connections", headers=self._create_headers())
        return self._parse_connections(cast(httpx.Response, response))

    async def async_connections(self) -> List[CloudConnection]:
        """
        Returns the Stardog connections you can use.

        Async version of :obj:`stardog.cloud.api_v2.ApiV2.connections`.
        """
        response = self.client._get("/v2/connections", headers=self._create_headers())
        return self._parse_connections(await self._ensure_response(response))

    def ask(
        self,
        question: str,
        conversation_id: Optional[str] = None,
        *,
        target: Optional[VoiceboxTarget] = None,
        client_id: Optional[str] = None,
        stardog_auth_token_override: Optional[str] = None,
    ) -> ApiV2Answer:
        """
        Ask a question to Voicebox.

        The request times out after 30 seconds, unless the client was created with another
        ``timeout``. For questions that take longer, set one or use
        :obj:`stardog.cloud.api_v2.ApiV2.stream_ask`, which allows 5 minutes by default.

        :param question: the question to ask Voicebox, e.g. ``"How many products were sold in 2024?"``
        :param conversation_id: the id of the conversation to continue. If not provided, a new conversation is started and its id is returned in the answer. Conversations started on v1 cannot be continued.
        :param target: where to run this question, instead of the target given to ``client.api_v2()``. Starting a conversation needs one or the other. To continue one with the same settings, use the same target.
        :param client_id: label for the end user, instead of the one given to ``client.api_v2()``
        :param stardog_auth_token_override: optional bearer token for the Stardog server, used for this question instead of the credential of the connection. A connection whose ``auth`` is ``sso`` may need it.
        """
        self._require_sync_client("ask")
        response = self.client._post(
            "/v2/voicebox/ask",
            **self._create_question(
                question,
                conversation_id,
                target,
                client_id,
                stardog_auth_token_override,
            ),
        )
        return self._parse_answer(cast(httpx.Response, response))

    async def async_ask(
        self,
        question: str,
        conversation_id: Optional[str] = None,
        *,
        target: Optional[VoiceboxTarget] = None,
        client_id: Optional[str] = None,
        stardog_auth_token_override: Optional[str] = None,
    ) -> ApiV2Answer:
        """
        Ask a question to Voicebox.

        Async version of :obj:`stardog.cloud.api_v2.ApiV2.ask`, with the same parameters.
        """
        response = self.client._post(
            "/v2/voicebox/ask",
            **self._create_question(
                question,
                conversation_id,
                target,
                client_id,
                stardog_auth_token_override,
            ),
        )
        return self._parse_answer(await self._ensure_response(response))

    def generate_query(
        self,
        question: str,
        conversation_id: Optional[str] = None,
        *,
        target: Optional[VoiceboxTarget] = None,
        client_id: Optional[str] = None,
        stardog_auth_token_override: Optional[str] = None,
    ) -> ApiV2Answer:
        """
        Ask Voicebox to generate a SPARQL query based on a natural language question,
        without running it.

        Takes the same parameters as :obj:`stardog.cloud.api_v2.ApiV2.ask`, but the server
        may not use the named graphs, the reasoning or the earlier questions of the
        conversation for this.
        """
        self._require_sync_client("generate_query")
        response = self.client._post(
            "/v2/voicebox/generate-query",
            **self._create_question(
                question,
                conversation_id,
                target,
                client_id,
                stardog_auth_token_override,
            ),
        )
        return self._parse_answer(cast(httpx.Response, response))

    async def async_generate_query(
        self,
        question: str,
        conversation_id: Optional[str] = None,
        *,
        target: Optional[VoiceboxTarget] = None,
        client_id: Optional[str] = None,
        stardog_auth_token_override: Optional[str] = None,
    ) -> ApiV2Answer:
        """
        Ask Voicebox to generate a SPARQL query based on a natural language question,
        without running it.

        Async version of :obj:`stardog.cloud.api_v2.ApiV2.generate_query`, with the same parameters.
        """
        response = self.client._post(
            "/v2/voicebox/generate-query",
            **self._create_question(
                question,
                conversation_id,
                target,
                client_id,
                stardog_auth_token_override,
            ),
        )
        return self._parse_answer(await self._ensure_response(response))

    @contextlib.contextmanager
    def stream_ask(
        self,
        question: str,
        conversation_id: Optional[str] = None,
        *,
        target: Optional[VoiceboxTarget] = None,
        client_id: Optional[str] = None,
        stardog_auth_token_override: Optional[str] = None,
    ) -> Iterator[Iterator[ApiV2Answer]]:
        """
        Ask a question to Voicebox with a streaming response.

        Returns a context manager that yields an iterator of
        :class:`stardog.cloud.api_v2.ApiV2Answer`. Each yielded answer has a ``pending``
        field: ``True`` for intermediate events and ``False`` for the final event containing
        the complete answer.

        Must be used with a ``with`` statement to ensure proper resource cleanup.

        Takes the same parameters as :obj:`stardog.cloud.api_v2.ApiV2.ask`.
        """
        self._require_sync_client("stream_ask")
        with self.client._stream_post(
            "/v2/voicebox/stream/ask",
            timeout=self._resolve_stream_timeout(),
            **self._create_question(
                question,
                conversation_id,
                target,
                client_id,
                stardog_auth_token_override,
            ),
        ) as response:
            self._check_address(response)
            yield cast(Iterator[ApiV2Answer], self._iter_ndjson(response))

    @contextlib.asynccontextmanager
    async def async_stream_ask(
        self,
        question: str,
        conversation_id: Optional[str] = None,
        *,
        target: Optional[VoiceboxTarget] = None,
        client_id: Optional[str] = None,
        stardog_auth_token_override: Optional[str] = None,
    ) -> AsyncIterator[AsyncIterator[ApiV2Answer]]:
        """
        Ask a question to Voicebox with a streaming response.

        Must be used with an ``async with`` statement to ensure proper resource cleanup.

        Async version of :obj:`stardog.cloud.api_v2.ApiV2.stream_ask`, with the same parameters.
        """
        stream = self.client._stream_post(
            "/v2/voicebox/stream/ask",
            timeout=self._resolve_stream_timeout(),
            **self._create_question(
                question,
                conversation_id,
                target,
                client_id,
                stardog_auth_token_override,
            ),
        )
        if not hasattr(stream, "__aenter__"):
            raise TypeError(
                "async_stream_ask() needs an AsyncClient. Use stream_ask() instead."
            )
        async with stream as response:
            self._check_address(response)
            yield cast(AsyncIterator[ApiV2Answer], self._aiter_ndjson(response))
