import contextlib
import enum
import json
from abc import ABC, abstractmethod
from types import TracebackType
from typing import Awaitable, Optional, Union

import httpx
from typing_extensions import deprecated

from .api_v2 import ApiV2, VoiceboxTarget
from .exceptions import _API_STATUS_EXCEPTIONS, StardogCloudException
from .voicebox import VoiceboxApp


class StardogCloudAPIEndpoints(str, enum.Enum):
    """Stardog Cloud API endpoints"""

    US = "https://cloud.stardog.com/api"
    EU = "https://eu-cloud.stardog.com/api"


ResponseType = Union[httpx.Response, Awaitable[httpx.Response]]

_NO_V2_API_MESSAGE = (
    "This server does not offer the v2 API. Launchpad needs v4.3.0 or later."
)


class BaseClient(ABC):
    _DEFAULT_TIMEOUT = 30.0
    _timeout: Optional[float]

    @property
    @abstractmethod
    def base_url(self) -> str:
        """The base URL of the Stardog Cloud API."""
        pass

    @abstractmethod
    def _post(self, path: str, **kwargs) -> ResponseType:
        pass

    @abstractmethod
    def _put(self, path: str, **kwargs) -> ResponseType:
        pass

    @abstractmethod
    def _get(self, path: str, **kwargs) -> ResponseType:
        pass

    @abstractmethod
    def _delete(self, path: str, **kwargs) -> ResponseType:
        pass

    @abstractmethod
    def _stream_post(self, path: str, **kwargs):
        """Return a context manager that yields a streaming httpx.Response."""
        pass

    @abstractmethod
    @deprecated(
        "Voicebox app keys are deprecated. Use client.api_v2() with a user API token.",
        category=None,
    )
    def voicebox_app(self, app_api_token: str, client_id: Optional[str] = None):
        """Initialize the Voicebox app.

        .. deprecated:: 0.23.0
            Voicebox app keys are being retired. Use :obj:`api_v2` with a user API token.

        :param app_api_token: the Voicebox app API token
        :param client_id: a unique identifier to specify the identity of the Voicebox user
        """
        pass

    def api_v2(
        self,
        token: str,
        *,
        target: Optional[VoiceboxTarget] = None,
        client_id: Optional[str] = None,
    ) -> ApiV2:
        """
        Use version 2 of the Stardog Cloud API.

        :param token: a user API token, or on Launchpad an access token from your identity provider
        :param target: where questions run, unless a call is given its own target
        :param client_id: optional label for the end user. Launchpad passes it on to Voicebox; Stardog Cloud ignores it. It does not keep the conversations of your users apart; see :class:`stardog.cloud.api_v2.ApiV2`.
        """
        return ApiV2(client=self, token=token, target=target, client_id=client_id)

    def _handle_response(self, response: httpx.Response) -> httpx.Response:
        """
        Handle API responses and raise exceptions for HTTP errors.
        If an error is detected, it attempts to parse the response body for an error message
        and raises the appropriate exception.
        """

        if response.is_error:
            status_code = response.status_code
            try:
                error_data = response.json()
            except json.JSONDecodeError:
                error_data = {"message": response.text}
                if status_code == 404 and self._is_v2_request(response.request):
                    error_data = {"message": _NO_V2_API_MESSAGE}
            if not isinstance(error_data, dict):
                error_data = {"message": response.text}

            msg = error_data.get("message", "") or error_data.get("detail")

            # Every v2 JSON error has a code and v1 errors never do.
            v2_fields = {}
            if error_data.get("code"):
                v2_fields["code"] = error_data["code"]
                details = error_data.get("details")
                if isinstance(details, list):
                    v2_fields["details"] = [
                        detail
                        for detail in details
                        if isinstance(detail, dict) and "field" in detail
                    ]
                retry_after = response.headers.get("Retry-After", "")
                if status_code == 429 and retry_after.isdecimal():
                    v2_fields["retry_after"] = int(retry_after)

            exception_class = _API_STATUS_EXCEPTIONS.get(
                status_code, StardogCloudException
            )
            raise exception_class(msg, status_code, **v2_fields)

        return response

    def _is_v2_request(self, request: httpx.Request) -> bool:
        """Whether the request went to a v2 endpoint. The base URL is left out of the
        check because it can hold a ``/v2/`` of its own."""
        base_path = httpx.URL(self.base_url).path.rstrip("/")
        return request.url.path.startswith(f"{base_path}/v2/")


class Client(BaseClient):
    """
    A synchronous client for interacting with the Stardog Cloud API.

    .. code-block:: python
        :caption: Use ``with stardog.cloud.Client()`` if you want a context-managed client

        >>> from stardog.cloud.api_v2 import VoiceboxTarget
        >>> with stardog.cloud.Client() as client:
        >>>     target = VoiceboxTarget(connection_id="some-id", database="cars")
        >>>     api = client.api_v2(token="my-secret-token", target=target)
        >>>     answer = api.ask("Who produced the most cars in 2023?")

    .. code-block:: python
        :caption: Alternatively, use ``client.close()`` if you want to close a client explicitly:
            **This is needed to avoid resource leaks.** There is no need to close ``close()`` if you are using a context-managed client.

        >>> client = stardog.cloud.Client()
        ...do stuff
        >>> client.close()

    """

    def __init__(
        self,
        base_url: str = StardogCloudAPIEndpoints.US.value,
        timeout: Optional[float] = None,
    ):
        """
        :param base_url: The base URL of the Stardog Cloud API. For Launchpad, its address followed by ``/api``, such as ``https://launchpad.example.com/api``.
        :param timeout: Request timeout in seconds.
        """
        self._base_url = base_url
        self._timeout = timeout
        self._client = httpx.Client(
            base_url=base_url,
            timeout=timeout if timeout is not None else self._DEFAULT_TIMEOUT,
        )

    @property
    def base_url(self) -> str:
        """The base URL of the Stardog Cloud API."""
        return self._base_url

    def __enter__(self):
        self._client.__enter__()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException],
        exc_val: BaseException,
        exc_tb: TracebackType,
    ):
        self._client.__exit__(exc_type, exc_val, exc_tb)

    def close(self):
        """Close transport and proxies. Should be called if this client instance is not
        being used as a context manager."""
        self._client.close()

    def _post(self, path: str, **kwargs) -> httpx.Response:
        response = self._client.post(path, **kwargs)
        return self._handle_response(response)

    def _put(self, path: str, **kwargs) -> httpx.Response:
        response = self._client.put(path, **kwargs)
        return self._handle_response(response)

    def _get(self, path: str, **kwargs) -> httpx.Response:
        response = self._client.get(path, **kwargs)
        return self._handle_response(response)

    def _delete(self, path: str, **kwargs) -> httpx.Response:
        response = self._client.delete(path, **kwargs)
        return self._handle_response(response)

    @contextlib.contextmanager
    def _stream_post(self, path: str, **kwargs):
        """Context manager that yields a streaming httpx.Response for POST requests."""
        with self._client.stream("POST", path, **kwargs) as response:
            if response.is_error:
                response.read()
            yield self._handle_response(response)

    @deprecated(
        "Voicebox app keys are deprecated. Use client.api_v2() with a user API token.",
        category=None,
    )
    def voicebox_app(
        self, app_api_token: str, client_id: Optional[str] = None
    ) -> VoiceboxApp:
        """Initialize the Voicebox app.

        .. deprecated:: 0.23.0
            Voicebox app keys are being retired. Use :obj:`api_v2` with a user API token.

        :param app_api_token: the Voicebox app API token
        :param client_id: a unique identifier to specify the identity of the Voicebox user
        """
        return VoiceboxApp(
            client=self,
            app_api_token=app_api_token,
            client_id=client_id,
            _stacklevel=3,
        )


class AsyncClient(BaseClient):
    """
    An asynchronous client for interacting with the Stardog Cloud API.

    .. code-block:: python
        :caption: Use ``async with stardog.cloud.AsyncClient()`` if you want a context-managed client

        >>> from stardog.cloud.api_v2 import VoiceboxTarget
        >>> async with stardog.cloud.AsyncClient() as client:
        >>>     target = VoiceboxTarget(connection_id="some-id", database="cars")
        >>>     api = client.api_v2(token="my-secret-token", target=target)
        >>>     answer = await api.async_ask("Who produced the most cars in 2023?")

    .. code-block:: python
        :caption: Alternatively, use ``await client.aclose()`` if you want to close a client explicitly.
            **This is needed to avoid resource leaks.** There is no need to close ``aclose()`` if you are using a context-managed client.

        >>> client = stardog.cloud.AsyncClient()
        ...do stuff
        >>> await client.aclose()

    """

    def __init__(
        self,
        base_url: str = StardogCloudAPIEndpoints.US.value,
        timeout: Optional[float] = None,
    ):
        """
        :param base_url: The base URL of the Stardog Cloud API. For Launchpad, its address followed by ``/api``, such as ``https://launchpad.example.com/api``.
        :param timeout: Request timeout in seconds. Defaults to 30s if not provided.
        """
        self._base_url = base_url
        self._timeout = timeout
        self._client = httpx.AsyncClient(
            base_url=base_url,
            timeout=timeout if timeout is not None else self._DEFAULT_TIMEOUT,
        )

    @property
    def base_url(self) -> str:
        """The base URL of the Stardog Cloud API."""
        return self._base_url

    async def __aenter__(self):
        await self._client.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException],
        exc_val: BaseException,
        exc_tb: TracebackType,
    ):
        await self._client.__aexit__(exc_type, exc_val, exc_tb)

    async def aclose(self):
        """Close the transport and proxies. Should be called if this client instance is not
        being used as a context manager.
        """
        await self._client.aclose()

    async def _post(self, path: str, **kwargs) -> httpx.Response:
        response = await self._client.post(path, **kwargs)
        return self._handle_response(response)

    async def _put(self, path: str, **kwargs) -> httpx.Response:
        response = await self._client.put(path, **kwargs)
        return self._handle_response(response)

    async def _get(self, path: str, **kwargs) -> httpx.Response:
        response = await self._client.get(path, **kwargs)
        return self._handle_response(response)

    async def _delete(self, path: str, **kwargs) -> httpx.Response:
        response = await self._client.delete(path, **kwargs)
        return self._handle_response(response)

    @contextlib.asynccontextmanager
    async def _stream_post(self, path: str, **kwargs):
        """Async context manager that yields a streaming httpx.Response for POST requests."""
        async with self._client.stream("POST", path, **kwargs) as response:
            if response.is_error:
                await response.aread()
            yield self._handle_response(response)

    @deprecated(
        "Voicebox app keys are deprecated. Use client.api_v2() with a user API token.",
        category=None,
    )
    def voicebox_app(
        self, app_api_token: str, client_id: Optional[str] = None
    ) -> VoiceboxApp:
        """Initialize the Voicebox app.

        .. deprecated:: 0.23.0
            Voicebox app keys are being retired. Use :obj:`api_v2` with a user API token.

        :param app_api_token: the Voicebox app API token
        :param client_id: a unique identifier to specify the identity of the Voicebox user
        """
        return VoiceboxApp(
            client=self,
            app_api_token=app_api_token,
            client_id=client_id,
            _stacklevel=3,
        )
