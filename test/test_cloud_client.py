import pytest
from unittest.mock import Mock, patch
import httpx
import json
import respx

from stardog.cloud.client import Client, AsyncClient, StardogCloudAPIEndpoints
from stardog.cloud.exceptions import (
    BadRequestException,
    UnauthorizedException,
    ForbiddenException,
    NotFoundException,
    RateLimitExceededException,
    InternalServerException,
    GatewayTimeoutException,
    ServiceUnavailableException,
    StardogCloudException,
)


class TestClientErrorHandling:
    """Test Client error response handling"""

    def setup_method(self):
        """Set up test fixtures"""
        self.client = Client()

    def teardown_method(self):
        """Clean up after tests"""
        self.client.close()

    def test_handle_response_400_bad_request(self):
        """Test 400 Bad Request error handling"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 400
        mock_response.json.return_value = {"message": "Invalid request parameters"}

        with pytest.raises(BadRequestException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message == "Invalid request parameters"
        assert exc_info.value.status_code == 400

    def test_handle_response_401_unauthorized(self):
        """Test 401 Unauthorized error handling"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 401
        mock_response.json.return_value = {"detail": "Authentication required"}

        with pytest.raises(UnauthorizedException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message == "Authentication required"
        assert exc_info.value.status_code == 401

    def test_handle_response_403_forbidden(self):
        """Test 403 Forbidden error handling"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 403
        mock_response.json.return_value = {"message": "Access denied"}

        with pytest.raises(ForbiddenException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message == "Access denied"
        assert exc_info.value.status_code == 403

    def test_handle_response_404_not_found(self):
        """Test 404 Not Found error handling"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 404
        mock_response.json.return_value = {"message": "Resource not found"}

        with pytest.raises(NotFoundException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message == "Resource not found"
        assert exc_info.value.status_code == 404

    def test_handle_response_429_rate_limit(self):
        """Test 429 Rate Limit error handling"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 429
        mock_response.json.return_value = {"message": "Rate limit exceeded"}

        with pytest.raises(RateLimitExceededException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message == "Rate limit exceeded"
        assert exc_info.value.status_code == 429

    def test_handle_response_500_internal_server_error(self):
        """Test 500 Internal Server Error handling"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 500
        mock_response.json.return_value = {"message": "Internal server error"}

        with pytest.raises(InternalServerException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message == "Internal server error"
        assert exc_info.value.status_code == 500

    def test_handle_response_504_gateway_timeout(self):
        """Test 504 Gateway Timeout error handling"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 504
        mock_response.json.return_value = {"message": "Gateway timeout"}

        with pytest.raises(GatewayTimeoutException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message == "Gateway timeout"
        assert exc_info.value.status_code == 504

    def test_handle_response_unknown_error_code(self):
        """Test unknown error code falls back to base exception"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 418  # I'm a teapot
        mock_response.json.return_value = {"message": "I'm a teapot"}

        with pytest.raises(StardogCloudException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message == "I'm a teapot"
        assert exc_info.value.status_code == 418

    def test_handle_response_invalid_json(self):
        """Test error response with invalid JSON"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 400
        mock_response.json.side_effect = json.JSONDecodeError("msg", "doc", 0)
        mock_response.text = "Invalid JSON response"

        with pytest.raises(BadRequestException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message == "Invalid JSON response"
        assert exc_info.value.status_code == 400

    def test_handle_response_empty_message(self):
        """Test error response with empty message"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 400
        mock_response.json.return_value = {"message": ""}

        with pytest.raises(BadRequestException) as exc_info:
            self.client._handle_response(mock_response)

        # Empty string evaluates to None in the error handling logic
        assert exc_info.value.message is None
        assert exc_info.value.status_code == 400

    def test_handle_response_no_message_field(self):
        """Test error response with no message or detail field"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = True
        mock_response.status_code = 400
        mock_response.json.return_value = {"error": "something went wrong"}

        with pytest.raises(BadRequestException) as exc_info:
            self.client._handle_response(mock_response)

        assert exc_info.value.message is None
        assert exc_info.value.status_code == 400

    def test_handle_response_success(self):
        """Test successful response passes through unchanged"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = False
        mock_response.status_code = 200

        result = self.client._handle_response(mock_response)

        assert result is mock_response


class TestClientBasicFunctionality:
    """Test basic Client functionality"""

    def test_client_initialization_default_endpoint(self):
        """Test client initializes with default US endpoint"""
        client = Client()
        assert client.base_url == StardogCloudAPIEndpoints.US.value
        client.close()

    def test_client_initialization_custom_endpoint(self):
        """Test client initializes with custom endpoint"""
        client = Client(base_url=StardogCloudAPIEndpoints.EU)
        assert client.base_url == StardogCloudAPIEndpoints.EU.value
        client.close()

    def test_client_initialization_custom_timeout(self):
        """Test client initializes with custom timeout"""
        client = Client(timeout=60.0)
        assert client._client.timeout.connect == 60.0
        client.close()

    def test_client_context_manager(self):
        """Test client as context manager"""
        with Client() as client:
            assert client._client is not None

    def test_voicebox_app_creation(self):
        """Test voicebox app creation"""
        client = Client()
        voicebox = client.voicebox_app("test-token", "test-client-id")

        assert voicebox.app_api_token == "test-token"
        assert voicebox.client_id == "test-client-id"
        assert voicebox.client is client

        client.close()


class TestClientHTTPMethods:
    """Test Client HTTP methods with mocked responses"""

    def setup_method(self):
        """Set up test fixtures"""
        self.client = Client()

    def teardown_method(self):
        """Clean up after tests"""
        self.client.close()

    def test_post_method(self):
        """Test POST method calls _handle_response"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = False

        with patch.object(
            self.client._client, "post", return_value=mock_response
        ) as mock_post:
            result = self.client._post("/test", json={"key": "value"})

            mock_post.assert_called_once_with("/test", json={"key": "value"})
            assert result is mock_response

    def test_delete_method(self):
        """Test DELETE method calls _handle_response"""
        mock_response = Mock(spec=httpx.Response)
        mock_response.is_error = False

        with patch.object(
            self.client._client, "delete", return_value=mock_response
        ) as mock_delete:
            result = self.client._delete("/test")

            mock_delete.assert_called_once_with("/test")
            assert result is mock_response


class TestAsyncClientBasicFunctionality:
    """Test basic AsyncClient functionality"""

    @pytest.mark.asyncio
    async def test_async_client_initialization_default_endpoint(self):
        """Test async client initializes with default US endpoint"""
        client = AsyncClient()
        assert client.base_url == "https://cloud.stardog.com/api"
        await client.aclose()

    @pytest.mark.asyncio
    async def test_async_client_initialization_custom_timeout(self):
        """Test async client initializes with custom timeout"""
        client = AsyncClient(timeout=90.0)
        assert client._client.timeout.connect == 90.0
        await client.aclose()

    @pytest.mark.asyncio
    async def test_async_client_context_manager(self):
        """Test async client as context manager"""
        async with AsyncClient() as client:
            assert client._client is not None

    @pytest.mark.asyncio
    async def test_async_voicebox_app_creation(self):
        """Test async voicebox app creation"""
        client = AsyncClient()
        voicebox = client.voicebox_app("async-token", "async-client-id")

        assert voicebox.app_api_token == "async-token"
        assert voicebox.client_id == "async-client-id"
        assert voicebox.client is client

        await client.aclose()


class TestClientStreamPost:
    """Test Client._stream_post() method"""

    def setup_method(self):
        self.client = Client()

    def teardown_method(self):
        self.client.close()

    @respx.mock
    def test_stream_post_success(self):
        """Test successful streaming POST returns a context-managed response"""
        respx.post(f"{self.client.base_url}/v1/voicebox/stream/ask").mock(
            return_value=httpx.Response(
                200,
                text='{"result":"hello","pending":false}\n',
            )
        )
        with self.client._stream_post(
            "/v1/voicebox/stream/ask", json={"query": "test"}
        ) as response:
            assert response.status_code == 200

    @respx.mock
    def test_stream_post_401_error(self):
        """Test that HTTP 401 in streaming raises UnauthorizedException"""
        respx.post(f"{self.client.base_url}/v1/voicebox/stream/ask").mock(
            return_value=httpx.Response(401, json={"message": "Unauthorized"})
        )
        with pytest.raises(UnauthorizedException) as exc_info:
            with self.client._stream_post(
                "/v1/voicebox/stream/ask", json={"query": "test"}
            ) as response:
                pass
        assert exc_info.value.status_code == 401

    @respx.mock
    def test_stream_post_500_error(self):
        """Test that HTTP 500 in streaming raises InternalServerException"""
        respx.post(f"{self.client.base_url}/v1/voicebox/stream/ask").mock(
            return_value=httpx.Response(500, json={"message": "Internal server error"})
        )
        with pytest.raises(InternalServerException) as exc_info:
            with self.client._stream_post(
                "/v1/voicebox/stream/ask", json={"query": "test"}
            ) as response:
                pass
        assert exc_info.value.status_code == 500


class TestAsyncClientStreamPost:
    """Test AsyncClient._stream_post() method"""

    def setup_method(self):
        self.client = AsyncClient()

    @respx.mock
    @pytest.mark.asyncio
    async def test_stream_post_success(self):
        """Test successful async streaming POST"""
        respx.post(f"{self.client.base_url}/v1/voicebox/stream/ask").mock(
            return_value=httpx.Response(
                200,
                text='{"result":"hello","pending":false}\n',
            )
        )
        async with self.client._stream_post(
            "/v1/voicebox/stream/ask", json={"query": "test"}
        ) as response:
            assert response.status_code == 200

    @respx.mock
    @pytest.mark.asyncio
    async def test_stream_post_401_error(self):
        """Test that HTTP 401 in async streaming raises UnauthorizedException"""
        respx.post(f"{self.client.base_url}/v1/voicebox/stream/ask").mock(
            return_value=httpx.Response(401, json={"message": "Unauthorized"})
        )
        with pytest.raises(UnauthorizedException) as exc_info:
            async with self.client._stream_post(
                "/v1/voicebox/stream/ask", json={"query": "test"}
            ) as response:
                pass
        assert exc_info.value.status_code == 401


V2_DETAILS = [
    {
        "field": "connection_id",
        "description": 'Must be "B", the conversation\'s connection.',
    },
    {"field": "database", "description": 'Must be "hr", the conversation\'s database.'},
]


def _get_error(response, path="/v2/whoami", base_url=StardogCloudAPIEndpoints.US.value):
    """The exception a GET raises when the server sends ``response``"""
    with respx.mock, Client(base_url=base_url) as client:
        respx.get(f"{base_url}{path}").mock(return_value=response)
        with pytest.raises(StardogCloudException) as exc_info:
            client._get(path)
    return exc_info.value


class TestV2Errors:
    """Test the error fields that only v2 sends"""

    @pytest.mark.parametrize(
        "status, code, exception_class",
        [
            (400, "invalid_request", BadRequestException),
            (401, "invalid_token", UnauthorizedException),
            (403, "forbidden", ForbiddenException),
            (404, "not_found", NotFoundException),
            (429, "rate_limited", RateLimitExceededException),
            (500, "internal_error", InternalServerException),
            (503, "service_unavailable", ServiceUnavailableException),
        ],
    )
    def test_status_and_code(self, status, code, exception_class):
        body = {"code": code, "message": "Nope.", "details": []}
        error = _get_error(httpx.Response(status, json=body))

        assert type(error) is exception_class
        assert error.status_code == status
        assert error.code == code
        assert error.message == "Nope."
        assert error.details == []
        assert error.retry_after is None
        assert str(error) == "Nope."

    def test_details_are_in_str_but_not_in_message(self):
        body = {
            "code": "invalid_request",
            "message": "Request does not match the conversation.",
            "details": V2_DETAILS[:1],
        }
        error = _get_error(httpx.Response(400, json=body))

        assert error.details == V2_DETAILS[:1]
        assert error.message == "Request does not match the conversation."
        assert str(error) == (
            "Request does not match the conversation. "
            '(connection_id: Must be "B", the conversation\'s connection.)'
        )

    @respx.mock
    def test_error_page_that_is_not_utf_8(self):
        page = "<h1>Passerelle d\u00e9faillante</h1>".encode("latin-1")
        respx.get("https://cloud.stardog.com/api/v2/whoami").mock(
            return_value=httpx.Response(502, content=page)
        )
        with pytest.raises(StardogCloudException) as error:
            Client().api_v2("token").whoami()
        assert error.value.status_code == 502

    def test_str_without_a_message(self):
        assert str(StardogCloudException(None, 400, details=V2_DETAILS[:1])).startswith(
            f"({V2_DETAILS[0]['field']}: "
        )

    def test_str_lists_every_detail(self):
        error = BadRequestException("Bad.", 400, details=V2_DETAILS)

        assert str(error) == (
            'Bad. (connection_id: Must be "B", the conversation\'s connection.; '
            'database: Must be "hr", the conversation\'s database.)'
        )

    @pytest.mark.parametrize(
        "header, expected",
        [("5", 5), ("Wed, 21 Oct 2026 07:28:00 GMT", None), (None, None)],
    )
    def test_retry_after_on_429(self, header, expected):
        body = {"code": "rate_limited", "message": "Too many requests.", "details": []}
        headers = {"Retry-After": header} if header else {}
        error = _get_error(httpx.Response(429, json=body, headers=headers))

        assert error.retry_after == expected

    def test_retry_after_only_on_429(self):
        body = {"code": "service_unavailable", "message": "Busy.", "details": []}
        error = _get_error(httpx.Response(503, json=body, headers={"Retry-After": "5"}))

        assert error.retry_after is None

    def test_error_without_code_is_read_as_v1(self):
        """v1 errors never have a code, so nothing else is read from them"""
        body = {"message": "Slow down", "details": V2_DETAILS}
        error = _get_error(
            httpx.Response(429, json=body, headers={"Retry-After": "5"}),
            path="/v1/app",
        )

        assert str(error) == error.message == "Slow down"
        assert error.code is None
        assert error.details == []
        assert error.retry_after is None

    @pytest.mark.parametrize(
        "base_url", [StardogCloudAPIEndpoints.US.value, "https://launchpad.test/api/"]
    )
    def test_server_without_v2(self, base_url):
        page = httpx.Response(404, html="<html>Not Found</html>")
        with respx.mock, Client(base_url=base_url) as client:
            respx.get(f"{base_url.rstrip('/')}/v2/whoami").mock(return_value=page)
            with pytest.raises(NotFoundException) as exc_info:
                client._get("/v2/whoami")

        assert "does not offer the v2 API" in exc_info.value.message
        assert "v4.3.0" in exc_info.value.message
        assert "<html>" not in str(exc_info.value)

    @pytest.mark.parametrize(
        "status, path, base_url",
        [
            (404, "/v1/app", "https://cloud.stardog.com/api"),
            # "v2" here belongs to the server's address, not to the endpoint
            (404, "/v1/app", "https://proxy.test/v2/api"),
            (502, "/v2/whoami", "https://cloud.stardog.com/api"),
        ],
    )
    def test_other_html_errors_keep_the_page_text(self, status, path, base_url):
        page = httpx.Response(status, html="<html>Oops</html>")

        assert _get_error(page, path, base_url).message == "<html>Oops</html>"

    @pytest.mark.parametrize("path", ["/v1/app", "/v2/whoami"])
    @pytest.mark.parametrize("body", ['["down"]', '"down"', "5", "null"])
    def test_json_error_that_is_not_an_object(self, path, body):
        error = _get_error(httpx.Response(502, text=body), path)

        assert error.message == body
        assert error.status_code == 502

    @respx.mock
    def test_stream_error_has_the_v2_fields(self):
        body = {"code": "rate_limited", "message": "Too many.", "details": V2_DETAILS}
        with Client() as client:
            respx.post(f"{client.base_url}/v2/voicebox/stream/ask").mock(
                return_value=httpx.Response(
                    429, json=body, headers={"Retry-After": "5"}
                )
            )
            with pytest.raises(RateLimitExceededException) as exc_info:
                with client._stream_post("/v2/voicebox/stream/ask"):
                    pass

        assert exc_info.value.code == "rate_limited"
        assert exc_info.value.details == V2_DETAILS
        assert exc_info.value.retry_after == 5

    @respx.mock
    @pytest.mark.asyncio
    async def test_async_stream_error_has_the_v2_fields(self):
        body = {"code": "rate_limited", "message": "Too many.", "details": V2_DETAILS}
        async with AsyncClient() as client:
            respx.post(f"{client.base_url}/v2/voicebox/stream/ask").mock(
                return_value=httpx.Response(
                    429, json=body, headers={"Retry-After": "5"}
                )
            )
            with pytest.raises(RateLimitExceededException) as exc_info:
                async with client._stream_post("/v2/voicebox/stream/ask"):
                    pass

        assert exc_info.value.code == "rate_limited"
        assert exc_info.value.details == V2_DETAILS
        assert exc_info.value.retry_after == 5
