class StardogCloudException(Exception):
    """Base exception of all exceptions raised by the ``stardog.cloud`` subpackage."""

    def __init__(
        self, message, status_code=None, code=None, details=None, retry_after=None
    ):
        """
        :param message: the message the server sent
        :param status_code: the HTTP status code
        :param code: a stable name for the kind of error, such as ``"invalid_request"``. Only the v2 API sends one.
        :param details: the request fields the error is about, each a dict with ``field`` and ``description``. Only the v2 API sends them; otherwise an empty list.
        :param retry_after: how many seconds to wait before trying again, if the v2 API said so in a 429 response
        """
        self.message = message
        self.status_code = status_code
        self.code = code
        self.details = details or []
        self.retry_after = retry_after
        super().__init__(self.message)

    def __str__(self):
        if not self.details:
            return super().__str__()
        details = "; ".join(
            f"{detail.get('field')}: {detail.get('description')}"
            for detail in self.details
        )
        return f"{self.message or ''} ({details})".strip()


class BadRequestException(StardogCloudException):
    """Exception when Stardog Cloud API replies with a 400 Bad Request"""

    pass


class UnauthorizedException(StardogCloudException):
    """Exception when Stardog Cloud API replies with a 401 Unauthorized"""

    pass


class ForbiddenException(StardogCloudException):
    """Exception when Stardog Cloud API replies with a 403 Forbidden"""

    pass


class NotFoundException(StardogCloudException):
    """Exception when Stardog Cloud API replies with a 404 Not Found"""

    pass


class RateLimitExceededException(StardogCloudException):
    """Exception when Stardog Cloud API replies with a 429 Too Many Requests"""

    pass


class InternalServerException(StardogCloudException):
    """Exception when Stardog Cloud API replies with a 500 Internal Server Error"""

    pass


class ServiceUnavailableException(StardogCloudException):
    """Exception when Stardog Cloud API replies with a 503 Service Unavailable"""

    pass


class GatewayTimeoutException(StardogCloudException):
    """Exception when Stardog Cloud API replies with a 504 Gateway Timeout Error"""

    pass


_API_STATUS_EXCEPTIONS = {
    400: BadRequestException,
    401: UnauthorizedException,
    403: ForbiddenException,
    404: NotFoundException,
    429: RateLimitExceededException,
    500: InternalServerException,
    503: ServiceUnavailableException,
    504: GatewayTimeoutException,
}
