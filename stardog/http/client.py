import socket
import sys

import requests
import requests.adapters
import requests.auth
import requests_toolbelt.multipart as multipart
from urllib3.connection import HTTPConnection

from .. import exceptions as exceptions


def _keepalive_socket_options(idle=30, interval=10, count=12):
    # macOS calls the idle time TCP_KEEPALIVE, which Python only exports from 3.10
    if sys.platform == "darwin":
        idle_option = getattr(socket, "TCP_KEEPALIVE", 0x10)
    else:
        idle_option = getattr(socket, "TCP_KEEPIDLE", None)

    tcp_options = [
        (idle_option, idle),
        (getattr(socket, "TCP_KEEPINTVL", None), interval),
        (getattr(socket, "TCP_KEEPCNT", None), count),
    ]
    return (
        HTTPConnection.default_socket_options
        + [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
        + [
            (socket.IPPROTO_TCP, opt, val)
            for opt, val in tcp_options
            if opt is not None
        ]
    )


class _KeepAliveAdapter(requests.adapters.HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        kwargs["socket_options"] = _keepalive_socket_options()
        super().init_poolmanager(*args, **kwargs)

    def proxy_manager_for(self, proxy, **kwargs):
        kwargs["socket_options"] = _keepalive_socket_options()
        return super().proxy_manager_for(proxy, **kwargs)


class Client:
    DEFAULT_ENDPOINT = "http://localhost:5820"
    DEFAULT_USERNAME = "admin"
    DEFAULT_PASSWORD = "admin"

    def __init__(
        self,
        endpoint=None,
        database=None,
        username=None,
        password=None,
        session=None,
        auth=None,
        run_as=None,
    ):
        self.url = endpoint if endpoint else self.DEFAULT_ENDPOINT

        # XXX this might not be right when the auth object is used.  Ideally we could drop storing this
        # information with this object but it is used when a store procedure is made as the "creator"
        self.username = username if username else self.DEFAULT_USERNAME

        if database:
            self.url = "{}/{}".format(self.url, database)

        if session is None:
            self.session = requests.Session()
            self.session.mount("http://", _KeepAliveAdapter())
            self.session.mount("https://", _KeepAliveAdapter())
        elif isinstance(session, requests.Session):
            # allows using e.g. proxy configuration defined explicitly
            # besides standard environment variables like http_proxy, https_proxy, no_proxy and curl_ca_bundle
            self.session = session
        else:
            raise TypeError(
                f"type(session) = {type(session)} must be a valid requests.Session object."
            )

        if auth is None:
            auth = requests.auth.HTTPBasicAuth(
                self.username, password if password else self.DEFAULT_PASSWORD
            )
        self.session.auth = auth

        if run_as:
            self.session.headers.update({"SD-Run-As": run_as})

    def post(self, path, **kwargs):
        return self.__wrap(self.session.post(self.url + path, **kwargs))

    def put(self, path, **kwargs):
        return self.__wrap(self.session.put(self.url + path, **kwargs))

    def get(self, path, **kwargs):
        return self.__wrap(self.session.get(self.url + path, **kwargs))

    def delete(self, path, **kwargs):
        return self.__wrap(self.session.delete(self.url + path, **kwargs))

    def close(self):
        self.session.close()

    def __wrap(self, request):
        if not request.ok:
            try:
                msg = request.json()
            except ValueError:
                # sometimes errors come as strings
                msg = {"message": request.text}

            raise exceptions.StardogException(
                "[{}] {}: {}".format(
                    request.status_code, msg.get("code", ""), msg.get("message", "")
                ),
                request.status_code,
                msg.get("code"),
            )

        return request

    def _multipart(self, response):
        decoder = multipart.decoder.MultipartDecoder.from_response(response)
        return [part.content for part in decoder.parts]
