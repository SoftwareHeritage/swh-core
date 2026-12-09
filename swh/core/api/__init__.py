# Copyright (C) 2015-2025  The Software Heritage developers
# See the AUTHORS file at the top-level directory of this distribution
# License: GNU General Public License version 3, or any later version
# See top-level LICENSE file for more information

from collections import abc
import functools
import importlib
import inspect
import logging
import types
from typing import (
    Any,
    Callable,
    ClassVar,
    Dict,
    Iterable,
    List,
    NoReturn,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
)
import warnings

from flask import Flask, Request, Response, abort, request
import requests
import sentry_sdk
from tenacity import RetryCallState
from tenacity.before_sleep import before_sleep_log
from tenacity.wait import wait_fixed
from werkzeug.exceptions import HTTPException

from swh.core.retry import http_retry, retry_if_exception

from .negotiation import Formatter as FormatterBase
from .negotiation import Negotiator as NegotiatorBase
from .negotiation import negotiate as _negotiate
from .serializers import (
    EncoderT,
    decode_response,
    decode_response_stream,
    encode_data_client,
    exception_to_dict,
    json_dumps,
    json_loads,
    msgpack_dumps,
    msgpack_loads,
)

RETRY_WAIT_INTERVAL = 10

logger = logging.getLogger(__name__)

ALLOWED_SESSION_KWARGS = ("auth", "cert", "headers", "proxies", "verify")


def get_distribution_version_for_class(cls: Type) -> str:
    """Get the version of the module shipping the given class.

    When the class is in module ``swh.a.b.c``, lookup distributions named
    ``swh-a-b-c``, ``swh-a-b`` and ``swh-a`` in turn.
    """
    from importlib.metadata import PackageNotFoundError, version

    components = cls.__module__.split(".")
    for num in range(len(components), 1, -1):
        # The upper bound of `range` is exclusive, this goes from len(components) to 2
        distribution = "-".join(components[:num])
        try:
            distver = version(distribution)
        except PackageNotFoundError:
            continue
        else:
            return f"{distribution}/{distver}"
    else:
        # No distribution metadata found, assume swh-a/devel
        return f"{distribution}/devel"


def format_user_agent(main_version: str, *extra_parameters: str) -> str:
    """Format a user-agent string from a main version and a list of extra parameters,
    which are then parenthesized."""
    if extra_parameters:
        formatted_extra = "; ".join(extra_parameters)
        return f"{main_version} ({formatted_extra})"
    else:
        return main_version


# support for content negotiation


class Negotiator(NegotiatorBase):
    def best_mimetype(self) -> str:
        return request.accept_mimetypes.best_match(
            self.accept_mimetypes, "application/json"
        )

    def _abort(self, status_code: int, err: Optional[str] = None) -> NoReturn:
        abort(status_code, err)


def negotiate(formatter_cls: Type[FormatterBase], *args, **kwargs) -> Callable:
    return _negotiate(Negotiator, formatter_cls, *args, **kwargs)


class Formatter(FormatterBase):
    def _make_response(
        self, body: Union[bytes, Iterable[bytes]], content_type: str
    ) -> Response:
        headers = None
        if isinstance(body, types.GeneratorType):
            # prevent nginx to buffer streamed response
            headers = {"X-Accel-Buffering": "no"}
        return Response(body, content_type=content_type, headers=headers)

    def configure(self, extra_encoders: Optional[List[EncoderT]] = None) -> None:
        self.extra_encoders = extra_encoders


class JSONFormatter(Formatter):
    format = "json"
    mimetypes = ["application/json"]

    def render(self, obj: Any) -> Union[bytes, Iterable[bytes]]:
        if isinstance(obj, types.GeneratorType):

            def json_stream():
                try:
                    yield from (
                        (json_dumps(o, extra_encoders=self.extra_encoders) + b"\n")
                        for o in obj
                    )
                except Exception as exc:
                    yield (json_dumps(exc, extra_encoders=self.extra_encoders) + b"\n")

            return json_stream()
        else:
            return json_dumps(obj, extra_encoders=self.extra_encoders)


class MsgpackFormatter(Formatter):
    format = "msgpack"
    mimetypes = ["application/x-msgpack"]

    def render(self, obj: bytes) -> Union[bytes, Iterable[bytes]]:
        if isinstance(obj, types.GeneratorType):

            def msgpack_stream():
                try:
                    yield from (
                        msgpack_dumps(o, extra_encoders=self.extra_encoders)
                        for o in obj
                    )
                except Exception as exc:
                    yield msgpack_dumps(exc, extra_encoders=self.extra_encoders)

            return msgpack_stream()
        else:
            return msgpack_dumps(obj, extra_encoders=self.extra_encoders)


# base API classes


class RemoteException(Exception):
    """raised when remote returned an out-of-band failure notification, e.g., as a
    HTTP status code or serialized exception

    Attributes:
        response: HTTP response corresponding to the failure

    """

    def __init__(
        self,
        payload: Optional[Any] = None,
        response: Optional[requests.Response] = None,
    ):
        if payload is not None:
            super().__init__(payload)
        else:
            super().__init__()
        self.response = response

    def __str__(self) -> str:
        if (
            self.args
            and isinstance(self.args[0], dict)
            and "type" in self.args[0]
            and "args" in self.args[0]
            and self.response is not None
        ):
            return (
                f"<RemoteException {self.response.status_code} "
                f'{self.args[0]["type"]}: {self.args[0]["args"]}>'
            )
        else:
            return super().__str__()


class TransientRemoteException(RemoteException):
    """Subclass of RemoteException representing errors which are expected
    to be temporary.
    """


class StreamTimeout(Exception):
    """Exception raised when the processing time for a client reading a
    stream response exceeds a given timeout value.
    """

    pass


F = TypeVar("F", bound=Callable)


def remote_api_endpoint(
    path: str,
    method: str = "POST",
    stream_timeout: Optional[float] = None,
    **requests_opts,
) -> Callable[[F], F]:
    def dec(f: F) -> F:
        setattr(f, "_endpoint_path", path)
        setattr(f, "_method", method)
        setattr(f, "_stream_timeout", stream_timeout)
        setattr(f, "_requests_options", requests_opts)
        return f

    return dec


class APIError(Exception):
    """API Error"""

    def __str__(self):
        return "An unexpected error occurred in the backend: {}".format(self.args)


class MetaRPCClient(type):
    """Metaclass for RPCClient, which adds a method for each endpoint
    of the database it is designed to access.

    See for example :class:`swh.indexer.storage.api.client.RemoteStorage`"""

    def __new__(cls, name: str, bases: tuple[type], attributes: Dict[str, Any]):
        # For each method wrapped with @remote_api_endpoint in an API backend
        # (eg. :class:`swh.indexer.storage.IndexerStorage`), add a new
        # method in RemoteStorage, with the same documentation.
        #
        # Note that, despite the usage of decorator magic (eg. functools.wrap),
        # this never actually calls an IndexerStorage method.
        backend_class = attributes.get("backend_class", None)
        for base in bases:
            if backend_class is not None:
                break
            backend_class = getattr(base, "backend_class", None)
        if backend_class:
            for meth_name, meth in backend_class.__dict__.items():
                if hasattr(meth, "_endpoint_path"):
                    cls.__add_endpoint(meth_name, meth, attributes)
        return super().__new__(cls, name, bases, attributes)

    @staticmethod
    def __add_endpoint(
        meth_name: str,
        meth: Callable,
        attributes: Dict[str, Any],
    ):
        wrapped_meth = inspect.unwrap(meth)

        @functools.wraps(meth)  # Copy signature and doc
        def meth_(*args, **kwargs):
            # Match arguments and parameters
            post_data = inspect.getcallargs(wrapped_meth, *args, **kwargs)

            # Remove arguments that should not be passed
            self = post_data.pop("self")
            post_data.pop("cur", None)
            post_data.pop("db", None)

            # Send the request.
            return self._post(
                meth._endpoint_path,
                post_data,
                meth._stream_timeout,
                **meth._requests_options,
            )

        if meth_name not in attributes:
            attributes[meth_name] = meth_


class RPCClient(metaclass=MetaRPCClient):
    """Proxy to an internal SWH RPC.

    Arguments:
      url: base url for the RPC endpoints
      timeout: request timeout. Can be a pair of floats, used to distinguish
        between connection and read timeouts.
      chunk_size: used for iteration on chunked responses
      max_retries: number of automatic retries issued for requests
      pool_connections: number of connections instantiated in the default connection pool
      pool_maxsize: maximum size of the connection pool
      adapter_kwargs: extra keyword arguments to pass to the
        :class:`requests.adapters.HTTPAdapter`
      api_exception: The exception class to raise in case of communication error
        with the server.
      reraise_exceptions: On server errors, if any of the exception classes in
        this list has the same name as the error name, then the exception will
        be instantiated and raised instead of a generic RemoteException.
      enable_requests_retry: If set to :const:`True`, requests sent by the client will
        be retried when encountering specific errors. Default policy is to retry when
        connection errors or transient remote exceptions are raised. Subclasses can
        change that policy by overriding the :meth:`retry_policy` method.
      session_kwargs: keyword arguments passed to the :class:`requests.Session` used to
        make all requests. Commonly useful parameters include ``auth``, ``headers`` and
        ``verify``.
    """

    backend_class: ClassVar[Optional[type]] = None
    """For each method of `backend_class` decorated with
    :func:`remote_api_endpoint`, a method with the same prototype and
    docstring will be added to this class. Calls to this new method will
    be translated into HTTP requests to a remote server.

    This backend class will never be instantiated, it only serves as
    a template."""

    api_exception: Type[Exception] = APIError
    """The exception class to raise in case of communication error with
    the server."""

    reraise_exceptions: List[Type[Exception]] = []
    """On server errors, if any of the exception classes in this list
    has the same name as the error name, then the exception will
    be instantiated and raised instead of a generic RemoteException."""

    extra_type_encoders: List[EncoderT] = []
    """Value of `extra_encoders` passed to `json_dumps` or `msgpack_dumps`
    to be able to serialize more object types."""
    extra_type_decoders: Dict[str, Callable] = {}
    """Value of `extra_decoders` passed to `json_loads` or `msgpack_loads`
    to be able to deserialize more object types."""
    enable_requests_retry: bool = False
    """If set to :const:`True`, requests sent by the client will be retried
    when encountering specific errors. Default policy is to retry when connection
    errors or transient remote exceptions are raised. Subclasses can change that
    policy by overriding the :meth:`retry_policy` method."""

    def __init__(
        self,
        url: str,
        timeout: Union[None, Tuple[float, float], List[float], float] = None,
        chunk_size: int = 65536,
        max_retries: int = 3,
        pool_connections: int = 20,
        pool_maxsize: int = 100,
        adapter_kwargs: Optional[Dict[str, Any]] = None,
        api_exception: Optional[Type[Exception]] = None,
        reraise_exceptions: Optional[List[Type[Exception]]] = None,
        enable_requests_retry: Optional[bool] = None,
        session_kwargs: Optional[Dict[str, Any]] = None,
        content_type: str = "application/x-msgpack",
        **kwargs,
    ):
        if api_exception:
            self.api_exception = api_exception
        if reraise_exceptions:
            self.reraise_exceptions = reraise_exceptions
        if enable_requests_retry is not None:
            self.enable_requests_retry = enable_requests_retry
        base_url = url if url.endswith("/") else url + "/"
        self.url = base_url
        self.content_type = content_type

        self.session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(
            max_retries=max_retries,
            pool_connections=pool_connections,
            pool_maxsize=pool_maxsize,
            **(adapter_kwargs or {}),
        )
        self.session.mount(self.url, adapter)

        user_agent_components: List[str] = [
            *self._get_module_versions(),
            str(self.session.headers["User-Agent"]),  # pull the python-requests version
            "+https://www.softwareheritage.org",  # contact information
        ]
        self.session.headers.update(
            {"User-Agent": format_user_agent(*user_agent_components)}
        )

        for arg, value in (session_kwargs or {}).items():
            if arg not in ALLOWED_SESSION_KWARGS:
                raise ValueError(f"Unknown Keyword argument for session {arg}")
            if arg == "headers":
                self.session.headers.update(value)
            elif arg == "auth":
                if not isinstance(value, (tuple, list)) or len(value) != 2:
                    raise ValueError(
                        "Session auth parameter needs to be a list with two values"
                    )
                self.session.auth = tuple(value)
            else:
                setattr(self.session, arg, value)

        if isinstance(timeout, list):
            if len(timeout) != 2:
                raise ValueError(
                    "timeout must be a pair of (connect, read) floats, not %r" % timeout
                )
            timeout = (timeout[0], timeout[1])
        self.timeout = timeout

        self.chunk_size = chunk_size

        if self.enable_requests_retry:

            retry = http_retry(
                retry=self.retry_policy,
                wait=wait_fixed(RETRY_WAIT_INTERVAL),
                before_sleep=before_sleep_log(logger, logging.WARNING),
            )
            setattr(self, "_get", retry(self._get))
            setattr(self, "_post", retry(self._post))

    def retry_policy(self, retry_state: RetryCallState) -> bool:
        return retry_if_exception(
            retry_state,
            lambda e: (
                isinstance(e, TransientRemoteException)
                or (
                    isinstance(e, self.api_exception)
                    and isinstance(e.args[0], requests.exceptions.ConnectionError)
                )
            ),
        )

    @classmethod
    def _get_module_versions(cls) -> List[str]:
        if not hasattr(cls, "_module_versions"):
            versions = []
            versions.append(get_distribution_version_for_class(cls))
            if cls != RPCClient:
                versions.append(get_distribution_version_for_class(RPCClient))
            setattr(cls, "_module_versions", versions)

        return getattr(cls, "_module_versions")

    def _url(self, endpoint: str) -> str:
        return "%s%s" % (self.url, endpoint)

    def raw_verb(self, verb: str, endpoint: str, **requests_opts) -> Any:
        if "chunk_size" in requests_opts:
            # if the chunk_size argument has been passed, consider the user
            # also wants stream=True, otherwise, what's the point.
            requests_opts["stream"] = True
        if self.timeout and "timeout" not in requests_opts:
            requests_opts["timeout"] = self.timeout
        try:
            return getattr(self.session, verb)(self._url(endpoint), **requests_opts)
        except requests.exceptions.ConnectionError as e:
            raise self.api_exception(e)

    def _post(
        self,
        endpoint: str,
        data: Any,
        stream_timeout: Optional[float] = None,
        **requests_opts,
    ) -> Any:
        if isinstance(data, (abc.Iterator, abc.Generator)):
            data = (self._encode_data(x) for x in data)
        else:
            data = self._encode_data(data)
        response = self.raw_verb(
            "post",
            endpoint,
            data=data,
            headers={
                "content-type": self.content_type,
                "accept": self.content_type,
            },
            **requests_opts,
        )
        if (
            requests_opts.get("stream")
            or response.headers.get("transfer-encoding") == "chunked"
        ):
            chunk_size = requests_opts.pop("chunk_size", self.chunk_size)
            return self._decode_stream_response(
                response, chunk_size, stream_timeout=stream_timeout
            )
        else:
            return self._decode_response(response)

    def _encode_data(self, data: Any) -> bytes:
        return encode_data_client(
            data, self.content_type, extra_encoders=self.extra_type_encoders
        )

    _post_stream = _post

    def _get(
        self, endpoint: str, stream_timeout: Optional[float] = None, **requests_opts
    ) -> Any:
        response = self.raw_verb(
            "get", endpoint, headers={"accept": self.content_type}, **requests_opts
        )
        if (
            requests_opts.get("stream")
            or response.headers.get("transfer-encoding") == "chunked"
        ):
            chunk_size = requests_opts.pop("chunk_size", self.chunk_size)
            return self._decode_stream_response(
                response, chunk_size, stream_timeout=stream_timeout
            )
        else:
            return self._decode_response(response)

    def _get_stream(self, endpoint: str, **opts) -> Iterable[Any]:
        return self._get(endpoint, stream=True, **opts)

    def raise_for_status(self, response) -> None:
        """check response HTTP status code and raise an exception if it denotes an
        error; do nothing otherwise

        """
        status_code = response.status_code
        status_class = response.status_code // 100

        exception: Optional[Exception] = None

        if status_code == 404:
            exception = RemoteException(payload="404 not found", response=response)

        elif status_class == 4:
            exc_data = self._decode_response(response, check_status=False)
            if isinstance(exc_data, dict):
                for exc_type in self.reraise_exceptions:
                    if exc_type.__name__ == exc_data["type"]:
                        exception = exc_type(*exc_data["args"])
                        break
                else:
                    exception = RemoteException(payload=exc_data, response=response)
            else:
                # Typically, because the error is from a reverse proxy not aware of this
                # RPC protocol, so response's content-type is text/html
                exception = APIError(exc_data, response)

        elif status_class == 5:
            cls: Type[RemoteException]
            if status_code in (502, 503):
                # This isn't a generic HTTP client and we know the server does
                # not support the Retry-After header, so we do not implement
                # it here either.
                cls = TransientRemoteException
            else:
                cls = RemoteException
            exc_data = self._decode_response(response, check_status=False)
            exception = cls(payload=exc_data, response=response)

        if exception:
            exception.add_note(f"Request: {response.request.method} {response.url}")
            if response.request.url != response.url:
                exception.add_note(f"Redirected from: {response.request.url}")
            raise exception from None

        if status_class != 2:
            raise RemoteException(
                payload=f"API HTTP error: {status_code} {response.content!r}",
                response=response,
            )

    def _decode_response(
        self, response: requests.Response, check_status: bool = True
    ) -> Any:
        if check_status:
            self.raise_for_status(response)
        return decode_response(response, extra_decoders=self.extra_type_decoders)

    def _decode_stream_response(
        self,
        response: requests.Response,
        chunk_size: int,
        stream_timeout: Optional[float] = None,
    ) -> Iterable[Any]:
        self.raise_for_status(response)
        yield from decode_response_stream(
            response,
            chunk_size,
            extra_decoders=self.extra_type_decoders,
            stream_timeout=stream_timeout,
        )

    def __repr__(self) -> str:
        return "<{} url={}>".format(self.__class__.__name__, self.url)


class BytesRequest(Request):
    """Request with proper escaping of arbitrary byte sequences."""

    encoding = "utf-8"
    encoding_errors = "surrogateescape"


ENCODERS: Dict[str, Callable[[Any, Optional[List[EncoderT]]], bytes]] = {
    "application/x-msgpack": msgpack_dumps,
    "application/json": json_dumps,
}


def encode_data_server(
    data: Any,
    content_type: str = "application/x-msgpack",
    extra_type_encoders: Optional[List[EncoderT]] = None,
) -> Response:
    encoded_data = ENCODERS[content_type](data, extra_type_encoders)
    return Response(
        encoded_data,
        mimetype=content_type,
    )


def decode_request(
    request: Request, extra_decoders: Optional[Dict[str, Callable]] = None
) -> Any:
    content_type = request.mimetype
    data = request.get_data()
    if not data:
        return {}

    if content_type == "application/x-msgpack":
        r = msgpack_loads(data, extra_decoders=extra_decoders)
    elif content_type == "application/json":
        r = json_loads(data, extra_decoders=extra_decoders)
    else:
        raise ValueError("Wrong content type `%s` for API request" % content_type)

    return r


def error_handler(
    exception: BaseException, encoder=encode_data_server, status_code: int = 500
) -> Response:
    """Error handler to be registered using flask's error-handling decorator
    ``app.errorhandler``.

    This is used for exceptions that are expected in the normal execution flow of the
    RPC-ed API, in which case the status code should be set to a value in the 4xx range,
    as well as for exceptions that are unexpected (generally, a bare
    :class:`Exception`), and for which the status code should be kept in the 5xx class.

    This function only captures exceptions as sentry errors if the status code is in the
    5xx range and not 502/503/504, as "expected exceptions" in the 4xx range are more,
    likely to be handled on the client side; and 502/503/504 are "transient" exceptions
    that should be resolved with client retries.

    """
    status_class = status_code // 100
    if status_class == 5 and status_code not in (502, 503, 504):
        logger.exception(exception)
        sentry_sdk.capture_exception(exception)

    response = encoder(exception_to_dict(exception))
    if isinstance(exception, HTTPException):
        response.status_code = exception.code
    else:
        response.status_code = status_code
    return response


class RPCServerApp(Flask):
    """For each endpoint of the given `backend_class`, tells app.route to call
    a function that decodes the request and sends it to the backend object
    provided by the factory.

    :param backend_class:
        The class of the backend, which will be analyzed to look
        for API endpoints.
    :param backend_factory:
        A function with no argument that returns an instance of
        `backend_class`. If unset, defaults to calling `backend_class`
        constructor directly.

    For each method 'do_x()' of the ``backend_factory``, subclasses may implement
    two methods: ``pre_do_x(self, kw)`` and ``post_do_x(self, ret, kw)`` that will
    be called respectively before and after ``do_x(**kw)``. ``kw`` is the dict
    of request parameters, and ``ret`` is the return value of ``do_x(**kw)``.
    """

    request_class = BytesRequest

    extra_type_encoders: List[Tuple[type, str, Callable]] = []
    """Value of `extra_encoders` passed to `json_dumps` or `msgpack_dumps`
    to be able to serialize more object types."""
    extra_type_decoders: Dict[str, Callable] = {}
    """Value of `extra_decoders` passed to `json_loads` or `msgpack_loads`
    to be able to deserialize more object types."""

    method_decorators: List[Callable[[Callable], Callable]] = []
    """List of decorators to all methods generated from the ``backend_class``."""

    exception_status_codes: List[Tuple[Union[Type[BaseException], str], int]] = [
        # Default to "Internal Server Error" for most exceptions:
        (Exception, 500),
        # These errors are noisy, and are better logged on the caller's side after
        # it retried a few times:
        ("psycopg.errors.OperationalError", 503),
        # Subclass of OperationalError; but it is unlikely to be solved after retries
        # (short of getting more cache hits) because this is usually caused by the query
        # size instead of a transient failure
        ("psycopg.errors.QueryCanceled", 500),
        # Often a transient error because of connectivity issue with, or restart of,
        # the Kafka brokers:
        ("swh.journal.writer.kafka.KafkaDeliveryError", 503),
    ]
    """Pairs of ``(exception, status_code)`` where ``exception`` is either an
    exception class or a a dotted exception name to be imported (and ignored if import
    fails) and ``status_code`` is the HTTP code that should be returned when an instance
    of this exception is raised.

    If a raised exception is an instance of a subclass of two classes defined here,
    the most specific class wins, according Flask's MRO-based resolution."""

    def __init__(
        self,
        *args,
        backend_class: Optional[Any] = None,
        backend_factory: Optional[Callable[[], Any]] = None,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.add_backend_class(backend_class, backend_factory)
        self._register_error_handlers()

    def _register_error_handlers(self):
        for exception, status_code in self.exception_status_codes:
            if isinstance(exception, str):
                module_path, class_name = exception.rsplit(".", 1)
                try:
                    module = importlib.import_module(module_path, package=__package__)
                except ImportError as e:
                    logger.debug("Could not import %s: %r", exception, e)
                    continue
                exception = getattr(module, class_name)

            self.register_error_handler(
                exception, functools.partial(error_handler, status_code=status_code)
            )

    def add_backend_class(
        self,
        backend_class: Optional[Any],
        backend_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        if backend_class is None and backend_factory is not None:
            raise ValueError(
                "backend_factory should only be provided if backend_class is"
            )

        if backend_class is not None:
            backend_factory = backend_factory or backend_class
            for meth_name, meth in backend_class.__dict__.items():
                if hasattr(meth, "_endpoint_path"):
                    self.__add_endpoint(meth_name, meth, backend_factory)

    def __add_endpoint(
        self, meth_name: str, meth: Callable, backend_factory: Callable[[], Any]
    ) -> None:
        from flask import request

        @negotiate(MsgpackFormatter, extra_encoders=self.extra_type_encoders)
        @negotiate(JSONFormatter, extra_encoders=self.extra_type_encoders)
        @functools.wraps(meth)  # Copy signature and doc
        def f() -> Any:
            # Call the actual code
            pre_hook = getattr(self, f"pre_{meth_name}", None)
            post_hook = getattr(self, f"post_{meth_name}", None)
            obj_meth = getattr(backend_factory(), meth_name)
            kw = decode_request(request, extra_decoders=self.extra_type_decoders)

            if pre_hook is not None:
                pre_hook(kw)
            ret = obj_meth(**kw)

            if post_hook is not None:
                post_hook(ret, kw)

            return ret

        for decorator in self.method_decorators:
            f = decorator(f)

        self.route("/" + getattr(meth, "_endpoint_path"), methods=["POST"])(f)

    def setup_psycopg_errorhandlers(self) -> None:
        """Deprecated method; error handlers are now setup in the constructor."""
        warnings.warn(
            "setup_psycopg_errorhandlers has no effect; error handlers are now setup "
            "by the constructor.",
            DeprecationWarning,
        )
