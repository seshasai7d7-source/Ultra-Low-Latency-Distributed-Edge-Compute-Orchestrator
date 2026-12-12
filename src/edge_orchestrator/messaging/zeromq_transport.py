
import asyncio
import logging
from uuid import uuid4

import zmq
import zmq.asyncio
from pydantic import ValidationError

from edge_orchestrator.messaging.interface import MessagingInterface
from edge_orchestrator.models.message import Message

logger = logging.getLogger(__name__)


class ZeroMQTransportError(RuntimeError):
    """Raised when the ZeroMQ transport is used incorrectly."""


class ZeroMQTransport(MessagingInterface):
    """Asynchronous ZeroMQ transport using a DEALER socket."""

    def __init__(
        self,
        endpoint: str,
        identity: str | None = None,
    ) -> None:
        if not endpoint:
            raise ValueError("Endpoint cannot be empty")
        if identity == "":
            raise ValueError("Identity cannot be empty")

        self._context = zmq.asyncio.Context.instance()
        self._socket = self._context.socket(zmq.DEALER)
        self._identity = identity or f"worker-{uuid4()}"
        self._socket.setsockopt(zmq.IDENTITY, self._identity.encode("utf-8"))

        self._closed = False
        try:
            self._socket.connect(endpoint)
        except zmq.ZMQError as exc:
            self._socket.close(linger=0)
            self._closed = True
            raise ZeroMQTransportError(
                f"Unable to connect DEALER socket to {endpoint!r}"
            ) from exc

    @property
    def identity(self) -> str:
        """Return the unique ZeroMQ identity assigned to this DEALER."""
        return self._identity

    async def send(self, message: Message) -> None:
        """Serialize and send a message."""
        if self._closed:
            raise ZeroMQTransportError("Transport is closed")

        try:
            await self._socket.send_string(message.model_dump_json())
        except zmq.ZMQError as exc:
            raise ZeroMQTransportError("Unable to send message") from exc

    async def receive(
        self,
        timeout_seconds: float | None = None,
    ) -> Message | None:
        """Receive and deserialize a message."""
        if self._closed:
            raise ZeroMQTransportError("Transport is closed")

        if timeout_seconds is not None and timeout_seconds < 0:
            raise ValueError("Timeout cannot be negative")

        loop = asyncio.get_running_loop()
        deadline = (
            None if timeout_seconds is None else loop.time() + timeout_seconds
        )

        while True:
            remaining = None if deadline is None else max(0.0, deadline - loop.time())
            try:
                receive = self._socket.recv_string()
                raw_message = (
                    await receive
                    if remaining is None
                    else await asyncio.wait_for(receive, timeout=remaining)
                )
            except TimeoutError:
                return None
            except zmq.ZMQError as exc:
                if self._closed:
                    raise ZeroMQTransportError("Transport is closed") from exc
                raise ZeroMQTransportError("Unable to receive message") from exc

            try:
                return Message.model_validate_json(raw_message)
            except (ValidationError, ValueError, TypeError):
                logger.warning("Dropping malformed message received by DEALER")

    async def close(self) -> None:
        """Close the socket and release its resources."""
        if not self._closed:
            self._socket.close(linger=0)
            self._closed = True
