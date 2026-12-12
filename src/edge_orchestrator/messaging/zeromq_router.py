import asyncio
import logging

import zmq
import zmq.asyncio
from pydantic import ValidationError

from edge_orchestrator.messaging.interface import MessagingInterface
from edge_orchestrator.models.message import Message

logger = logging.getLogger(__name__)


class ZeroMQRouterTransportError(RuntimeError):
    """Raised when the ROUTER transport is used incorrectly."""


class ZeroMQRouterTransport(MessagingInterface):
    """Asynchronous ROUTER transport for addressed worker messages."""

    def __init__(self, endpoint: str) -> None:
        if not endpoint:
            raise ValueError("Endpoint cannot be empty")

        self._context = zmq.asyncio.Context.instance()
        self._socket = self._context.socket(zmq.ROUTER)
        self._socket.setsockopt(zmq.ROUTER_MANDATORY, 1)
        self._closed = False

        try:
            self._socket.bind(endpoint)
        except zmq.ZMQError as exc:
            self._socket.close(linger=0)
            self._closed = True
            raise ZeroMQRouterTransportError(
                f"Unable to bind ROUTER socket to {endpoint!r}"
            ) from exc

    async def send(self, message: Message) -> None:
        """Send a message using its receiver ID as the ROUTER identity."""
        if message.receiver_id is None:
            raise ValueError("ROUTER messages require a receiver_id")
        await self.send_to(message.receiver_id, message)

    async def send_to(self, identity: str, message: Message) -> None:
        """Send a message to a specific connected DEALER identity."""
        self._ensure_open()
        if not identity:
            raise ValueError("Identity cannot be empty")

        try:
            await self._socket.send_multipart(
                [identity.encode("utf-8"), message.model_dump_json().encode("utf-8")]
            )
        except zmq.ZMQError as exc:
            raise ZeroMQRouterTransportError(
                f"Unable to send message to worker {identity!r}"
            ) from exc

    async def receive(
        self,
        timeout_seconds: float | None = None,
    ) -> Message | None:
        """Receive a message, returning None on timeout and dropping malformed frames."""
        routed = await self.receive_routed(timeout_seconds)
        return None if routed is None else routed[1]

    async def receive_routed(
        self,
        timeout_seconds: float | None = None,
    ) -> tuple[str, Message] | None:
        """Receive a validated message together with its ROUTER routing identity."""
        self._ensure_open()
        if timeout_seconds is not None and timeout_seconds < 0:
            raise ValueError("Timeout cannot be negative")

        loop = asyncio.get_running_loop()
        deadline = (
            None if timeout_seconds is None else loop.time() + timeout_seconds
        )

        while True:
            remaining = None if deadline is None else max(0.0, deadline - loop.time())
            try:
                receive = self._socket.recv_multipart()
                frames = (
                    await receive
                    if remaining is None
                    else await asyncio.wait_for(receive, timeout=remaining)
                )
            except TimeoutError:
                return None
            except zmq.ZMQError as exc:
                if self._closed:
                    raise ZeroMQRouterTransportError("Transport is closed") from exc
                raise ZeroMQRouterTransportError(
                    "Unable to receive a ROUTER message"
                ) from exc

            if len(frames) != 2 or not frames[0]:
                logger.warning("Dropping malformed ROUTER frame sequence")
                continue

            try:
                identity = frames[0].decode("utf-8")
                message = Message.model_validate_json(frames[1])
            except (UnicodeDecodeError, ValidationError, ValueError, TypeError):
                logger.warning("Dropping malformed message from ROUTER peer")
                continue

            if not identity:
                logger.warning("Dropping message with an empty ROUTER identity")
                continue

            return identity, message

    async def close(self) -> None:
        """Close the ROUTER socket without terminating the shared context."""
        if not self._closed:
            self._socket.close(linger=0)
            self._closed = True

    def _ensure_open(self) -> None:
        if self._closed:
            raise ZeroMQRouterTransportError("Transport is closed")
