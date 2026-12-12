from uuid import uuid4

import pytest
import zmq
import zmq.asyncio

from edge_orchestrator.messaging.zeromq_router import (
    ZeroMQRouterTransport,
    ZeroMQRouterTransportError,
)
from edge_orchestrator.messaging.zeromq_transport import ZeroMQTransport
from edge_orchestrator.models.message import Message, MessageType


@pytest.fixture
async def router_setup():
    endpoint = f"inproc://test-router-{uuid4()}"
    router = ZeroMQRouterTransport(endpoint)
    worker = ZeroMQTransport(endpoint, identity="worker-router-test")

    yield router, worker

    await worker.close()
    await router.close()


@pytest.mark.asyncio
async def test_router_receives_dealer_message_with_identity(router_setup):
    router, worker = router_setup
    message = Message(
        message_type=MessageType.WORKER_REGISTER,
        sender_id="worker-router-test",
    )

    await worker.send(message)
    identity, received = await router.receive_routed(timeout_seconds=1)

    assert identity == "worker-router-test"
    assert received is not None
    assert received.message_id == message.message_id


@pytest.mark.asyncio
async def test_router_sends_reply_to_dealer(router_setup):
    router, worker = router_setup
    registration = Message(
        message_type=MessageType.WORKER_REGISTER,
        sender_id="worker-router-test",
    )
    await worker.send(registration)
    await router.receive_routed(timeout_seconds=1)

    response = Message(
        message_type=MessageType.WORKER_REGISTERED,
        sender_id="master",
        receiver_id="worker-router-test",
        correlation_id=registration.message_id,
        payload={"accepted": True, "worker_id": "worker-router-test"},
    )
    await router.send_to("worker-router-test", response)

    received = await worker.receive(timeout_seconds=1)

    assert received is not None
    assert received.message_id == response.message_id
    assert received.correlation_id == registration.message_id


@pytest.mark.asyncio
async def test_router_drops_malformed_messages_and_keeps_receiving(router_setup):
    router, worker = router_setup
    await worker._socket.send_string("not-json")

    valid_message = Message(
        message_type=MessageType.WORKER_HEARTBEAT,
        sender_id="worker-router-test",
    )
    await worker.send(valid_message)

    identity, received = await router.receive_routed(timeout_seconds=1)

    assert identity == "worker-router-test"
    assert received is not None
    assert received.message_id == valid_message.message_id


@pytest.mark.asyncio
async def test_router_receive_timeout(router_setup):
    router, _ = router_setup

    assert await router.receive_routed(timeout_seconds=0.01) is None


@pytest.mark.asyncio
async def test_router_rejects_negative_timeout(router_setup):
    router, _ = router_setup

    with pytest.raises(ValueError, match="Timeout cannot be negative"):
        await router.receive_routed(timeout_seconds=-1)


@pytest.mark.asyncio
async def test_router_rejects_send_without_receiver_id(router_setup):
    router, _ = router_setup
    message = Message(
        message_type=MessageType.WORKER_SHUTDOWN,
        sender_id="master",
    )

    with pytest.raises(ValueError, match="receiver_id"):
        await router.send(message)


@pytest.mark.asyncio
async def test_router_rejects_send_after_close(router_setup):
    router, _ = router_setup
    await router.close()

    with pytest.raises(ZeroMQRouterTransportError, match="closed"):
        await router.send_to(
            "worker-router-test",
            Message(
                message_type=MessageType.WORKER_SHUTDOWN,
                sender_id="master",
            ),
        )


@pytest.mark.asyncio
async def test_router_rejects_non_router_socket_protocol():
    endpoint = f"inproc://test-router-bad-endpoint-{uuid4()}"
    dealer = zmq.asyncio.Context.instance().socket(zmq.DEALER)
    dealer.bind(endpoint)

    try:
        with pytest.raises(ZeroMQRouterTransportError, match="bind"):
            ZeroMQRouterTransport(endpoint)
    finally:
        dealer.close(linger=0)
