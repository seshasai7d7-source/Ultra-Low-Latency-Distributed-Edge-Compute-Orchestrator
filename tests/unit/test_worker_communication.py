import asyncio
import socket
from uuid import uuid4

import pytest

from edge_orchestrator.messaging.zeromq_router import ZeroMQRouterTransport
from edge_orchestrator.models.message import Message, MessageType
from edge_orchestrator.models.task import Task
from edge_orchestrator.worker.communication import (
    WorkerCommunicationLoop,
    WorkerRegistrationError,
)


@pytest.fixture
async def router_endpoint():
    endpoint = f"inproc://test-worker-loop-{uuid4()}"
    router = ZeroMQRouterTransport(endpoint)

    yield endpoint, router

    await router.close()


async def receive_type(
    router: ZeroMQRouterTransport,
    message_type: MessageType,
    timeout_seconds: float = 3.0,
) -> tuple[str, Message]:
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    while True:
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise TimeoutError(f"Did not receive {message_type.value}")
        routed = await router.receive_routed(timeout_seconds=remaining)
        if routed is None:
            raise TimeoutError(f"Did not receive {message_type.value}")
        if routed[1].message_type == message_type:
            return routed


async def register_worker(
    router: ZeroMQRouterTransport,
    worker: WorkerCommunicationLoop,
) -> Message:
    start_task = asyncio.create_task(worker.start())
    identity, registration = await receive_type(
        router,
        MessageType.WORKER_REGISTER,
    )
    assert identity == worker.worker_id

    acknowledgement = Message(
        message_type=MessageType.WORKER_REGISTERED,
        sender_id="master",
        receiver_id=worker.worker_id,
        correlation_id=registration.message_id,
        payload={
            "accepted": True,
            "worker_id": worker.worker_id,
            "configuration": {},
        },
    )
    await router.send_to(worker.worker_id, acknowledgement)
    await start_task
    return registration


async def dispatch_task(
    router: ZeroMQRouterTransport,
    worker: WorkerCommunicationLoop,
    task: Task,
) -> Message:
    dispatch = Message(
        message_type=MessageType.TASK_DISPATCH,
        sender_id="master",
        receiver_id=worker.worker_id,
        payload={"task": task.model_dump(mode="json")},
    )
    await router.send_to(worker.worker_id, dispatch)
    return dispatch


@pytest.mark.asyncio
async def test_worker_registers_using_approved_payload_contract(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(
        endpoint,
        worker_id="worker-registration",
        capabilities={"python": "3.11"},
        metadata={"zone": "edge-a"},
        heartbeat_interval_seconds=60,
    )

    try:
        registration = await register_worker(router, worker)

        assert registration.payload == {
            "worker_id": "worker-registration",
            "capabilities": {"python": "3.11"},
            "metadata": {"zone": "edge-a"},
        }
        assert worker.status == "IDLE"
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_worker_registration_timeout_closes_transport(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(
        endpoint,
        registration_timeout_seconds=0.02,
    )

    with pytest.raises(WorkerRegistrationError, match="Timed out"):
        await worker.start()

    assert worker.is_closed
    await receive_type(router, MessageType.WORKER_REGISTER)


@pytest.mark.asyncio
async def test_worker_registration_rejection_closes_transport(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(
        endpoint,
        registration_timeout_seconds=1,
    )
    start_task = asyncio.create_task(worker.start())
    _, registration = await receive_type(router, MessageType.WORKER_REGISTER)

    await router.send_to(
        worker.worker_id,
        Message(
            message_type=MessageType.WORKER_REGISTERED,
            sender_id="master",
            correlation_id=registration.message_id,
            payload={
                "accepted": False,
                "worker_id": worker.worker_id,
                "configuration": {},
            },
        ),
    )

    with pytest.raises(WorkerRegistrationError, match="rejected"):
        await start_task
    assert worker.is_closed


@pytest.mark.asyncio
async def test_worker_acknowledges_started_and_reports_task_result(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(endpoint, heartbeat_interval_seconds=60)

    try:
        await register_worker(router, worker)
        task = Task(code="result = input_data['value'] * 2", input_data={"value": 21})
        dispatch = await dispatch_task(router, worker, task)

        _, acknowledgement = await receive_type(
            router,
            MessageType.TASK_ACKNOWLEDGED,
        )
        _, started = await receive_type(router, MessageType.TASK_STARTED)
        _, result = await receive_type(router, MessageType.TASK_RESULT)

        assert acknowledgement.payload == {
            "task_id": str(task.task_id),
            "accepted": True,
        }
        assert acknowledgement.correlation_id == dispatch.message_id
        assert started.payload["task_id"] == str(task.task_id)
        assert started.correlation_id == dispatch.message_id
        assert result.payload["task_id"] == str(task.task_id)
        assert result.payload["result"] == 42
        assert result.payload["execution_time_seconds"] >= 0
        assert result.correlation_id == dispatch.message_id
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_worker_reports_execution_error(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(endpoint, heartbeat_interval_seconds=60)

    try:
        await register_worker(router, worker)
        task = Task(code="result = 1 / 0")
        dispatch = await dispatch_task(router, worker, task)

        _, acknowledgement = await receive_type(
            router,
            MessageType.TASK_ACKNOWLEDGED,
        )
        _, started = await receive_type(router, MessageType.TASK_STARTED)
        _, error = await receive_type(router, MessageType.TASK_ERROR)

        assert acknowledgement.correlation_id == dispatch.message_id
        assert started.correlation_id == dispatch.message_id
        assert error.correlation_id == dispatch.message_id
        assert error.payload["task_id"] == str(task.task_id)
        assert error.payload["error_type"] == "ExecutionError"
        assert "ZeroDivisionError" in error.payload["error_message"]
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_worker_sends_heartbeats_while_task_executes(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(
        endpoint,
        heartbeat_interval_seconds=0.01,
    )

    try:
        await register_worker(router, worker)
        task = Task(
            code="import time\ntime.sleep(0.4)\nresult = 'done'",
            timeout_seconds=2,
        )
        dispatch = await dispatch_task(router, worker, task)

        await receive_type(router, MessageType.TASK_ACKNOWLEDGED)
        await receive_type(router, MessageType.TASK_STARTED)
        _, heartbeat = await receive_type(router, MessageType.WORKER_HEARTBEAT)

        assert heartbeat.payload["worker_id"] == worker.worker_id
        assert heartbeat.payload["status"] == "BUSY"
        assert heartbeat.payload["timestamp"]

        _, result = await receive_type(router, MessageType.TASK_RESULT)
        assert result.correlation_id == dispatch.message_id
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_worker_ignores_invalid_task_payload_and_keeps_receiving(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(endpoint, heartbeat_interval_seconds=60)

    try:
        await register_worker(router, worker)
        await router.send_to(
            worker.worker_id,
            Message(
                message_type=MessageType.TASK_DISPATCH,
                sender_id="master",
                payload={"task": {"task_id": "invalid"}},
            ),
        )

        valid_task = Task(code="result = 'still-running'")
        dispatch = await dispatch_task(router, worker, valid_task)
        await receive_type(router, MessageType.TASK_ACKNOWLEDGED)
        await receive_type(router, MessageType.TASK_STARTED)
        _, result = await receive_type(router, MessageType.TASK_RESULT)

        assert result.payload["result"] == "still-running"
        assert result.correlation_id == dispatch.message_id
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_worker_rejects_invalid_task_when_task_id_is_available(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(endpoint, heartbeat_interval_seconds=60)
    malformed_dispatch = Message(
        message_type=MessageType.TASK_DISPATCH,
        sender_id="master",
        payload={
            "task": {
                "task_id": str(uuid4()),
                "code": " ",
            }
        },
    )

    try:
        await register_worker(router, worker)
        await router.send_to(worker.worker_id, malformed_dispatch)
        _, acknowledgement = await receive_type(
            router,
            MessageType.TASK_ACKNOWLEDGED,
        )

        assert acknowledgement.payload == {
            "task_id": malformed_dispatch.payload["task"]["task_id"],
            "accepted": False,
        }
        assert acknowledgement.correlation_id == malformed_dispatch.message_id
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_multiple_workers_process_tasks_concurrently(router_endpoint):
    endpoint, router = router_endpoint
    workers = [
        WorkerCommunicationLoop(
            endpoint,
            worker_id=f"worker-concurrent-{index}",
            heartbeat_interval_seconds=60,
        )
        for index in range(2)
    ]

    try:
        for worker in workers:
            await register_worker(router, worker)

        tasks = [Task(code=f"result = {index}") for index in range(2)]
        dispatches = [
            await dispatch_task(router, worker, task)
            for worker, task in zip(workers, tasks, strict=True)
        ]

        results: dict[str, Message] = {}
        while len(results) < 2:
            _, message = await router.receive_routed(timeout_seconds=3)
            if (
                message is not None
                and message.message_type == MessageType.TASK_RESULT
            ):
                results[message.payload["task_id"]] = message

        for task, dispatch in zip(tasks, dispatches, strict=True):
            result = results[str(task.task_id)]
            assert result.payload["result"] in (0, 1)
            assert result.correlation_id == dispatch.message_id
    finally:
        await asyncio.gather(*(worker.stop() for worker in workers))


@pytest.mark.asyncio
async def test_master_shutdown_stops_worker(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(endpoint, heartbeat_interval_seconds=60)
    await register_worker(router, worker)

    await router.send_to(
        worker.worker_id,
        Message(
            message_type=MessageType.WORKER_SHUTDOWN,
            sender_id="master",
            receiver_id=worker.worker_id,
            payload={"reason": "maintenance"},
        ),
    )
    await asyncio.wait_for(worker.wait_closed(), timeout=1)

    assert worker.is_closed
    with pytest.raises(RuntimeError, match="cannot be started"):
        await worker.start()


@pytest.mark.asyncio
async def test_master_shutdown_drains_active_task(router_endpoint):
    endpoint, router = router_endpoint
    worker = WorkerCommunicationLoop(endpoint, heartbeat_interval_seconds=60)
    await register_worker(router, worker)
    task = Task(
        code="import time\ntime.sleep(0.25)\nresult = 'drained'",
        timeout_seconds=2,
    )
    dispatch = await dispatch_task(router, worker, task)
    await receive_type(router, MessageType.TASK_ACKNOWLEDGED)
    await receive_type(router, MessageType.TASK_STARTED)

    await router.send_to(
        worker.worker_id,
        Message(
            message_type=MessageType.WORKER_SHUTDOWN,
            sender_id="master",
            receiver_id=worker.worker_id,
            payload={"reason": "maintenance"},
        ),
    )
    await asyncio.wait_for(worker.wait_closed(), timeout=3)
    _, result = await receive_type(router, MessageType.TASK_RESULT)

    assert worker.is_closed
    assert result.payload["result"] == "drained"
    assert result.correlation_id == dispatch.message_id


@pytest.mark.asyncio
async def test_worker_reconnects_after_router_socket_rebind():
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    endpoint = f"tcp://127.0.0.1:{port}"
    router = ZeroMQRouterTransport(endpoint)
    worker = WorkerCommunicationLoop(
        endpoint,
        heartbeat_interval_seconds=0.02,
    )
    try:
        await register_worker(router, worker)
        await router.close()
        replacement_router = ZeroMQRouterTransport(endpoint)
        try:
            identity, heartbeat = await receive_type(
                replacement_router,
                MessageType.WORKER_HEARTBEAT,
                timeout_seconds=3,
            )
            assert identity == worker.worker_id
            assert heartbeat.payload["worker_id"] == worker.worker_id
        finally:
            await replacement_router.close()
    finally:
        await worker.stop()
        await router.close()


@pytest.mark.asyncio
async def test_task_result_is_delivered_after_tcp_reconnect():
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    endpoint = f"tcp://127.0.0.1:{port}"
    router = ZeroMQRouterTransport(endpoint)
    worker = WorkerCommunicationLoop(
        endpoint,
        heartbeat_interval_seconds=0.02,
    )

    try:
        await register_worker(router, worker)
        task = Task(
            code="import time\ntime.sleep(0.3)\nresult = 'completed-offline'",
            timeout_seconds=2,
        )
        dispatch = await dispatch_task(router, worker, task)
        await receive_type(router, MessageType.TASK_ACKNOWLEDGED)
        await receive_type(router, MessageType.TASK_STARTED)

        await router.close()
        await asyncio.sleep(0.6)

        replacement_router = ZeroMQRouterTransport(endpoint)
        try:
            _, result = await receive_type(
                replacement_router,
                MessageType.TASK_RESULT,
                timeout_seconds=3,
            )
        finally:
            await replacement_router.close()

        assert result.payload["task_id"] == str(task.task_id)
        assert result.payload["result"] == "completed-offline"
        assert result.correlation_id == dispatch.message_id
    finally:
        await worker.stop()
        await router.close()
