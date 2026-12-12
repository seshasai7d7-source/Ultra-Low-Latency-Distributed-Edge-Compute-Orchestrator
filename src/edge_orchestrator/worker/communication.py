import asyncio
import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from pydantic import ValidationError

from edge_orchestrator.messaging.zeromq_transport import (
    ZeroMQTransport,
    ZeroMQTransportError,
)
from edge_orchestrator.models.message import Message, MessageType
from edge_orchestrator.models.task import Task
from edge_orchestrator.worker.executor import ExecutionResult, WorkerExecutor

logger = logging.getLogger(__name__)


class WorkerCommunicationError(RuntimeError):
    """Raised when a worker cannot complete its messaging lifecycle."""


class WorkerRegistrationError(WorkerCommunicationError):
    """Raised when the master rejects or does not acknowledge registration."""


class WorkerCommunicationLoop:
    """Manage a worker's registration, message handling, and heartbeats."""

    def __init__(
        self,
        endpoint: str,
        *,
        worker_id: str | None = None,
        capabilities: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        executor: WorkerExecutor | None = None,
        registration_timeout_seconds: float = 10.0,
        heartbeat_interval_seconds: float = 5.0,
    ) -> None:
        if registration_timeout_seconds <= 0:
            raise ValueError("Registration timeout must be greater than zero")
        if heartbeat_interval_seconds <= 0:
            raise ValueError("Heartbeat interval must be greater than zero")

        self._transport = ZeroMQTransport(endpoint, identity=worker_id)
        self.worker_id = self._transport.identity
        self._capabilities = dict(capabilities or {})
        self._metadata = dict(metadata or {})
        self._executor = executor if executor is not None else WorkerExecutor()
        self._registration_timeout_seconds = registration_timeout_seconds
        self._heartbeat_interval_seconds = heartbeat_interval_seconds

        self._master_id: str | None = None
        self._status = "IDLE"
        self._started = False
        self._closed = False
        self._stop_event = asyncio.Event()
        self._stopped = asyncio.Event()
        self._stop_lock = asyncio.Lock()
        self._receive_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._execution_tasks: set[asyncio.Task[None]] = set()

    @property
    def status(self) -> str:
        """Return the worker's current reported execution status."""
        return self._status

    @property
    def is_closed(self) -> bool:
        """Return whether the worker transport has been closed."""
        return self._closed

    async def start(self) -> None:
        """Register with the master and start message and heartbeat loops."""
        if self._started or self._closed:
            raise WorkerCommunicationError(
                "Worker communication loop cannot be started more than once"
            )
        self._started = True

        registered = False
        try:
            await self._register()
            registered = True
        finally:
            if not registered:
                await self._transport.close()
                self._closed = True
                self._stopped.set()

        self._receive_task = asyncio.create_task(
            self._receive_loop(),
            name=f"worker-{self.worker_id}-receive",
        )
        self._heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(),
            name=f"worker-{self.worker_id}-heartbeat",
        )

    async def stop(self) -> None:
        """Stop background loops, finish active executions, and close the socket."""
        async with self._stop_lock:
            if self._closed:
                return

            self._stop_event.set()
            current_task = asyncio.current_task()
            background_tasks = [
                task
                for task in (self._receive_task, self._heartbeat_task)
                if task is not None and task is not current_task and not task.done()
            ]
            for task in background_tasks:
                task.cancel()
            if background_tasks:
                await asyncio.gather(*background_tasks, return_exceptions=True)

            executions = list(self._execution_tasks)
            if executions:
                await asyncio.gather(*executions, return_exceptions=True)

            await self._transport.close()
            self._closed = True
            self._stopped.set()

    async def wait_closed(self) -> None:
        """Wait until a shutdown request or explicit stop closes the loop."""
        await self._stopped.wait()

    async def _register(self) -> None:
        registration = Message(
            message_type=MessageType.WORKER_REGISTER,
            sender_id=self.worker_id,
            payload={
                "worker_id": self.worker_id,
                "capabilities": self._capabilities,
                "metadata": self._metadata,
            },
        )
        await self._transport.send(registration)

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._registration_timeout_seconds
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise WorkerRegistrationError(
                    "Timed out waiting for worker registration acknowledgement"
                )

            response = await self._transport.receive(timeout_seconds=remaining)
            if response is None:
                raise WorkerRegistrationError(
                    "Timed out waiting for worker registration acknowledgement"
                )
            if (
                response.message_type != MessageType.WORKER_REGISTERED
                or response.correlation_id != registration.message_id
            ):
                logger.warning(
                    "Ignoring unexpected message while worker %s registers",
                    self.worker_id,
                )
                continue

            accepted = response.payload.get("accepted")
            response_worker_id = response.payload.get("worker_id")
            configuration = response.payload.get("configuration")
            if not isinstance(accepted, bool) or not isinstance(configuration, dict):
                raise WorkerRegistrationError(
                    "Master returned a malformed registration acknowledgement"
                )
            if response_worker_id != self.worker_id:
                raise WorkerRegistrationError(
                    "Registration acknowledgement has the wrong worker ID"
                )
            if not accepted:
                raise WorkerRegistrationError("Master rejected worker registration")

            self._master_id = response.sender_id
            return

    async def _receive_loop(self) -> None:
        try:
            while not self._stop_event.is_set():
                message = await self._transport.receive()
                if message is None:
                    continue
                if message.message_type == MessageType.WORKER_SHUTDOWN:
                    logger.info(
                        "Master requested shutdown of worker %s: %s",
                        self.worker_id,
                        message.payload.get("reason", ""),
                    )
                    await self.stop()
                    return
                if message.message_type == MessageType.TASK_DISPATCH:
                    await self._handle_task_dispatch(message)
                    continue

                logger.warning(
                    "Ignoring unsupported message type %s from master",
                    message.message_type.value,
                )
        except asyncio.CancelledError:
            raise
        except ZeroMQTransportError:
            logger.exception("Worker %s lost its messaging transport", self.worker_id)
        finally:
            if not self._stop_event.is_set():
                await self.stop()

    async def _handle_task_dispatch(self, message: Message) -> None:
        raw_task = message.payload.get("task")
        if not isinstance(raw_task, Mapping):
            logger.warning(
                "Ignoring malformed task dispatch from master for worker %s",
                self.worker_id,
            )
            return

        try:
            task = Task.model_validate(raw_task)
        except (ValidationError, TypeError, ValueError):
            logger.warning(
                "Rejecting invalid task dispatch from master for worker %s",
                self.worker_id,
            )
            task_id = raw_task.get("task_id")
            try:
                parsed_task_id = UUID(str(task_id))
            except (TypeError, ValueError):
                return

            rejection = Message(
                message_type=MessageType.TASK_ACKNOWLEDGED,
                sender_id=self.worker_id,
                receiver_id=self._master_id,
                correlation_id=message.message_id,
                payload={"task_id": str(parsed_task_id), "accepted": False},
            )
            try:
                await self._transport.send(rejection)
            except ZeroMQTransportError:
                logger.exception(
                    "Unable to reject invalid task on worker %s",
                    self.worker_id,
                )
            return

        acknowledgement = Message(
            message_type=MessageType.TASK_ACKNOWLEDGED,
            sender_id=self.worker_id,
            receiver_id=self._master_id,
            correlation_id=message.message_id,
            payload={"task_id": str(task.task_id), "accepted": True},
        )
        try:
            await self._transport.send(acknowledgement)
        except ZeroMQTransportError:
            logger.exception(
                "Unable to acknowledge task %s on worker %s",
                task.task_id,
                self.worker_id,
            )
            return

        execution = asyncio.create_task(
            self._execute_and_report(task, message.message_id),
            name=f"worker-{self.worker_id}-task-{task.task_id}",
        )
        self._execution_tasks.add(execution)
        self._status = "BUSY"

    async def _execute_and_report(self, task: Task, correlation_id: UUID) -> None:
        started_at = datetime.now(UTC).isoformat()
        started = Message(
            message_type=MessageType.TASK_STARTED,
            sender_id=self.worker_id,
            receiver_id=self._master_id,
            correlation_id=correlation_id,
            payload={
                "task_id": str(task.task_id),
                "started_at": started_at,
            },
        )

        try:
            await self._transport.send(started)
            result = await asyncio.to_thread(
                self._executor.execute,
                task.code,
                task.input_data,
                task.timeout_seconds,
            )
            if result.success:
                await self._send_result(task, correlation_id, result)
            else:
                await self._send_error(
                    task,
                    correlation_id,
                    "ExecutionError",
                    result.error or "Task execution failed",
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception(
                "Task %s failed while worker %s was reporting execution",
                task.task_id,
                self.worker_id,
            )
            try:
                await self._send_error(
                    task,
                    correlation_id,
                    type(exc).__name__,
                    str(exc),
                )
            except Exception:
                logger.exception(
                    "Unable to report failure for task %s from worker %s",
                    task.task_id,
                    self.worker_id,
                )
        finally:
            current_task = asyncio.current_task()
            if current_task is not None:
                self._execution_tasks.discard(current_task)
            self._status = "BUSY" if self._execution_tasks else "IDLE"

    async def _send_result(
        self,
        task: Task,
        correlation_id: UUID,
        result: ExecutionResult,
    ) -> None:
        message = Message(
            message_type=MessageType.TASK_RESULT,
            sender_id=self.worker_id,
            receiver_id=self._master_id,
            correlation_id=correlation_id,
            payload={
                "task_id": str(task.task_id),
                "result": result.output,
                "execution_time_seconds": result.execution_time,
            },
        )
        await self._transport.send(message)

    async def _send_error(
        self,
        task: Task,
        correlation_id: UUID,
        error_type: str,
        error_message: str,
    ) -> None:
        message = Message(
            message_type=MessageType.TASK_ERROR,
            sender_id=self.worker_id,
            receiver_id=self._master_id,
            correlation_id=correlation_id,
            payload={
                "task_id": str(task.task_id),
                "error_type": error_type,
                "error_message": error_message,
            },
        )
        await self._transport.send(message)

    async def _heartbeat_loop(self) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(self._heartbeat_interval_seconds)
            if self._stop_event.is_set():
                return

            heartbeat = Message(
                message_type=MessageType.WORKER_HEARTBEAT,
                sender_id=self.worker_id,
                receiver_id=self._master_id,
                payload={
                    "worker_id": self.worker_id,
                    "status": self._status,
                    "timestamp": datetime.now(UTC).isoformat(),
                },
            )
            try:
                await self._transport.send(heartbeat)
            except ZeroMQTransportError:
                logger.exception(
                    "Unable to send heartbeat from worker %s",
                    self.worker_id,
                )
                return
