# ZeroMQ Networking

The worker data plane uses a ZeroMQ ROUTER-DEALER topology:

- The master binds a `ZeroMQRouterTransport` endpoint and routes messages using
  the DEALER identity frame.
- Each `WorkerCommunicationLoop` connects through a `ZeroMQTransport` DEALER
  socket. If no worker ID is supplied, the transport generates a unique one.
- The master receives `(identity, message)` pairs with `receive_routed()` and
  sends replies with `send_to(identity, message)`. Both transports also retain
  the shared `MessagingInterface` `send`, `receive`, and `close` methods.

Messages use the shared Pydantic `Message` JSON representation. The payload
fields and correlation behavior below are the agreed wire contract; task
scheduling and lifecycle decisions remain master responsibilities.

| Message type | Direction | Payload |
|---|---|---|
| `WORKER_REGISTER` | Worker → Master | `worker_id`, `capabilities`, `metadata` |
| `WORKER_REGISTERED` | Master → Worker | `accepted`, `worker_id`, `configuration` |
| `TASK_DISPATCH` | Master → Worker | `task`, serialized with `task.model_dump(mode="json")` |
| `TASK_ACKNOWLEDGED` | Worker → Master | `task_id`, `accepted` |
| `TASK_STARTED` | Worker → Master | `task_id`, `started_at` |
| `TASK_RESULT` | Worker → Master | `task_id`, `result`, `execution_time_seconds` |
| `TASK_ERROR` | Worker → Master | `task_id`, `error_type`, `error_message` |
| `WORKER_HEARTBEAT` | Worker → Master | `worker_id`, `status`, `timestamp` |
| `WORKER_SHUTDOWN` | Master → Worker | `reason` |

The registration acknowledgement correlates to the registration request's
`message_id`. Task acknowledgement, started, result, and error messages
correlate to the original dispatch `message_id`; `task_id` remains a separate
identifier. Sending a ROUTER reply through `send(message)` requires a
`receiver_id`; `send_to` can be used when the ROUTER identity is already known.

## Worker lifecycle

Call `await worker.start()` to send registration and wait for an accepted
`WORKER_REGISTERED` reply. Registration has a configurable timeout. Once
registered, the worker listens for dispatches and sends heartbeats at the
configured interval. Invalid envelopes are logged and dropped; a dispatch with
an invalid task is rejected when its `task_id` is available.

`TASK_ACKNOWLEDGED` is sent after the serialized task validates. The worker then
reports `TASK_STARTED`, executes using `WorkerExecutor` off the asyncio event
loop, and sends either `TASK_RESULT` or `TASK_ERROR`. `WORKER_SHUTDOWN` stops
new message handling, allows active executions to finish, and closes the
worker socket. Calling `await worker.stop()` performs the same cleanup;
`await worker.wait_closed()` waits for either shutdown path.

The transport owns socket communication and message decoding only. It does
not schedule tasks, decide worker health, retry work, or mutate task lifecycle
state. The master owns those decisions.

## Failure and reconnection behavior

Receive timeouts return `None`; negative timeout values are rejected. Closed
transports raise transport-specific errors. Malformed JSON or invalid message
models are logged and dropped so later valid messages can still be received.
Sockets close with zero linger, and the shared ZeroMQ context is not terminated.

DEALER sockets use ZeroMQ's automatic reconnect behavior for supported
transports such as TCP. Tests verify that heartbeats and a task result can be
delivered after a TCP ROUTER is rebound. Messages queued while disconnected are
held only in the live DEALER socket; they are not durable across worker process
failure.

The worker does not repeat registration after reconnect. The current master
`WorkerManager.register()` rejects an already-registered worker ID, so safely
adding re-registration requires a master-side idempotency policy or a
coordinated unregister-before-register flow. That orchestration behavior is
outside this transport's ownership.

`WORKER_HEARTBEAT` is currently one-way. A successful DEALER send confirms
local queuing, not master receipt or processing, and the worker cannot detect a
responsive TCP connection whose master application is stalled. Reliable
master-liveness detection needs a heartbeat acknowledgement/response contract
and master-side handling, which requires Developer V's approval.

On `WORKER_SHUTDOWN`, the worker stops receiving and sending heartbeats, waits
for active task execution/reporting to finish, and closes its socket. There is
no shutdown acknowledgement in the wire contract, so the master cannot
confirm that draining has completed through the current protocol.

In-process endpoints are suitable for isolated integration tests, but closing
and rebinding an in-process ROUTER does not provide the TCP reconnect behavior.
