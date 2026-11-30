# REMAINING WORK DEVELOPMENT PLAN

**Ultra-Low Latency Distributed Edge-Compute Orchestrator**

---

Prepared for: Developer V and Developer S  
Repository: seshasai7d7-source/Ultra-Low-Latency-Distributed-Edge-Compute-Orchestrator  
Repository ID: 1454877083  
Document date: 30 November 2026  
Document status: Technical project plan

---

## Table of Contents

1. [Executive summary of the repository](#1-executive-summary-of-the-repository)
2. [Current implementation status](#2-current-implementation-status)
3. [Requirements coverage table](#3-requirements-coverage-table)
4. [Remaining tasks assigned separately to V and S](#4-remaining-tasks-assigned-separately-to-v-and-s)
   - [Developer V — architecture, orchestrator, API, validation, sandbox, integration](#developer-v--architecture-orchestrator-api-validation-sandbox-integration)
   - [Developer S — ZeroMQ networking and environment](#developer-s--zeromq-networking-and-environment)
5. [Week-by-week implementation roadmap](#5-week-by-week-implementation-roadmap)
6. [Integration and testing strategy](#6-integration-and-testing-strategy)
7. [Critical risks and dependencies](#7-critical-risks-and-dependencies)
8. [Recommended immediate next actions for both developers](#8-recommended-immediate-next-actions-for-both-developers)

---

# 1. Executive summary of the repository

I inspected the **repository identified by the supplied session context**: [`seshasai7d7-source/Ultra-Low-Latency-Distributed-Edge-Compute-Orchestrator`](https://github.com/seshasai7d7-source/Ultra-Low-Latency-Distributed-Edge-Compute-Orchestrator), ID `1454877083`, on `master`. The GitHub URL in the prompt points to a different repository under `vedaabdhija`; I did not use that repository as the implementation baseline.

The context repository has a Python package skeleton, several working foundational components, a small unit-test suite, and substantial design documentation. It is **not yet an end-to-end orchestrator**: there is no API server, master runtime, worker daemon, production messaging workflow, or integration test suite. Several project requirements—especially Raft-inspired failover, mmap metrics, workload stealing, dashboard, chaos testing, and packaging—have no implementation files in the tree.

**Repository files I could access:** `README.md`, `PROJECT_CONTEXT.md`, `PROGRESS.md`, `pyproject.toml`; all five documents under `docs/` (`architecture.md`, `asyncio_research.md`, `master_worker_design.md`, `system_workflow.md`, `uvloop_research.md`); all tracked source files under `src/edge_orchestrator/`; and all ten files under `tests/unit/`. The recursive tree showed no `Dockerfile`, compose file, CI workflow, API route/server, main entry point, worker daemon, sandbox module, metrics implementation, or integration tests. I could not run the test suite or verify the historical “24 passed” statement in `PROGRESS.md`; it is not evidence of the current test result.

# 2. Current implementation status

## 2.1 Implemented foundations

- **Task data model and nine statuses:** `src/edge_orchestrator/models/task.py` defines `Task`, `TaskStatus`, and basic Pydantic validation.
- **Lifecycle enforcement:** `src/edge_orchestrator/core/lifecycle.py` enforces basic legal transitions.
- **FIFO scheduler:** `src/edge_orchestrator/core/scheduler.py` accepts validated tasks and returns them as dispatched.
- **In-memory task store:** `src/edge_orchestrator/core/task_store.py` provides copy-on-read/write storage, a capacity limit, and terminal-task eviction.
- **AST checks:** `src/edge_orchestrator/core/validator.py` parses Python code and rejects selected imports and calls.
- **Worker registry basics:** `src/edge_orchestrator/core/worker_manager.py` supports registration, busy/idle state, and heartbeat timestamp updates.
- **Generic transport contract and ZeroMQ transport:** `src/edge_orchestrator/messaging/interface.py` defines `send`/`receive`/`close`; `zeromq_transport.py` sends and receives JSON `Message` objects via an async ZeroMQ DEALER socket.
- **Child-process execution prototype:** `src/edge_orchestrator/worker/executor.py` runs code in a spawned child process with a timeout. It is not connected to a worker daemon and does not implement the documented sandbox policy.
- **Unit-test coverage for the existing foundations:** tests exercise task models, lifecycle, scheduler, task store, validator, worker manager, executor, message models, interface shape, and basic ZeroMQ transport.

## 2.2 Partially implemented

- **Asyncio / uvloop:** Async libraries and platform strategy are discussed in docs, but there is no event-loop bootstrap or runnable async application. `pyproject.toml` does not define the documented `uvloop` optional extra.
- **ZeroMQ:** A generic transport exists, but it does not implement the richer registration/task/result/heartbeat operations described in `PROJECT_CONTEXT.md`. There is no worker-side transport service or complete master-worker message flow.
- **AST validation and sandboxing:** Static checking is present but does not match the documented policy in all details. The executor uses `exec` with normal builtins in a child process; there is no `sandbox.py`, resource-limit policy, or operating-system isolation configuration. Treat submitted code as unsafe and do not expose this prototype to untrusted workloads.
- **Task lifecycle / retries:** The lifecycle has nine enum values, but `FAILED` and `TIMED_OUT` cannot transition back to `QUEUED`; retry counters and retry orchestration are absent.
- **Worker management:** Registration, state toggles, and timestamps exist; asynchronous heartbeat monitoring, offline detection, registration messaging, worker selection for dispatch, and autoscaling are absent.
- **Documentation:** Architecture and workflow documents are detailed, but they describe components and files that are not in the repository. `PROGRESS.md` reports an earlier phase and lists older file paths and decisions; it should be read as historical progress, not a reliable inventory of the current tree.

# 3. Requirements coverage table

| Official requirement | Status in repository | Evidence / gap |
|---|---|---|
| Asyncio and uvloop | **Partial** | Research documentation and async-compatible dependencies; no app bootstrap or uvloop extra in `pyproject.toml`. |
| Brokerless ZeroMQ messaging | **Partial** | Basic `ZeroMQTransport` with DEALER socket and unit tests; no complete worker/master topology or task workflow. |
| Custom Python AST parser | **Partial** | `TaskValidator` uses `ast.parse` and checks selected imports/calls. |
| Custom runtime sandbox | **Not implemented** | No sandbox policy/module; child process execution alone is not a security sandbox. |
| Raft-inspired consensus | **Not started** | No consensus, term, log, election, or replicated-state code. Also conflicts with the documents’ single-master/no-HA initial architecture. |
| Leader election and failover | **Not started** | No standby master or promotion behavior. |
| Heartbeat monitoring | **Partial** | Worker manager stores heartbeat timestamps; no monitor loop or failure decisions. |
| Worker registration and autoscaling | **Partial / not started** | Basic local registry only; no network registration flow or autoscaling controller. |
| mmap metrics ingestion and persistence | **Not started** | No metrics implementation; only a dependency on `prometheus-client`. |
| Coroutine-based workload stealing | **Not started** | No stealing protocol or coroutine implementation. |
| FastAPI API gateway | **Not started** | FastAPI is in dependencies, but no API source files or app factory. |
| Textual/Rich dashboard | **Not started** | No dashboard source or dependencies. |
| Chaos, partition, failure, Byzantine testing | **Not started** | No fault-injection or distributed integration tests. |
| PyInstaller/Nuitka packaging | **Not started** | No packaging configuration or build scripts. |
| Deployment and final documentation | **Partial** | Design documents exist; no deployment artifacts or operator/runbook documentation. |

# 4. Remaining tasks assigned separately to V and S

Effort estimates below are **person-days**, not calendar days, and assume a focused internship prototype rather than production hardening.

## Developer V — architecture, orchestrator, API, validation, sandbox, integration

| Task | Priority | Dependencies | Expected files/modules | Deliverable and acceptance criteria | Effort |
|---|---|---|---|---|---:|
| Reconcile implementation and contract with current docs | Critical | None | `PROJECT_CONTEXT.md`, `PROGRESS.md`, relevant `docs/`; shared models and `messaging/interface.py` only by coordination | One agreed contract for message types, acknowledgement semantics, task lifecycle, and ownership. Docs clearly distinguish implemented from planned behavior. | 1–2 |
| Add asyncio application lifecycle and optional uvloop setup | High | Contract baseline | New `core` bootstrap / `main.py`; `pyproject.toml` | App starts and shuts down cleanly on standard asyncio; uvloop is optional and used only on supported platforms. | 1–2 |
| Complete task lifecycle, retries, and async scheduling/dispatch orchestration | Critical | Messaging contract; worker manager foundations | `core/lifecycle.py`, `core/scheduler.py`, new orchestrator/dispatcher modules, tests | End-to-end state transitions, retry limits, cancellation/timeout paths, and no lost or duplicated queue entries in deterministic tests. | 4–6 |
| Implement worker liveness decisions and registration orchestration | High | S registration/heartbeat transport events | `core/worker_manager.py`, orchestrator, tests | Registration admission, heartbeat expiry, offline marking, and safe worker release are covered by async tests. | 2–3 |
| Implement AST validation aligned to agreed policy | High | Sandbox execution decision | `core/validator.py`, tests | Syntax errors and documented disallowed constructs are tested; validation is explicitly treated as a pre-filter, not a sandbox boundary. | 1–2 |
| Implement sandbox policy and safe execution integration | Critical | Execution contract; S transport must not own this | `worker/executor.py`, new `security/` module, tests | Dedicated child execution has resource/time limits and cleanup; an explicit supported-platform limitation and safe failure behavior are documented. Do not claim arbitrary Python is securely sandboxed without OS isolation evidence. | 3–5 |
| Build FastAPI gateway and lifecycle integration | High | Orchestrator methods and models | New `api/` modules, app factory, API tests | Submit/status/cancel and health endpoints call the orchestrator; correct success and failure HTTP responses verified with tests. | 3–4 |
| Implement mmap metrics path and terminal dashboard | Medium | Agreed metrics record schema; live status APIs | New monitoring and dashboard modules; dependency changes | Metrics can be written/read through mmap with documented bounds/flush behavior; dashboard displays worker/task state without blocking orchestration. | 3–5 |
| Lead integration, tests, and final documentation | Critical | Both developers’ milestones | `tests/`, `docs/`, `README.md`, config/build docs | CI or documented local checks cover unit, integration, and Linux-specific paths; docs reflect actual behavior and known limitations. | 3–5 |

## Developer S — ZeroMQ networking and environment

| Task | Priority | Dependencies | Expected files/modules | Deliverable and acceptance criteria | Effort |
|---|---|---|---|---|---:|
| Review and agree transport/wire contract with V | Critical | V’s contract reconciliation | Existing `messaging/interface.py` is a dependency, not an S-owned file; `models/message.py` is shared | Confirm message types, correlation IDs, routing, timeout semantics, and wire serialization with V before expanding transport. Shared models/interface are not changed unilaterally. | 1 |
| Complete ZeroMQ topology and transport operations | Critical | Agreed wire contract | `messaging/zeromq_transport.py` and S-owned networking modules | Supports the chosen brokerless master-worker topology, connection lifecycle, routing, serialization errors, and bounded timeouts. Tests exercise real local sockets. | 3–5 |
| Implement worker-side networking loop | High | Wire contract; V worker-execution interface | New S-owned worker transport/service modules | Worker receives tasks, sends receipt/start/result, emits heartbeat, receives cancellation, and reconnects or exits predictably. Do not implement orchestration state decisions here. | 3–5 |
| Add environment/dependency and network test setup | High | Topology choice | `pyproject.toml` changes by coordination, test fixtures/docs | Clean setup on Python 3.11 and Linux/WSL; transport tests run independently of V’s orchestration tests. | 1–2 |
| Participate in integration and fault testing | Critical | Working master and worker paths | Integration tests and transport documentation | Demonstrate a task round trip with multiple workers; inject transport disconnect/delay and verify transport reports events without making business decisions. | 2–3 |

# 5. Week-by-week implementation roadmap

This plan preserves the four official weeks while acknowledging the substantial gap between the current skeleton and the intended prototype. **Raft, sandboxing, and Byzantine testing are significant scope risks** for a two-person, four-week internship. Agree on a demonstrable minimum viable scope with the internship supervisor early; do not claim production-grade consensus or sandbox security from a simulation.

## 5.1 Week 1 — Runnable vertical slice and contract freeze

- **V:** Reconcile the docs and wire contract; add application startup/shutdown; complete basic lifecycle and async dispatch path; harden and test AST checks; decide and document what the runtime sandbox can honestly guarantee.
- **S:** Review and agree the transport contract; confirm the brokerless topology; complete task/message serialization and local master-worker send/receive path.
- **Together — Integration checkpoint 1:** Submit a task through a small harness, deliver it to a worker, receive a result, and verify state changes through completion. Keep tests passing on standard asyncio; exercise uvloop on Linux if installed.
- **Exit criteria:** One successful end-to-end task path, an explicit failure path, agreement on message schema and acknowledgement semantics, and no unverified claim that AST restrictions provide runtime security.

## 5.2 Week 2 — Membership, heartbeats, and limited failover

- **V:** Implement worker registration handling, heartbeat expiration, worker availability decisions, and task recovery/retry on worker loss. Define the consensus state and failover behavior jointly.
- **S:** Implement network registration, heartbeat delivery, worker disconnect/reconnect, and transport-level events needed by the control plane.
- **Together — Integration checkpoint 2:** Test worker loss during a task and verify a bounded, observable recovery outcome.
- **Consensus scope gate:** Choose a small, testable Raft-inspired prototype: election/term behavior and replicated state needed for the demo. Avoid implying full Raft safety unless log replication, majority behavior, persistence/recovery, and split-brain handling are actually tested. **Do not assign transport implementation to V or consensus state decisions to S.**
- **Exit criteria:** Registration and liveness work across the actual ZeroMQ path; failover behavior is reproducible and documented, including known limitations.

## 5.3 Week 3 — Metrics, work stealing, API, and dashboard

- **V:** Add mmap-backed metrics ingestion/persistence with a defined record format and lifecycle; build the FastAPI gateway; implement the minimal coroutine-based work-stealing behavior and Textual/Rich dashboard.
- **S:** Provide transport metrics/events and any worker message needed for stealing, while keeping routing/socket responsibilities separate from scheduling policy.
- **Together — Integration checkpoint 3:** Drive tasks through the API, observe them on the dashboard, and verify worker/metrics updates while workers are loaded.
- **Scope control:** First deliver basic API submit/status and worker/task visibility. Keep dashboard read-only for the prototype. Work stealing should have a narrowly defined trigger and must not cause duplicate execution.
- **Exit criteria:** API-to-worker-to-result flow works; mmap metrics survive the intended restart/use case; a controlled test demonstrates stealing without duplicate task completion.

## 5.4 Week 4 — Fault testing, packaging, deployment, and handoff

- **V:** Add chaos/failure scenarios, API/core integration and regression tests, final operating/security documentation, and build/deployment integration.
- **S:** Add transport-level network partition, latency, disconnect, malformed-frame, and recovery test support; finalize transport setup and operator notes.
- **Together — Integration checkpoint 4:** Run the full demo and test matrix on Linux/WSL. Include network partitions and simulated Byzantine-style behavior as **fault injection**; state clearly that Raft is crash-fault tolerant, not Byzantine-fault tolerant, unless a separate Byzantine protocol is implemented.
- **Packaging:** Choose **one** primary binary packager (PyInstaller or Nuitka) for the deliverable rather than spending time supporting both. Also produce the needed deployment artifact (for example, Docker) if required by the internship rubric.
- **Exit criteria:** Reproducible install/run/test/build instructions, recorded test results, and a final limitations/threat-model section.

# 6. Integration and testing strategy

1. **Freeze the wire contract before expanding networking.** Current `MessagingInterface` is only `send`/`receive`/`close`; docs describe a much richer interface. Agree the exact contract, message types, correlation rules, and acknowledgement order before either side builds dependent code.
2. **Keep ownership boundaries explicit.** V owns orchestration decisions, state, timeout/retry policy, API, AST policy, and sandbox design. S owns ZeroMQ socket/topology/framing/serialization and worker transport. Shared models and the interface require joint review.
3. **Test in layers:** unit tests for models/state/validation; transport tests using local ZeroMQ sockets; async integration tests for registration, dispatch, acknowledgements, results, timeout, cancellation, and worker loss; then controlled chaos scenarios.
4. **Run checks in both supported environments:** standard asyncio where uvloop is unavailable and Linux/WSL with uvloop/ZeroMQ. The current manifest sets pytest’s async mode and mypy strictness, but does not configure the documented coverage threshold.
5. **Do not report tests as passing without a run.** The current repository includes unit tests, but I did not execute them. Record actual test commands, environment, and results when establishing the baseline.
6. **Security testing must be conservative.** Validate limits and isolation on the worker host; treat AST validation as defense-in-depth only. A child process with unrestricted builtins is not a secure boundary for untrusted code.

# 7. Critical risks and dependencies

- **Repository identity mismatch:** The prompt URL and session-context repository ID identify different GitHub repositories. This roadmap is based on the repo ID supplied in context. Confirm that this is the intended codebase before implementation.
- **Architecture conflict:** Existing design documents explicitly choose single-master and defer consensus, while internship requirements require Raft-inspired leader election/failover. Resolve the intended architecture in Week 1; consensus changes the state ownership and recovery model.
- **Wire-contract drift:** Docs describe `TaskAcknowledgement`, `TaskStarted`, results, and heartbeat methods, while the actual interface is generic. Until aligned, independent development risks incompatible code.
- **Worker execution is not a sandbox:** The executor uses full Python builtins and there is no OS sandbox policy. Never describe this as secure execution of arbitrary untrusted code without implementing and validating real isolation.
- **Blocking implementation paths:** Existing scheduler, task store, worker manager, and executor use synchronous methods and locks/process joins. They need a deliberate async integration boundary so they do not block API/heartbeat processing.
- **Lifecycle/retry mismatch:** Retries are documented but absent from the transition rules; dispatching tasks directly marks them dispatched without worker acknowledgement semantics.
- **Time and scope:** The mandatory requirements exceed a small four-week prototype if each is implemented robustly. Prioritize a working demo and explicitly scope consensus, autoscaling, Byzantine behavior, sandbox guarantees, and packaging.
- **Missing operational baseline:** No CI workflow, container file, runnable entry point, integration tests, or documented verified setup is present in the inspected tree.

# 8. Recommended immediate next actions for both developers

## Developer V

1. Verify the team is using the session-context repository, then update the status/architecture baseline.
2. Convene a short contract review with S: reconcile the generic transport interface with required worker/task events and confirm the two-stage acknowledgement flow.
3. Decide the Week 1 vertical slice and write tests for lifecycle/retry/timeout behavior before expanding the API.
4. Make a defensible sandbox decision; document that the current executor is not safe for untrusted code.

## Developer S

1. Review the current `MessagingInterface` and `Message` model with V; confirm the message schema and topology before coding beyond the generic DEALER transport.
2. Define a minimal transport demo with registration, heartbeat, task dispatch, acknowledgement, and result.
3. Establish and document a Linux/WSL environment for reproducible ZeroMQ integration tests.

## Both

- Start with a clean baseline run of the existing tests and static checks; capture actual results.
- Agree what “Raft-inspired” and “Byzantine fault testing” mean for this internship deliverable, and document the limits rather than implying full production-grade consensus or Byzantine tolerance.
