"""Assemble the bus, host, model actor, journal, and UI for one session."""

from __future__ import annotations

import asyncio
import json
import time
from collections import Counter
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping

from .config import Settings
from .events import SYSTEM_PROMPT, Bus, Delivery, Event, Lane, Mailbox, RuntimeState
from .journal import Journal
from .llm import Activation, LLMActor, pause_hint
from .python_host import PythonHost
from .ports import ModelBackend, ModelResponse, ToolCatalog
from .session_lock import SessionLease
from .tools import DefaultToolCatalog

TRACE_EVENT_RETENTION = 1024
_TRACE_EVENT_PRUNE_BATCH = 256


async def _finish_before_cancelling(operation: Awaitable[Any]) -> Any:
    """Keep ownership until an off-loop operation or cleanup has finished."""
    task = asyncio.ensure_future(operation)
    cancellation = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as exc:
            cancellation = exc
        except BaseException:
            break
    if cancellation is not None:
        # Retrieve failures even when the caller's cancellation takes priority.
        if not task.cancelled():
            task.exception()
        raise cancellation
    return task.result()


class NullPythonHost:
    """A host that never starts a worker, holds no queue, and executes nothing.

    Used when a runtime is built with `python_host=False`. It exists so the
    application does not pay for (or fail to start because of) an interpreter it
    can never reach: with an empty tool catalog the model has no way to request
    execution, and `python.requested` is not routed at all.

    Every attribute `Runtime` reads keeps working and reports "not available",
    so callers do not need to branch on whether Python is present.
    """

    cleanup_failed = False
    queue_size = 0
    worker_epoch = 0
    idle = True

    @property
    def current_execution_id(self) -> None:
        return None

    def active_execution_facts(self) -> None:
        return None

    def runtime_facts(self) -> dict[str, Any]:
        return {
            "worker_epoch": 0,
            "cleanup_failed": False,
            "namespace": "disabled",
            "current_execution_id": None,
            "queued_execution_ids": [],
            "unfinished_execution_ids": [],
        }

    def managed_pids(self) -> list[int]:
        return []

    def start(self) -> None:
        """Nothing to start. Present so Runtime.start() stays uniform."""

    async def close(self) -> None:
        """Nothing to close."""


class Runtime:
    def __init__(
        self,
        settings: Settings,
        backend: ModelBackend,
        workspace: Path,
        *,
        journal_path: Path | None = None,
        echo: Callable[[str], None] | None = None,
        tool_catalog: ToolCatalog | None = None,
        system_prompt: str = SYSTEM_PROMPT,
        python_host: bool = True,
        response_commit_hook: Callable[[Activation, ModelResponse], Awaitable[None]] | None = None,
        session_id: str | None = None,
    ) -> None:
        if not isinstance(system_prompt, str):
            raise TypeError("system_prompt must be a string")
        if not isinstance(python_host, bool):
            raise TypeError("python_host must be a bool")
        if session_id is not None and (
            not isinstance(session_id, str) or not session_id.strip()
        ):
            raise TypeError("session_id must be a non-empty string when given")
        self.python_enabled = python_host
        self.settings = settings
        self.backend = backend
        self.workspace = workspace.resolve()
        self.tool_catalog = tool_catalog or DefaultToolCatalog(str(self.workspace))
        self.echo = echo or (lambda _text: None)
        self.journal_path = journal_path or (self.workspace / ".nervipulsa" / "journal.sqlite")
        self.output_dir = self.workspace / ".nervipulsa" / "outputs"
        self.journal = Journal(self.journal_path)
        # A stable session id is what lets `restore_transcript` find this
        # scope's last snapshot after a restart. Default stays random, so
        # existing callers keep their isolation and cannot accidentally
        # resume someone else's conversation.
        self.bus = Bus(session_id=session_id)
        self._explicit_session_id = session_id is not None
        self.session_reused = False
        self.trace: list[Event] = []
        self._event_counts: Counter[str] = Counter()
        self._event_total = 0
        self.listeners: list[Callable[[Event], None]] = []
        self.llm_box = Mailbox(
            "llm",
            ordinary_limit=settings.ordinary_limit,
            result_limit=settings.result_limit,
            feedback_limit=1,
        )
        self.python_box = Mailbox("python_host", ordinary_limit=max(8, settings.result_limit))
        self.control_box = Mailbox("python_host.control", ordinary_limit=32)
        self.ui_box = Mailbox("ui", ordinary_limit=256, diagnostic_limit=16)
        self.life_box = Mailbox("lifecycle", ordinary_limit=4)
        self._register()
        self.user_emitter = self.bus.emitter("cli")
        self.llm_emitter = self.bus.emitter("llm")
        self.host_emitter = self.bus.emitter("python_host")
        if python_host:
            self.host = PythonHost(
                requests=self.python_box,
                control=self.control_box,
                ui=self.host_emitter,
                results=self.host_emitter,
                workspace=self.workspace,
                output_dir=self.output_dir / self.bus.session_id,
                max_timeout=settings.max_timeout,
                journal=self.journal,
                session_id=self.bus.session_id,
            )
        else:
            self.host = NullPythonHost()
        self.actor = LLMActor(
            bus_state=lambda: self.bus.state,
            bus_seq=lambda: self.bus.seq,
            inbox=self.llm_box,
            backend=backend,
            emitter=self.llm_emitter,
            ui=self.llm_emitter,
            workspace=str(self.workspace),
            model=settings.model,
            session_id=self.bus.session_id,
            journal=self.journal,
            max_activations=settings.max_activations,
            max_timeout=settings.max_timeout,
            default_timeout=settings.default_timeout,
            context_limit=settings.context_limit,
            max_output_tokens=settings.max_output_tokens,
            batch_limit=settings.batch_limit,
            runtime_facts=self.host.runtime_facts,
            tool_catalog=self.tool_catalog,
            system_prompt=system_prompt,
            response_commit_hook=response_commit_hook,
        )
        self.actor.note = self.echo
        self._tasks: list[asyncio.Task[None]] = []
        self._shutting = False
        self._lifecycle_lock = asyncio.Lock()
        self._session_lease: SessionLease | None = None
        self._start_attempted = False

    def _register(self) -> None:
        routes = {
            "user.message": self.llm_box,
            "runtime.observation": self.llm_box,
            "assistant.message": self.ui_box,
            "agent.error": self.ui_box,
            "agent.activation_finished": self.ui_box,
            "agent.feedback": self.llm_box,
            "agent.handler_fired": self.llm_box,
            "agent.retry": self.llm_box,
            "session.shutdown": self.life_box,
        }
        if self.python_enabled:
            # With no host, these routes are absent rather than pointed at a
            # mailbox nobody drains: a submission is refused at admission with
            # `unknown_route` instead of being silently queued forever.
            routes.update({
                "python.requested": self.python_box,
                "python.started": self.ui_box,
                "python.finished": self.llm_box,
                "python.cancel": self.control_box,
                "python.cancel_result": self.ui_box,
                "python.environment_changed": self.llm_box,
                "python.environment_discovered": self.llm_box,
            })
        for event_type, mailbox in routes.items():
            self.bus.register(event_type, mailbox)

    def add_listener(self, listener: Callable[[Event], None]) -> None:
        self.listeners.append(listener)

    def event_count(self, event_type: str | None = None) -> int:
        """Return cumulative observed events, independent of the trace window."""
        if event_type is None:
            return self._event_total
        return self._event_counts[event_type]

    async def start(self, *, restore_transcript: bool = False) -> dict[str, Any] | None:
        """Lease the session, then optionally restore its model view; never replay."""
        async with self._lifecycle_lock:
            if self._start_attempted or self._shutting:
                raise RuntimeError("runtime has already been started or shut down")
            self._start_attempted = True
            try:
                history, snapshot = await _finish_before_cancelling(
                    asyncio.to_thread(self._start_journal, restore_transcript)
                )
                if history is not None:
                    self.session_reused = history["exists"]
                    self.bus.reserve_seq_floor(history["seq_floor"])
                restore_report = None
                if restore_transcript:
                    restore_report = self._apply_transcript_snapshot(self.bus.session_id, snapshot)
                self.bus.add_observer(self._observe)
                self.bus.add_delivery_sink(self._observe_delivery)
                self.bus.start()
                self.host.start()
                self._tasks = [
                    asyncio.create_task(self.actor.run(), name="llm-actor"),
                    asyncio.create_task(self._ui_loop(), name="ui"),
                    asyncio.create_task(self._lifecycle(), name="lifecycle"),
                ]
                return restore_report
            except BaseException:
                await _finish_before_cancelling(self._close(asyncio.current_task()))
                raise

    def _start_journal(self, restore_transcript: bool) -> tuple[Any, Any]:
        # This entire disk phase finishes before cancellation can clean up.
        self._session_lease = SessionLease.acquire(self.journal_path, self.bus.session_id)
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.journal.start()
        if not self.journal.flush(timeout=15):
            detail = self.journal.error or "writer did not acknowledge startup flush"
            raise RuntimeError(f"journal initialization failed: {detail}")
        history = (
            self.journal.session_history_state(self.bus.session_id)
            if self._explicit_session_id else None
        )
        snapshot = (
            self.journal.latest_transcript_snapshot(self.bus.session_id)
            if restore_transcript else None
        )
        return history, snapshot

    def restore_transcript(self, *, session_id: str | None = None) -> dict[str, Any]:
        """Reload this session's last committed model view, if one exists.

        Call after `start()` and before submitting new input. What is restored
        is only the transcript: no mailbox frames, no activation ledger, no
        Python namespace, no pending tool effects. Those stay inspection-only,
        because replaying them would re-run side effects.

        The session id defaults to this Runtime's own bus session, so a caller
        that keeps one journal per scope does not have to track it. Pass an
        explicit id when several runtimes share a journal file.

        Restoring replaces the model view. The snapshot's remaining event ids
        are loaded into `seen`, but submitting an application observation again
        creates a new event id, so this does not guarantee deduplication of
        source observations or recovery of unfinished work.
        """
        if self.actor.compacting:
            raise RuntimeError("cannot restore a transcript during compaction")
        target = self.bus.session_id if session_id is None else session_id
        snapshot = self.journal.latest_transcript_snapshot(target)
        return self._apply_transcript_snapshot(target, snapshot)

    def _apply_transcript_snapshot(
        self, target: str, snapshot: dict[str, Any] | None
    ) -> dict[str, Any]:
        if snapshot is None:
            return {"restored": False, "reason": "no_snapshot", "session_id": target}
        report = self.actor.transcript.restore(
            snapshot["messages"],
            event_ids=snapshot["event_ids"],
            event_types=snapshot["event_types"],
        )
        # Startup reserves all persisted ids, including events absent from the
        # model view. Also reserve snapshot ids when importing another session.
        highest = self.bus.seq
        for event_id in snapshot["event_ids"]:
            if isinstance(event_id, str) and event_id.startswith("evt_"):
                try:
                    highest = max(highest, int(event_id[4:]))
                except ValueError:
                    continue
        if highest:
            self.bus.reserve_seq_floor(highest)
        return {
            "restored": True,
            "session_id": target,
            "from_activation": snapshot["activation_id"],
            "committed_at": snapshot["committed_at"],
            "seq_floor": highest,
            **report,
        }

    def _input_capacity_exceeded(self) -> bool:
        return (
            len(self.actor.held) + self.llm_box.ordinary_size
            >= self.llm_box.ordinary_limit
        )

    def submit_text(self, text: str) -> Delivery:
        if self._input_capacity_exceeded():
            return Delivery(False, reason="capacity_exceeded")
        return self.user_emitter.call("user.message", {"text": text})

    def submit_observation(self, observation: Mapping[str, Any]) -> Delivery:
        """Admit a detached JSON object; acceptance does not imply presentation."""
        if not isinstance(observation, Mapping):
            return Delivery(False, reason="invalid_payload")
        # Paused actors temporarily hold drained events outside the mailbox.
        # Count those events for both text and observation admission.
        if self._input_capacity_exceeded():
            return Delivery(False, reason="capacity_exceeded")
        try:
            payload = dict(observation)
        except (TypeError, ValueError):
            return Delivery(False, reason="invalid_payload")
        return self.user_emitter.call("runtime.observation", payload)

    async def wait_for_activation(
        self,
        *,
        input_event_id: str | None = None,
        activation_id: str | None = None,
        timeout: float | None = None,
        after_version: int | None = None,
    ) -> Activation | None:
        """Await the activation for one input until it stops running.

        This is the supported input→output correlation: pass the `event_id` a
        submission returned and get back the activation that consumed it, once
        it has committed, paused, or failed. It waits on the actor's own state
        transition, so a host needs no polling interval and no knowledge of the
        activation ledger's layout.

        `None` means the timeout elapsed first, or nothing has consumed that
        input yet - for example while the actor is paused and has not been
        resumed. The actor's paused pointer says why.
        """
        return await self.actor.wait_for_activation(
            input_event_id=input_event_id,
            activation_id=activation_id,
            timeout=timeout,
            after_version=after_version,
        )

    def activation_for_event(self, event_id: str) -> Activation | None:
        """The activation that consumed this input event, if any."""
        return self.actor.activation_for_event(event_id)

    def cancel(self, execution_id: str, reason: str = "cli") -> Delivery:
        return self.user_emitter.call(
            "python.cancel",
            {"execution_id": execution_id, "reason": reason},
        )

    def cancel_running(self, reason: str = "cli") -> Delivery | None:
        active = self.host.active_execution_facts()
        if active is None:
            return None
        return self.cancel(str(active["execution_id"]), reason)

    def retry(self) -> Delivery:
        return self.user_emitter.call("agent.retry", {}, lane=Lane.RETRY)

    async def compact_context(self) -> dict[str, Any]:
        """Checkpoint an idle session's compacted context before reporting success."""
        if self._shutting or self.bus.state is not RuntimeState.RUNNING:
            return {"status": "skipped", "reason": "runtime_not_running"}
        if not self.host.idle:
            return {"status": "skipped", "reason": "busy"}
        return await self.actor.compact_context()

    def status(self) -> dict[str, Any]:
        paused = self.actor.paused
        context_chars = self.actor.projector.view_length()
        active_execution = self.host.active_execution_facts()
        return {
            "model": self.settings.model or "(unset)",
            "provider": self.settings.provider,
            "workspace": str(self.workspace),
            "runtime": self.bus.state.value,
            "actor": "paused" if paused is not None else self.actor.phase,
            "pause_reason": None if paused is None else paused.error_kind,
            "pause_hint": None if paused is None else pause_hint(paused.error_kind),
            "python": (
                (self.host.current_execution_id or "idle")
                if self.python_enabled
                else "disabled"
            ),
            "python_enabled": self.python_enabled,
            "python_active_execution": active_execution,
            "python_queue": self.host.queue_size,
            "transcript_chars": context_chars,
            "context_limit_chars": self.actor.context_limit,
            "context_remaining_chars": max(0, self.actor.context_limit - context_chars),
            "context_compressing": self.actor.compacting,
            "worker_epoch": self.host.worker_epoch,
            "journal_incomplete": self.journal.incomplete,
            "journal_dropped": self.journal.dropped,
            "journal_error": self.journal.error,
            "api_key": "set" if self.settings.api_key else "missing",
        }


    def logs(self, limit: int = 20) -> dict[str, list[dict[str, Any]]]:
        if not self.journal.flush(timeout=2):
            detail = self.journal.error or "writer did not flush before timeout"
            raise RuntimeError(f"journal flush failed: {detail}")
        return self.journal.recent(self.bus.session_id, limit)

    def unresolved_effects(self, limit: int = 100) -> list[dict[str, Any]]:
        return self.journal.unresolved_effects(limit=limit)

    def inspect_durable(self, session_id: str | None = None, limit: int = 100) -> dict[str, Any]:
        """Read-only inspection of durable memory commits (never auto-replays).

        Defaults to the current session; pass an explicit old session_id after
        restart to inspect the previous session. The returned payload carries a
        ``notice`` stating it is inspectable but not resumable: no python_exec
        replay, no mailbox restore, no namespace restore.
        """
        target = session_id or self.bus.session_id
        return self.journal.durable_inspect(target, limit)

    def durable_sessions(self, limit: int = 100) -> list[dict[str, Any]]:
        """List sessions with durable memory commits (newest first)."""
        return self.journal.durable_sessions(limit)

    def ui_diagnostics_status(self) -> dict[str, int]:
        """Bounded diagnostic reservation counters for the UI mailbox."""
        return {
            "ordinary_size": self.ui_box.ordinary_size,
            "ordinary_limit": self.ui_box.ordinary_limit,
            "diagnostic_size": self.ui_box.diagnostic_size,
            "diagnostic_limit": self.ui_box.diagnostic_limit,
            "diagnostic_dropped": self.ui_box.diagnostic_dropped,
        }

    def record_effect_assessment(
        self,
        session_id: str,
        execution_id: str,
        assessment: str,
        operator: str,
        evidence: str,
    ) -> dict[str, Any]:
        return self.journal.record_effect_assessment(
            session_id, execution_id, assessment, operator, evidence
        )

    def effect_assessments(self, limit: int = 100) -> list[dict[str, Any]]:
        return self.journal.effect_assessments(limit)

    def apply_provider_settings(self, settings: Settings, backend: Any) -> None:
        self.settings = settings
        self.backend = backend
        self.actor.backend = backend
        self.actor.model = settings.model

    def execution_output(self, execution_id: str, stream: str) -> str:
        if stream not in {"stdout", "stderr"}:
            raise ValueError("stream must be stdout or stderr")
        event = next(
            (
                item
                for item in reversed(self.trace)
                if item.type == "python.finished" and item.reply_to == execution_id
            ),
            None,
        )
        if event is not None:
            payload = event.payload
        else:
            self.journal.flush(timeout=2)
            record = self.journal.execution_event(self.bus.session_id, execution_id)
            if record is None:
                raise ValueError(f"no Python output found for execution {execution_id}")
            try:
                payload = json.loads(str(record["payload_json"]))
            except (KeyError, json.JSONDecodeError) as exc:
                raise ValueError(f"stored output record for {execution_id} is invalid") from exc
        artifact = payload.get(f"{stream}_artifact_path")
        if isinstance(artifact, str):
            root = self.output_dir.resolve()
            path = Path(artifact).resolve()
            try:
                path.relative_to(root)
            except ValueError as exc:
                raise ValueError("output artifact path is outside the workspace output directory") from exc
            try:
                return path.read_text(encoding="utf-8", errors="replace")
            except OSError as exc:
                raise ValueError(f"cannot read saved {stream} output: {exc}") from exc
        text = payload.get(stream)
        if not isinstance(text, str):
            raise ValueError(f"complete {stream} output is unavailable")
        total_bytes = payload.get(f"{stream}_bytes")
        if isinstance(total_bytes, int) and total_bytes > len(text.encode("utf-8")):
            raise ValueError(f"complete {stream} output artifact is missing")
        return text

    async def wait_until_idle(self, timeout: float | None = 10) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        stable = 0
        while deadline is None or time.monotonic() < deadline:
            paused = self.actor.paused is not None
            if deadline is None and paused:
                return False
            if self.bus.state is not RuntimeState.RUNNING:
                return False
            idle = (
                self.actor.phase == "waiting"
                and not self.actor.busy
                and not self.actor.compacting
                and not paused
                and not self.actor.held
                and self.host.idle
                and self.llm_box.size == 0
                and self.bus.state is RuntimeState.RUNNING
            )
            if idle:
                stable += 1
                if stable >= 3:
                    return True
            else:
                stable = 0
            await asyncio.sleep(0.02)
        return False

    async def shutdown(self) -> None:
        async with self._lifecycle_lock:
            if self._shutting:
                return
            await _finish_before_cancelling(self._close(asyncio.current_task()))

    async def _close(self, caller: asyncio.Task[Any] | None) -> None:
        self._shutting = True
        if self.bus.state is RuntimeState.RUNNING:
            self.bus.begin_draining()
        self.actor.request_stop()
        try:
            await self.host.close()
        finally:
            if self.bus.state is not RuntimeState.CLOSED:
                self.bus.close()
            # A lifecycle task can itself request shutdown. Do not cancel or
            # await that caller from its own shielded cleanup operation.
            tasks = [task for task in self._tasks if task is not caller]
            for task in tasks:
                if not task.done():
                    task.cancel()
            try:
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                await self.actor.wait_for_manual_compaction()
                await asyncio.to_thread(self._close_journal)

    def _close_journal(self) -> None:
        try:
            self.journal.flush(timeout=5)
        finally:
            # A flush/close timeout is not proof that the writer stopped.
            # Keep the lease until it cannot write this session any longer.
            while not self.journal.close(timeout=5):
                if not self.journal._thread.is_alive():
                    break
            lease, self._session_lease = self._session_lease, None
            if lease is not None:
                lease.close()

    def _observe(self, event: Event) -> None:
        self._event_total += 1
        self._event_counts[event.type] += 1
        self.trace.append(event)
        if len(self.trace) > TRACE_EVENT_RETENTION:
            del self.trace[:_TRACE_EVENT_PRUNE_BATCH]
        self.journal.observe_event(event)
        if event.type == "python.requested":
            self.echo(f"python {event.id}")
            code = str(event.payload.get("code") or "").strip("\n")
            preview = self._excerpt(code, 240) if code else ""
            if preview:
                for line in preview.splitlines():
                    self.echo(f"  {line}")
            else:
                self.echo("  (no code)")
        elif event.type == "python.finished":
            self._render(event)
        for listener in tuple(self.listeners):
            try:
                listener(event)
            except Exception:
                pass

    def _observe_delivery(self, event: Event | None, receiver: str, delivery: Delivery) -> None:
        self.journal.observe_delivery(self.bus.session_id, event, receiver, delivery)

    async def _ui_loop(self) -> None:
        while True:
            batch = await self.ui_box.take_batch(32)
            if not batch:
                return
            for event in batch:
                self._render(event)

    async def _lifecycle(self) -> None:
        while not self._shutting:
            batch = await self.life_box.take_batch(4)
            if not batch:
                return
            if any(event.type == "session.shutdown" for event in batch):
                await self.shutdown()
                return

    def _render(self, event: Event) -> None:
        if event.type == "assistant.message":
            text = str(event.payload.get("text") or "")
            if text.strip():
                self.echo(text)
            return
        if event.type == "python.started":
            self.echo(f"python {event.payload.get('execution_id')}  running")
            return
        if event.type == "python.finished":
            execution_id = event.reply_to or event.payload.get("execution_id")
            status = str(event.payload.get("status") or "unknown")
            try:
                duration_ms = max(0, int(event.payload.get("duration_ms") or 0))
            except (TypeError, ValueError):
                duration_ms = 0
            self.echo(f"python {execution_id}  {status}  {duration_ms / 1000:.2f}s")
            streams: list[tuple[str, str, int, bool]] = []
            for stream in ("stdout", "stderr"):
                text = str(event.payload.get(stream) or "")
                preview_bytes = len(text.encode("utf-8"))
                total = event.payload.get(f"{stream}_bytes")
                if not isinstance(total, int) or isinstance(total, bool):
                    total = preview_bytes
                excerpt = self._excerpt(text, 280)
                stream_truncated = total > preview_bytes
                if excerpt or stream_truncated:
                    streams.append((stream, excerpt, total, stream_truncated))
            truncated = any(item[3] for item in streams) or bool(event.payload.get("truncated"))
            label_streams = len(streams) > 1 or any(item[0] == "stderr" or item[3] for item in streams)
            for stream, excerpt, total, stream_truncated in streams:
                if stream_truncated:
                    self.echo(f"  {stream}  {total:,} bytes, preview")
                elif label_streams:
                    self.echo(f"  {stream}")
                indent = "    " if label_streams or stream_truncated else "  "
                for line in excerpt.splitlines():
                    self.echo(f"{indent}{line}")
            if status == "failed":
                exception = event.payload.get("exception")
                if not isinstance(exception, str) or not exception:
                    exception = next(
                        (
                            line.strip()
                            for line in reversed(str(event.payload.get("stderr") or "").splitlines())
                            if line.strip()
                        ),
                        "",
                    )
                if exception:
                    already_shown = any(
                        exception.strip() == line.strip()
                        for _, excerpt, _, _ in streams
                        for line in excerpt.splitlines()
                    )
                    if not already_shown:
                        self.echo(f"  {self._excerpt(exception, 220)}")
            if truncated:
                self.echo(f"  /output {execution_id}")
            self._echo_context()
            return
        if event.type == "python.cancel_result":
            self.echo(
                f"python {event.payload.get('execution_id')}  cancel {event.payload.get('status')}"
            )
            return
        if event.type == "agent.error":
            self.echo(f"error  {event.payload.get('kind')}  {event.payload.get('message')}")

    def _echo_context(self) -> None:
        used = self.actor.projector.view_length()
        limit = max(1, self.actor.context_limit)
        percent = min(100, round(100 * used / limit))
        line = f"  context  {used:,}/{self.actor.context_limit:,}  {percent}%"
        if self.actor.compacting:
            line += "  compressing"
        self.echo(line)

    @staticmethod
    def _excerpt(value: str, limit: int) -> str:
        if len(value) <= limit:
            return value.rstrip()
        head = max(1, limit * 2 // 3)
        tail = max(1, limit - head - 24)
        omitted = len(value) - head - tail
        return f"{value[:head]}\n… [{omitted} chars omitted] …\n{value[-tail:]}"
