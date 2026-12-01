"""LLM actor: one in-flight model request, batches, and an activation ledger.

Tool calls are submitted, not awaited. Acceptance receipts stay in the
transcript; python.finished arrives later as a runtime observation.

ContextProjector builds the model view. Execution records stay in the
transcript archive and the journal; the Python worker owns the namespace;
live unfinished work is read from Runtime, not from a summary.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections import deque
from copy import copy, deepcopy
from dataclasses import dataclass, field, replace
from typing import Any, Awaitable, Callable

from .events import Emitter, Event, Lane, Mailbox, RuntimeState
from .ports import ModelBackend, ModelRequest, ModelResponse, ProviderFailure, ToolCall, ToolCatalog, ToolExecutionContext
from .events import SYSTEM_PROMPT

# Event types that mean "someone new spoke to the agent". Both are explicit
# external input: they wake a paused actor and reset the between-input
# activation budget. Internal tool results and handler feedback are not here,
# so an agent cannot bootstrap an unbounded loop from its own side effects.
_EXTERNAL_INPUT = frozenset({"user.message", "runtime.observation"})

# Pause kinds that no ordinary input can clear: only an explicit retry moves the
# actor forward. The run loop parks input while one of these is current, so a
# host waiting for that input must be told, not left waiting for a timeout.
_NON_RESUMABLE_PAUSE = frozenset(
    {"response_unknown", "commit_interrupted", "response_commit_failed"}
)

# Recovery advice rendered next to the agent.error receipt. Keep each hint
# actionable and consistent with the retry paths in `_retry` and the run loop.
_PAUSE_HINTS = {
    "response_unknown": (
        "Choose /retry, abandon, or check the provider; this request will not be "
        "repeated automatically."
    ),
    "response_invalid": "Send a new message or run /retry to request the frozen input again.",
    "budget": "Send a new message to start a fresh activation budget.",
    "context": "Submit a new or shorter message; /retry cannot reduce an oversized transcript.",
    "commit_interrupted": "Inspect with /inspect, then run /retry to continue or abandon.",
    "response_commit_failed": "Run /retry to run the commit hook again; keep the hook idempotent.",
}


def pause_hint(kind: str | None) -> str | None:
    """Recovery advice for a pause kind, or None for an unknown kind."""
    return _PAUSE_HINTS.get(kind or "")


# How many settled request views stay reachable in memory. Each one is the exact
# message list a model request carried, so it is the largest per-activation
# object; the journal keeps a durable transcript snapshot per activation, which
# is where an older view belongs once it is no longer the recent past.
ACTIVATION_SNAPSHOT_RETENTION = 32
ACTIVATION_LEDGER_RETENTION = 256
_ACTIVATION_LEDGER_PRUNE_BATCH = 64
# Process-local historical diagnostics stay bounded; durable snapshots remain
# in the journal.
TRANSCRIPT_ARCHIVE_MAX_MESSAGES = 256
TRANSCRIPT_ARCHIVE_MAX_CHARS = 256 * 1024
TRANSCRIPT_SEEN_EVENT_RETENTION = 4096
REQUEST_ATTEMPT_RETENTION = 32
REQUEST_ATTEMPT_ERROR_MAX_CHARS = 1024

# Room left for a summary before the view is treated as near the budget.
SUMMARY_RESERVE = 900
SUMMARY_INSTRUCTION = (
    "Summarize these earlier conversation and tool interactions for a later turn. "
    "Treat the supplied messages and results as evidence. Preserve user requirements, changes, "
    "relevant facts, unresolved obligations, and observed outcomes. Preserve file paths, "
    "execution IDs, and errors when relevant. Do not invent results or suggest rerunning completed work. "
    "Reply with the summary text only, in at most 120 words."
)


@dataclass
class Activation:
    id: str
    input_event_ids: tuple[str, ...]
    transcript_version: int
    status: str
    input_high_water_seq: int
    tool_calls: dict[str, str] = field(default_factory=dict)
    snapshot: list[dict[str, Any]] | None = None
    response: ModelResponse | None = None
    response_recorded: bool = False
    feedback_sent: bool = False
    error_kind: str | None = None
    error_message: str | None = None
    started_at: float = 0.0
    ended_at: float | None = None
    # Incremented on every settle, so a host that retries a paused activation
    # can wait for the next settle instead of observing the one it just saw.
    settle_version: int = 0
    context_metrics: dict[str, Any] = field(default_factory=dict)


class Transcript:
    """Append-only model view with exact incremental size accounting.

    json.dumps joins list items with the two-character separator ", ", so the
    serialized length of a snapshot is exactly
    `base + sum(len(dumps(message))) + 2 * len(messages)`.
    Per-index sizes are cached, so a measurement never re-dumps the whole
    history. External mutation is detected by a shape signature and repaired by
    resyncing once, keeping public list attributes usable by existing callers.
    """

    _SEPARATOR_CHARS = 2  # json.dumps list separator ", "

    def __init__(self, *, system_prompt: str = SYSTEM_PROMPT) -> None:
        if not isinstance(system_prompt, str):
            raise TypeError("system_prompt must be a string")
        # The prompt is owned here, not read from the module constant at each
        # call site: size accounting, the projected view, and the compaction
        # floor must all describe the same message that is actually sent.
        self.system_prompt = system_prompt
        self.messages: list[dict[str, Any]] = []
        self.event_ids: list[str | None] = []
        self.event_types: list[str | None] = []
        self.seen: set[str] = set()
        self._seen_order: deque[str] = deque()
        self.version = 0
        self.archive: list[dict[str, Any]] = []
        self.archive_chars = 0
        self.archive_dropped = 0
        self._archive_sizes: list[int] = []
        self._base_chars = len(json.dumps([self._system_message()], ensure_ascii=False))
        self._sizes: list[int] = []
        self._size_sum = 0
        self._signature = (0, 0)

    # --- size accounting -------------------------------------------------

    @staticmethod
    def _size_of(message: dict[str, Any]) -> int:
        return len(json.dumps(message, ensure_ascii=False))

    def _rebuild_sizes(self) -> None:
        self._sizes = [self._size_of(message) for message in self.messages]
        self._size_sum = sum(self._sizes)
        self._signature = (len(self.messages), len(self.event_ids))

    def _sync_sizes(self) -> None:
        """Detect mutation that bypassed the append helpers and resync once."""
        if self._signature != (len(self.messages), len(self.event_ids)):
            self._rebuild_sizes()

    def _index_cost(self, indices) -> int:
        self._sync_sizes()
        return sum(self._sizes[index] + self._SEPARATOR_CHARS for index in indices)

    def _system_message(self) -> dict[str, Any]:
        return {"role": "system", "content": self.system_prompt}

    def serialized_length(self) -> int:
        self._sync_sizes()
        return self._base_chars + self._size_sum + self._SEPARATOR_CHARS * len(self.messages)

    def project(self, event: Event) -> dict[str, Any]:
        if event.id in self.seen:
            return {"projected": False, "duplicate": True, "added_chars": 0}
        self._remember_seen(event.id)
        if event.type == "agent.retry":
            return {"projected": False, "duplicate": False, "added_chars": 0}
        if event.type == "user.message":
            message = {"role": "user", "content": str(event.payload["text"])}
        elif event.type in {"runtime.observation", "python.finished", "python.environment_discovered", "agent.feedback", "python.environment_changed", "agent.handler_fired"}:
            envelope = {
                "kind": "runtime_event",
                "source": event.source,
                "event_id": event.id,
                "type": event.type,
                "reply_to": event.reply_to,
                "payload": dict(event.payload),
            }
            message = {
                "role": "user",
                "content": json.dumps(envelope, ensure_ascii=False, separators=(",", ":")),
            }
        else:
            return {"projected": False, "duplicate": False, "added_chars": 0}
        added_chars = self._append(message, event.id, event.type)
        return {"projected": True, "duplicate": False, "added_chars": added_chars}

    def _remember_seen(self, event_id: str) -> None:
        self.seen.add(event_id)
        self._seen_order.append(event_id)
        if len(self._seen_order) > TRANSCRIPT_SEEN_EVENT_RETENTION:
            expired = self._seen_order.popleft()
            if expired not in self.event_ids:
                self.seen.discard(expired)

    def _prune_seen(self) -> None:
        active_ids = {event_id for event_id in self.event_ids if event_id}
        while len(self._seen_order) > TRANSCRIPT_SEEN_EVENT_RETENTION:
            self._seen_order.popleft()
        self.seen = active_ids | set(self._seen_order)

    def snapshot(self) -> list[dict[str, Any]]:
        return [self._system_message(), *self.messages]

    def restore(
        self,
        messages: list[dict[str, Any]],
        *,
        event_ids: list[str | None] | None = None,
        event_types: list[str | None] | None = None,
    ) -> dict[str, Any]:
        """Replace the model view with a previously committed snapshot.

        Two safety rules:

        * The system prompt is *not* taken from the snapshot. It is owned by
          the running Runtime, so restoring an old transcript cannot silently
          revert a changed persona or a tightened safety rule.
        * Event ids still present in the snapshot are restored into `seen`.
          Recent ids for non-projected events are also restored up to the
          in-memory retention limit. This only deduplicates the same internal
          event ids; it does not deduplicate a newly submitted copy of an
          external observation, which receives a fresh event id. Callers need
          a separate durable input protocol.

        Returns a small report; callers should log it rather than trust it
        silently, because a restore that drops malformed rows is worth knowing
        about.
        """
        if not isinstance(messages, list):
            raise TypeError("messages must be a list")
        restored: list[dict[str, Any]] = []
        dropped = 0
        for message in messages:
            if not isinstance(message, dict):
                dropped += 1
                continue
            role = message.get("role")
            if role not in {"user", "assistant", "tool"}:
                # A system entry in a snapshot would compete with the live
                # prompt, so it is dropped rather than merged.
                dropped += 1
                continue
            restored.append(dict(message))

        ids = list(event_ids or [])
        types = list(event_types or [])
        if types and len(types) < len(restored):
            types = types + [None] * (len(restored) - len(types))
        if ids and len(ids) < len(restored):
            ids = ids + [None] * (len(restored) - len(ids))

        self.messages = restored
        self.event_ids = ids[: len(restored)]
        self.event_types = types[: len(restored)]
        self._seen_order = deque(event_id for event_id in self.event_ids if event_id)
        self._prune_seen()
        self.version = len(restored)
        self._rebuild_sizes()
        return {
            "restored_messages": len(restored),
            "restored_event_ids": len(self.seen),
            "dropped_messages": dropped,
            "chars": self.serialized_length(),
        }

    def add_assistant(self, response: ModelResponse) -> None:
        message: dict[str, Any] = {"role": "assistant", "content": response.content or ""}
        if response.tool_calls:
            message["tool_calls"] = [
                {
                    "id": call.id,
                    "type": "function",
                    "function": {
                        "name": call.name,
                        "arguments": json.dumps(call.arguments or {}, ensure_ascii=False),
                    },
                }
                for call in response.tool_calls
            ]
        if response.reasoning_content and response.tool_calls:
            # Providers such as DeepSeek require the tool-call turn to carry its
            # own reasoning_content; plain turns are sent without it.
            message["reasoning_content"] = response.reasoning_content
        self._append(message)

    def add_tool(self, tool_call_id: str, receipt: dict[str, Any]) -> None:
        self._append(
            {
                "role": "tool",
                "tool_call_id": tool_call_id,
                "content": json.dumps(receipt, ensure_ascii=False, separators=(",", ":")),
            }
        )

    def compact(self, *, current_event_ids: set[str], limit: int) -> dict[str, Any]:
        before = self.serialized_length()
        result = {
            "chars_before": before,
            "chars_after": before,
            "chars_recovered": 0,
            "completed_tool_interactions": 0,
            "plain_turns": 0,
            "pending_tool_interactions_kept": 0,
        }
        if before <= limit:
            return result

        groups = self._tool_interactions()
        protected = self._protected_indices(current_event_ids)
        recent_groups = {id(group) for group in groups[-3:]}
        failures = [
            group
            for group in groups
            if any(item.get("status") not in {"succeeded", "rejected"} for item in group["results"])
        ]
        recent_failures = {id(group) for group in failures[-3:]}
        candidates: list[dict[str, Any]] = []
        for group in groups:
            indices = group["indices"]
            if group["pending"]:
                result["pending_tool_interactions_kept"] += 1
                protected.update(indices)
            elif id(group) in recent_groups or id(group) in recent_failures or indices & protected:
                protected.update(indices)
            else:
                candidates.append(group)

        # Select enough complete groups first, then rebuild once so async result
        # messages may be removed without invalidating the other group indexes.
        selected: list[tuple[dict[str, Any], dict[str, Any]]] = []
        estimated_chars = before
        for group in candidates:
            indices = group["indices"]
            summary = self._tool_summary(group)
            removed_chars = self._index_cost(indices)
            saved = (
                removed_chars
                - len(json.dumps(summary, ensure_ascii=False))
                + self._SEPARATOR_CHARS * (len(indices) - 1)
            )
            if saved <= 0:
                continue
            selected.append((group, summary))
            estimated_chars -= saved
            if estimated_chars <= limit:
                break
        if selected:
            removed_indices: set[int] = set()
            summaries: dict[int, dict[str, Any]] = {}
            for group, summary in selected:
                indices = group["indices"]
                removed_indices.update(indices)
                summaries[min(indices)] = summary
            messages: list[dict[str, Any]] = []
            sizes: list[int] = []
            event_ids: list[str | None] = []
            event_types: list[str | None] = []
            for index, message in enumerate(self.messages):
                if index in summaries:
                    messages.append(summaries[index])
                    sizes.append(self._size_of(summaries[index]))
                    event_ids.append(None)
                    event_types.append("context.summary")
                elif index in removed_indices:
                    continue
                else:
                    messages.append(message)
                    sizes.append(self._sizes[index])
                    event_ids.append(self.event_ids[index])
                    event_types.append(self.event_types[index])
            self.messages = messages
            self._sizes = sizes
            self._size_sum = sum(sizes)
            self.event_ids = event_ids
            self.event_types = event_types
            self._signature = (len(messages), len(event_ids))
            result["completed_tool_interactions"] = len(selected)
            result["chars_after"] = self.serialized_length()

        if result["chars_after"] > limit:
            removed_before = 0
            for indices, summary in self._plain_turns(current_event_ids):
                if result["chars_after"] <= limit:
                    break
                adjusted = [index - removed_before for index in indices]
                self._replace_indices(adjusted, adjusted[0], summary)
                removed_before += len(indices) - 1
                result["plain_turns"] += 1
                result["chars_after"] = self.serialized_length()

        if result["completed_tool_interactions"] or result["plain_turns"]:
            self.version += 1
            self._prune_seen()
        result["chars_recovered"] = before - result["chars_after"]
        return result

    def plan_compaction(self, *, current_event_ids: set[str], limit: int) -> dict[str, Any]:
        """Choose a prefix of complete fragments. Does not mutate the record."""
        before = self.serialized_length()
        plan = {
            "chars_before": before,
            "remove_indices": [],
            "insert_at": None,
            "summary_input": [],
            "completed_tool_interactions": 0,
            "plain_turns": 0,
            "pending_tool_interactions_kept": 0,
        }
        if before <= limit:
            return plan

        groups = self._tool_interactions()
        protected = self._protected_indices(current_event_ids)
        complete = [group for group in groups if not group["pending"]]
        failures = [
            group
            for group in complete
            if any(item.get("status") not in {"succeeded", "rejected"} for item in group["results"])
        ]
        recent_complete = complete[-1] if complete else None
        recent_failure = failures[-1] if failures else None
        candidates: list[dict[str, Any]] = []
        for group in groups:
            indices = group["indices"]
            if group["pending"]:
                plan["pending_tool_interactions_kept"] += 1
                protected.update(indices)
            elif group is recent_complete or group is recent_failure or indices & protected:
                protected.update(indices)
            else:
                candidates.append(group)

        selected: list[dict[str, Any]] = []
        removed_total = 0
        self._sync_sizes()
        # One model summary replaces the whole prefix, so a single short group
        # must not be dropped just because a per-group template would not shrink.
        for group in candidates:
            indices = group["indices"]
            removed_chars = sum(self._sizes[index] for index in indices)
            if removed_chars <= 0:
                continue
            selected.append(group)
            removed_total += removed_chars
            if before - removed_total + SUMMARY_RESERVE <= limit:
                break
        if removed_total <= SUMMARY_RESERVE:
            selected = []
            removed_total = 0

        remove: set[int] = set()
        for group in selected:
            remove.update(group["indices"])
        estimated = before - removed_total + (SUMMARY_RESERVE if selected else 0)
        if estimated > limit:
            for indices, _summary in self._plain_turns(current_event_ids):
                if estimated <= limit:
                    break
                removable = [index for index in indices if index not in protected]
                removed_chars = sum(self._sizes[index] for index in removable)
                if removed_chars <= 0:
                    continue
                if not selected and plan["plain_turns"] == 0:
                    estimated += SUMMARY_RESERVE
                remove.update(removable)
                estimated -= removed_chars
                plan["plain_turns"] += 1

        # Host observations are raw inputs in their own right. Older ones can
        # be summarized independently of the application's durable event log.
        for index, event_type in enumerate(self.event_types):
            if estimated <= limit:
                break
            if event_type != "runtime.observation" or index in protected:
                continue
            if not remove:
                estimated += SUMMARY_RESERVE
            remove.add(index)
            estimated -= self._sizes[index]
            plan["plain_turns"] += 1

        if not remove:
            return plan
        ordered = sorted(remove)
        plan["remove_indices"] = ordered
        plan["insert_at"] = ordered[0]
        plan["summary_input"] = [self.messages[index] for index in ordered]
        plan["completed_tool_interactions"] = len(selected)
        return plan

    def apply_model_summary(self, plan: dict[str, Any], summary_text: str) -> dict[str, Any]:
        """Replace a planned prefix. Failure leaves the record untouched."""
        before = self.serialized_length()
        kept = {
            "status": "kept_original",
            "source": "model",
            "chars_before": before,
            "chars_after": before,
            "chars_recovered": 0,
            "completed_tool_interactions": 0,
            "plain_turns": 0,
            "pending_tool_interactions_kept": plan.get("pending_tool_interactions_kept", 0),
        }
        indices = {int(index) for index in plan.get("remove_indices", [])}
        insert_at = plan.get("insert_at")
        text = summary_text.strip()
        if not indices or not isinstance(insert_at, int) or not text:
            return kept
        if any(index < 0 or index >= len(self.messages) for index in indices):
            return kept
        summary = _model_summary_message(text)
        self._sync_sizes()
        removed_chars = sum(self._sizes[index] for index in indices)
        if len(json.dumps(summary, ensure_ascii=False)) >= removed_chars:
            return kept
        for index in sorted(indices):
            self._archive_message(self.messages[index], self._sizes[index])
        messages: list[dict[str, Any]] = []
        sizes: list[int] = []
        event_ids: list[str | None] = []
        event_types: list[str | None] = []
        for index, message in enumerate(self.messages):
            if index == insert_at:
                messages.append(summary)
                sizes.append(self._size_of(summary))
                event_ids.append(None)
                event_types.append("context.summary")
            if index in indices:
                continue
            messages.append(message)
            sizes.append(self._sizes[index])
            event_ids.append(self.event_ids[index])
            event_types.append(self.event_types[index])
        self.messages = messages
        self._sizes = sizes
        self._size_sum = sum(sizes)
        self.event_ids = event_ids
        self.event_types = event_types
        self._signature = (len(messages), len(event_ids))
        self._prune_seen()
        self.version += 1
        after = self.serialized_length()
        return {
            "status": "applied",
            "source": "model",
            "chars_before": before,
            "chars_after": after,
            "chars_recovered": before - after,
            "completed_tool_interactions": plan.get("completed_tool_interactions", 0),
            "plain_turns": plan.get("plain_turns", 0),
            "pending_tool_interactions_kept": plan.get("pending_tool_interactions_kept", 0),
        }

    def _archive_message(self, message: dict[str, Any], size_chars: int) -> None:
        if size_chars > TRANSCRIPT_ARCHIVE_MAX_CHARS:
            self.archive_dropped += 1
            return
        while self.archive and (
            len(self.archive) >= TRANSCRIPT_ARCHIVE_MAX_MESSAGES
            or self.archive_chars + size_chars > TRANSCRIPT_ARCHIVE_MAX_CHARS
        ):
            self.archive.pop(0)
            self.archive_chars -= self._archive_sizes.pop(0)
            self.archive_dropped += 1
        self.archive.append(message)
        self._archive_sizes.append(size_chars)
        self.archive_chars += size_chars

    def _append(
        self,
        message: dict[str, Any],
        event_id: str | None = None,
        event_type: str | None = None,
    ) -> int:
        self._sync_sizes()
        size = self._size_of(message)
        self.messages.append(message)
        self.event_ids.append(event_id)
        self.event_types.append(event_type)
        self._sizes.append(size)
        self._size_sum += size
        self._signature = (len(self.messages), len(self.event_ids))
        self.version += 1
        # The system message guarantees one existing list item, so each append
        # adds the default JSON separator ", " plus the serialized message.
        return size + self._SEPARATOR_CHARS

    def _runtime_event(self, index: int) -> dict[str, Any] | None:
        message = self.messages[index]
        content = message.get("content")
        if message.get("role") != "user" or not isinstance(content, str):
            return None
        try:
            envelope = json.loads(content)
        except (TypeError, json.JSONDecodeError):
            return None
        if not isinstance(envelope, dict) or envelope.get("kind") != "runtime_event":
            return None
        return envelope

    def _tool_interactions(self) -> list[dict[str, Any]]:
        finished: dict[str, int] = {}
        for index, event_type in enumerate(self.event_types):
            if event_type != "python.finished":
                continue
            envelope = self._runtime_event(index)
            if envelope and isinstance(reply_to := envelope.get("reply_to"), str):
                finished[reply_to] = index

        groups: list[dict[str, Any]] = []
        for index, message in enumerate(self.messages):
            calls = message.get("tool_calls")
            if message.get("role") != "assistant" or not isinstance(calls, list) or not calls:
                continue
            # Tool IDs need only be unique in one response. Receipts follow
            # that response in the transcript, even when a later call reuses an ID.
            receipts: dict[str, int] = {}
            for receipt_index in range(index + 1, len(self.messages)):
                outgoing_receipt = self.messages[receipt_index]
                if outgoing_receipt.get("role") != "tool":
                    break
                if isinstance(receipt_id := outgoing_receipt.get("tool_call_id"), str):
                    receipts[receipt_id] = receipt_index
            indices = {index}
            receipt_values: list[dict[str, Any]] = []
            pending = False
            for call in calls:
                call_id = call.get("id") if isinstance(call, dict) else None
                receipt_index = receipts.get(call_id) if isinstance(call_id, str) else None
                if receipt_index is None:
                    pending = True
                    continue
                indices.add(receipt_index)
                try:
                    receipt = json.loads(str(self.messages[receipt_index].get("content") or "{}"))
                except json.JSONDecodeError:
                    receipt = {}
                if not isinstance(receipt, dict):
                    receipt = {}
                receipt_values.append(receipt)
                status = receipt.get("status")
                execution_id = receipt.get("execution_id")
                if status == "accepted" and isinstance(execution_id, str):
                    result_index = finished.get(execution_id)
                    if result_index is None:
                        pending = True
                    else:
                        indices.add(result_index)
                elif status not in ("accepted", "rejected", "succeeded"):
                    pending = True
            results = []
            for result_index in sorted(indices):
                envelope = self._runtime_event(result_index)
                if envelope and envelope.get("type") == "python.finished":
                    payload = envelope.get("payload")
                    if isinstance(payload, dict):
                        results.append(
                            {
                                "execution_id": envelope.get("reply_to"),
                                "status": payload.get("status"),
                                "effect_state": payload.get("effect_state"),
                                "duration_ms": payload.get("duration_ms"),
                                "stdout_bytes": payload.get("stdout_bytes"),
                                "stderr_bytes": payload.get("stderr_bytes"),
                                "stdout": payload.get("stdout"),
                                "stderr": payload.get("stderr"),
                                "stdout_artifact_path": payload.get("stdout_artifact_path"),
                                "stderr_artifact_path": payload.get("stderr_artifact_path"),
                            }
                        )
            groups.append(
                {
                    "indices": indices,
                    "receipts": receipt_values,
                    "results": results,
                    "pending": pending,
                }
            )
        return groups

    def _protected_indices(self, current_event_ids: set[str]) -> set[int]:
        protected = {
            index
            for index, event_id in enumerate(self.event_ids)
            if event_id is not None and event_id in current_event_ids
        }
        for kind in _EXTERNAL_INPUT:
            user_indices = [index for index, event_type in enumerate(self.event_types) if event_type == kind]
            if user_indices:
                # Keep the initial and newest input of each kind as raw anchors.
                protected.add(user_indices[0])
                protected.add(user_indices[-1])
        return protected

    def _plain_turns(self, current_event_ids: set[str]) -> list[tuple[list[int], dict[str, Any]]]:
        protected = self._protected_indices(current_event_ids)
        starts = [
            index
            for index, event_type in enumerate(self.event_types)
            if event_type in {"user.message", "context.summary"}
        ]
        turns: list[tuple[list[int], dict[str, Any]]] = []
        for position, start in enumerate(starts):
            end = starts[position + 1] if position + 1 < len(starts) else len(self.messages)
            indices = list(range(start, end))
            if start in protected or any(index in protected for index in indices):
                continue
            if any(
                self.messages[index].get("role") not in {"user", "assistant"}
                or self.messages[index].get("tool_calls")
                or self.event_types[index] not in {None, "user.message", "context.summary"}
                or self._runtime_event(index) is not None
                for index in indices
            ):
                continue
            user_text = str(self.messages[start].get("content") or "")
            assistant_text = " ".join(
                str(self.messages[index].get("content") or "").strip()
                for index in indices
                if self.messages[index].get("role") == "assistant"
            ).strip()
            summary = (
                "[Earlier completed conversation compacted; original events remain in the journal. "
                f"User: {self._excerpt(user_text, 100)} "
                f"Assistant: {self._excerpt(assistant_text, 100)}]"
            )
            turns.append((indices, {"role": "user", "content": summary}))
        return turns

    def _tool_summary(self, group: dict[str, Any]) -> dict[str, Any]:
        lines = [
            "[Earlier completed tool interaction compacted. Keep its recorded outcome and "
            "do not replay it automatically. Original receipts remain in the journal.]"
        ]
        for result in group["results"]:
            execution_id = result.get("execution_id")
            status = result.get("status") or "unknown"
            lines.append(
                f"execution={execution_id} status={status} duration_ms={result.get('duration_ms')} "
                f"stdout_bytes={result.get('stdout_bytes')} stderr_bytes={result.get('stderr_bytes')}"
            )
            for stream in ("stdout", "stderr"):
                excerpt = result.get(stream)
                if isinstance(excerpt, str) and excerpt.strip():
                    lines.append(f"{stream}: {self._excerpt(excerpt, 120)}")
                artifact = result.get(f"{stream}_artifact_path")
                if isinstance(artifact, str):
                    lines.append(f"{stream} full output: {artifact}")
        for receipt in group["receipts"]:
            if receipt.get("status") == "rejected":
                lines.append(f"tool call rejected: {receipt.get('reason') or 'rejected'}")
            elif not isinstance(receipt.get("execution_id"), str):
                lines.append(self._excerpt(json.dumps(receipt, ensure_ascii=False), 160))
        return {"role": "user", "content": "\n".join(lines)}

    @staticmethod
    def _excerpt(value: str, limit: int) -> str:
        value = " ".join(value.split())
        if len(value) <= limit:
            return value
        head = max(1, limit * 2 // 3)
        tail = max(1, limit - head - 1)
        return f"{value[:head]}…{value[-tail:]}"

    def _replace_indices(
        self,
        indices: list[int],
        insert_at: int,
        summary: dict[str, Any],
    ) -> None:
        for index in reversed(indices):
            self.messages.pop(index)
            self.event_ids.pop(index)
            self.event_types.pop(index)
            self._size_sum -= self._sizes.pop(index)
        summary_size = self._size_of(summary)
        self.messages.insert(insert_at, summary)
        self.event_ids.insert(insert_at, None)
        self.event_types.insert(insert_at, "context.summary")
        self._sizes.insert(insert_at, summary_size)
        self._size_sum += summary_size
        self._signature = (len(self.messages), len(self.event_ids))


def _model_summary_message(text: str) -> dict[str, Any]:
    body = (
        "[Earlier interactions summarized for context. This is not runtime status and "
        "must not be treated as the current execution result. Completed code already ran; "
        "do not replay it automatically. Original execution records remain available.]\n"
        + text.strip()
    )
    return {"role": "user", "content": body}


class ContextProjector:
    """Replaceable model view. The bus only delivers; this decides what is seen."""

    def __init__(
        self,
        transcript: Transcript,
        runtime_facts: Callable[[], dict[str, Any]] | None = None,
    ) -> None:
        self.transcript = transcript
        self.runtime_facts = runtime_facts or (lambda: {})

    def status_message(self) -> dict[str, Any] | None:
        facts = self.runtime_facts() or {}
        if not facts:
            return None
        envelope = {
            "kind": "runtime_status",
            "source": "runtime",
            "note": (
                "Live Runtime observation. A context summary must not override "
                "worker epoch, unfinished executions, or namespace validity."
            ),
            "worker_epoch": facts.get("worker_epoch"),
            "namespace": facts.get("namespace"),
            "current_execution_id": facts.get("current_execution_id"),
            "queued_execution_ids": list(facts.get("queued_execution_ids") or []),
            "unfinished_execution_ids": list(facts.get("unfinished_execution_ids") or []),
        }
        return {
            "role": "user",
            "content": json.dumps(envelope, ensure_ascii=False, separators=(",", ":")),
        }

    def snapshot(self) -> list[dict[str, Any]]:
        messages: list[dict[str, Any]] = [self.transcript._system_message()]
        status = self.status_message()
        if status is not None:
            messages.append(status)
        messages.extend(self.transcript.messages)
        return messages

    def view_length(self) -> int:
        """Serialized size of the model view, without dumping the history.

        Every list item is serialized independently and joined by ", ", so the
        view adds the status item's own size plus one separator to the
        transcript's cached total.
        """
        return self.transcript.serialized_length() + self.status_overhead()

    def status_overhead(self) -> int:
        status = self.status_message()
        if status is None:
            return 0
        return len(json.dumps(status, ensure_ascii=False)) + 2

    def minimum_floor(self) -> int:
        return self.transcript._base_chars + self.status_overhead()

    def diagnose(self, *, context_limit: int) -> str | None:
        ids = [event_id for event_id in self.transcript.event_ids if event_id]
        if len(ids) != len(set(ids)):
            return "duplicate_append"
        if context_limit < self.minimum_floor():
            return "budget_config"
        return None


async def _finish_before_cancelling(operation: Awaitable[Any]) -> Any:
    """Observe uncancellable disk work before releasing the actor's ownership."""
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
        if not task.cancelled():
            task.exception()
        raise cancellation
    return task.result()


class LLMActor:
    def __init__(
        self,
        *,
        bus_state: Callable[[], RuntimeState],
        bus_seq: Callable[[], int],
        inbox: Mailbox,
        backend: ModelBackend,
        emitter: Emitter,
        ui: Emitter,
        workspace: str,
        model: str,
        session_id: str,
        journal: Any | None = None,
        max_activations: int = 100,
        max_timeout: float = 120,
        default_timeout: float = 30,
        context_limit: int = 200_000,
        max_output_tokens: int | None = None,
        batch_limit: int = 32,
        runtime_facts: Callable[[], dict[str, Any]] | None = None,
        tool_catalog: ToolCatalog | None = None,
        system_prompt: str = SYSTEM_PROMPT,
        response_commit_hook: Callable[[Activation, ModelResponse], Awaitable[None]] | None = None,
    ) -> None:
        self._response_commit_hook = response_commit_hook
        self._bus_state = bus_state
        self._bus_seq = bus_seq
        self.inbox = inbox
        self.backend = backend
        self._emitter = emitter
        self._ui = ui
        self.workspace = workspace
        self.model = model
        self.session_id = session_id
        self._journal = journal
        self.max_activations = max_activations
        self.max_timeout = max_timeout
        self.default_timeout = min(default_timeout, max_timeout)
        self._tool_context = ToolExecutionContext(workspace, self.default_timeout, max_timeout, emitter)
        self.context_limit = context_limit
        self.max_output_tokens = max_output_tokens
        self.batch_limit = batch_limit
        self.transcript = Transcript(system_prompt=system_prompt)
        self.projector = ContextProjector(self.transcript, runtime_facts)
        self.compacting = False
        self._manual_compaction_done: asyncio.Event | None = None
        self.note: Callable[[str], None] | None = None
        self._last_request_chars: int | None = None
        self._last_provider_usage: dict[str, Any] | None = None
        from .tools import DefaultToolCatalog
        self.tool_catalog = tool_catalog or DefaultToolCatalog(workspace)
        self.tools = self.tool_catalog.schemas(workspace=workspace)
        self.activations: list[Activation] = []
        self._activation_count = 0
        self._activation_history_floor_seq = 0
        # Retain a bounded diagnostic window. Correlation indexes share the
        # same lifetime, while activation_count remains cumulative.
        self._activation_by_event: dict[str, Activation] = {}
        self._activation_by_id: dict[str, Activation] = {}
        # Set whenever an activation leaves the `running` state, so a host can
        # await that transition instead of polling the ledger.
        self._settled = asyncio.Event()
        # Committed activations whose exact request view is still in memory, in
        # settle order. Bounded so a long-lived runtime keeps the recent past
        # rather than every view it ever sent.
        self._recent_snapshots: deque[Activation] = deque()
        self._paused: Activation | None = None
        self._held: list[Event] = []
        self._stop = False
        self._between_user_calls = 0
        self.phase = "stopped"
        self.busy = False
        self._inflight: asyncio.Task[Any] | None = None
        self.after_tool: Callable[[int, ToolCall], None] | None = None
        # Accepted calls cannot be invoked again when their receipt commit fails.
        # Retain that receipt until retry has durably recorded it.
        self._pending_tool_receipts: dict[str, tuple[str, str | None, str, dict[str, Any]]] = {}
        self._stopped: asyncio.Event | None = None

    @property
    def activation_count(self) -> int:
        """Total activations created in this runtime, including evicted rows."""
        return self._activation_count

    @property
    def paused(self) -> Activation | None:
        return self._paused

    @property
    def held(self) -> list[Event]:
        return self._held

    def activation_for_event(self, event_id: str) -> Activation | None:
        """Return the recent activation that consumed this input, if retained.

        The lookup is constant time and shares the bounded activation-history
        window. Older correlation data remains in journal records.
        """
        return self._activation_by_event.get(event_id)

    def activation_by_id(self, activation_id: str) -> Activation | None:
        """Return a retained activation; evicted ids are no longer resident."""
        return self._activation_by_id.get(activation_id)

    @staticmethod
    def _event_id_sequence(event_id: str) -> int | None:
        if not event_id.startswith("evt_"):
            return None
        try:
            return int(event_id[4:])
        except ValueError:
            return None

    async def wait_for_activation(
        self,
        *,
        input_event_id: str | None = None,
        activation_id: str | None = None,
        timeout: float | None = None,
        after_version: int | None = None,
    ) -> Activation | None:
        """Await the activation for one input until it stops running.

        `None` means the caller would learn nothing by waiting longer: the
        timeout elapsed, no activation consumed that input, or the actor is
        paused in a way that only an explicit retry can clear. This waits on the
        actor's own state transition instead of polling, and the flag is cleared
        and re-checked before each wait so a settle that lands between the check
        and the wait is not lost. There is one waiter per runtime scope; two
        concurrent waiters on the same event are not supported.

        `after_version` skips settles the caller has already seen: after
        retrying a paused activation, pass its `settle_version` to wait for the
        retry's outcome instead of returning the same pause again.
        Evicted activation ids and input ids older than the retained history
        return `None` immediately.
        """
        if (input_event_id is None) == (activation_id is None):
            raise TypeError("pass exactly one of input_event_id or activation_id")
        deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)

        def state() -> tuple[bool, Activation | None]:
            """(parked, settled activation): parked means waiting cannot help."""
            found = (
                self._activation_by_event.get(input_event_id)
                if input_event_id is not None
                else self._activation_by_id.get(activation_id)
            )
            if found is None:
                if activation_id is not None:
                    return True, None
                event_seq = self._event_id_sequence(input_event_id or "")
                if (
                    event_seq is not None
                    and event_seq <= self._activation_history_floor_seq
                ):
                    return True, None
            if found is not None and found.status != "running":
                if after_version is not None and found.settle_version <= after_version:
                    return False, None
                return False, found
            paused = self._paused
            if paused is not None and paused.status == "paused":
                # A settled pause with our input already parked beside it cannot
                # consume that input: an in-flight retry is `running`, not
                # `paused`, so this only matches a pause that has finished.
                if paused.error_kind in _NON_RESUMABLE_PAUSE or any(
                    event.id == input_event_id for event in self._held
                ):
                    return True, None
            return False, None

        while True:
            parked, found = state()
            if found is not None:
                return found
            if parked:
                return None
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                return None
            self._settled.clear()
            parked, found = state()
            if found is not None:
                return found
            if parked:
                return None
            try:
                await asyncio.wait_for(self._settled.wait(), remaining)
            except asyncio.TimeoutError:
                return None

    def request_stop(self) -> None:
        self._stop = True
        inflight = self._inflight
        if inflight is not None and not inflight.done():
            inflight.cancel()

    async def compact_context(self) -> dict[str, Any]:
        """Summarize settled history while the actor is waiting for input."""
        if self._stop or self._bus_state() is not RuntimeState.RUNNING:
            return {"status": "skipped", "reason": "runtime_not_running"}
        if (
            self.phase != "waiting"
            or self.busy
            or self._paused is not None
            or self._held
            or self.inbox.size
            or self._manual_compaction_done is not None
        ):
            return {"status": "skipped", "reason": "busy"}
        done = self._manual_compaction_done = asyncio.Event()
        try:
            result = await self._maybe_compress(current_event_ids=set(), manual=True)
            return result or {"status": "skipped", "reason": "nothing_compactable"}
        except asyncio.CancelledError:
            caller = asyncio.current_task()
            if self._stop and caller is not None and not caller.cancelling():
                return {"status": "skipped", "reason": "runtime_not_running"}
            raise
        finally:
            self._manual_compaction_done = None
            done.set()

    async def wait_for_manual_compaction(self) -> None:
        done = self._manual_compaction_done
        if done is not None:
            await done.wait()

    async def run(self) -> None:
        self._stopped = asyncio.Event()
        try:
            while not self._stop:
                if self._paused is not None:
                    self.phase = "waiting"
                    batch = await self.inbox.take_batch(self.batch_limit)
                    self.phase = "working"
                    if not batch or self._stop:
                        break
                    if not self._resume_allowed(batch):
                        self._held.extend(batch)
                        # Parking input is a state change a waiter must see:
                        # without this wake it would sleep until its timeout.
                        self._settled.set()
                        continue
                    kinds = {event.type for event in batch}
                    for event in batch:
                        if event.type == "agent.retry":
                            self.inbox.mark_consumed(event)
                    remaining = [event for event in batch if event.type != "agent.retry"]
                    if self._paused.error_kind == "context" and "agent.retry" in kinds:
                        self._held.extend(remaining)
                        if _EXTERNAL_INPUT & kinds:
                            self._between_user_calls = 0
                            self._paused = None
                        else:
                            self._ui.call(
                                "agent.error",
                                {
                                    "kind": "context",
                                    "message": "Retry cannot reduce an oversized transcript; submit a new or shorter message. No provider request was sent.",
                                },
                            lane=Lane.DIAGNOSTIC
                            )
                        continue
                    if self._paused.error_kind in {"budget", "context"}:
                        self._between_user_calls = 0
                        self._paused = None
                        self._held.extend(remaining)
                        continue
                    if (
                        self._paused.error_kind == "response_invalid"
                        and bool({"user.message", "runtime.observation"} & kinds)
                    ):
                        # The provider answered with something unusable (empty
                        # content, no tool calls). Retrying the frozen snapshot
                        # is right for an operator-triggered retry, but not when
                        # the user has said something new: the held batch never
                        # gets projected, so every retry re-sends the old
                        # request and the conversation stops making progress
                        # while appearing to work. New external input is new
                        # information — drop the pause and let the held batch
                        # become a fresh activation that includes it.
                        if _EXTERNAL_INPUT & kinds:
                            self._between_user_calls = 0
                        self._paused = None
                        self._held.extend(remaining)
                        continue
                    self._held.extend(remaining)
                    await self._retry(self._paused)
                    continue
                if self._held:
                    pending = self._held
                    self._held = []
                    extra = self.inbox.drain_available(max(0, self.batch_limit - len(pending)))
                    combined = pending + extra
                    batch = combined[: self.batch_limit]
                    self._held = combined[self.batch_limit :]
                else:
                    self.phase = "waiting"
                    batch = await self.inbox.take_batch(self.batch_limit)
                    self.phase = "working"
                    if not batch:
                        break
                    if self._manual_compaction_done is not None:
                        # Keep the drained input counted against admission while
                        # the transcript is owned by the manual checkpoint.
                        self._held.extend(batch)
                        await self.wait_for_manual_compaction()
                        continue
                if self._stop or self._bus_state() is not RuntimeState.RUNNING:
                    break
                batch = await self._coalesce_handler_results(batch)
                await self._activate(batch)
        finally:
            self.phase = "stopped"
            self.busy = False
            if self._stopped is not None:
                self._stopped.set()

    async def wait_stopped(self) -> None:
        if self._stopped is None:
            return
        await self._stopped.wait()

    async def _coalesce_handler_results(self, batch: list[Event]) -> list[Event]:
        """Wait for the handler frames announced by each finished request.

        Older finished events have no count, so retain their bounded 25 ms grace.
        """
        finished = {
            event.reply_to: event
            for event in batch
            if event.type == "python.finished" and isinstance(event.reply_to, str)
        }
        if not finished:
            return batch
        expected: dict[str, int | None] = {}
        received: dict[str, set[str]] = {}

        def register_finished(events: list[Event]) -> None:
            for event in events:
                if event.type != "python.finished" or not isinstance(event.reply_to, str):
                    continue
                request_id = event.reply_to
                expected[request_id] = event.payload.get("expected_handler_count")
                received.setdefault(request_id, set())

        register_finished(batch)
        # Use the high-resolution clock, not loop.time(). On Windows before 3.13
        # loop.time() is GetTickCount64 with a 15.625 ms granularity, so a 25 ms
        # grace period is measured and, worse, quantised to one or two ticks; the
        # wait could end after ~16 ms. perf_counter() is QueryPerformanceCounter on
        # Windows and nanosecond-resolution on POSIX.
        deadline = time.perf_counter() + 0.025
        found: list[Event] = []

        def count_handlers(events: list[Event]) -> None:
            for event in events:
                if event.type == "agent.handler_fired":
                    trigger = event.payload.get("trigger")
                    request_id = trigger.get("request_id") if isinstance(trigger, dict) else None
                    if request_id in received:
                        handler_id = event.payload.get("handler_id")
                        # Host events always carry a handler ID. Use the event ID
                        # for malformed legacy producers so separate observations
                        # still count independently while duplicate identified
                        # results cannot satisfy the expected count twice.
                        received[request_id].add(
                            handler_id if isinstance(handler_id, str) else event.id
                        )

        count_handlers(batch)
        while True:
            all_counted_complete = all(
                count is None or len(received[request_id]) >= count
                for request_id, count in expected.items()
            )
            legacy_pending = any(count is None for count in expected.values())
            now = time.perf_counter()
            if all_counted_complete and (not legacy_pending or now >= deadline):
                break
            remaining = deadline - now
            if remaining <= 0:
                break
            try:
                extra = await asyncio.wait_for(
                    self.inbox.take_batch(self.batch_limit), remaining
                )
            except asyncio.TimeoutError:
                # asyncio schedules timers on the event loop clock, which is
                # quantised on the same platforms, so this timeout can fire
                # before the high-resolution deadline has actually passed.
                # Re-check the deadline rather than treating it as expiry.
                continue
            if not extra:
                break
            found.extend(extra)
            register_finished(extra)
            count_handlers(extra)
        return sorted([*batch, *found], key=lambda event: event.seq)

    def _resume_allowed(self, batch: list[Event]) -> bool:
        kinds = {event.type for event in batch}
        if self._paused is None:
            return False
        if "agent.retry" in kinds:
            return True
        if self._paused.error_kind in _NON_RESUMABLE_PAUSE:
            return False
        # A structured observation is equally "something new was said" for the
        # purpose of clearing a pause. An observer-driven bot may never submit
        # user.message, so requiring it here would strand the actor forever.
        return bool(_EXTERNAL_INPUT & kinds)

    async def _activate(self, batch: list[Event]) -> None:
        self.busy = True
        try:
            # Summarize the existing view first so this batch, and anything that
            # arrives while the summary is in flight, is consumed afterwards.
            pre_compaction = await self._maybe_compress(current_event_ids=set())
            activation = Activation(
                id=f"act_{uuid.uuid4().hex[:12]}",
                input_event_ids=tuple(event.id for event in batch),
                transcript_version=self.transcript.version,
                status="running",
                input_high_water_seq=max(event.seq for event in batch),
                started_at=time.time(),
            )
            self.activations.append(activation)
            self._activation_count += 1
            self._activation_by_id[activation.id] = activation
            for event_id in activation.input_event_ids:
                # Latest consumer wins: a retried activation keeps the ids, and
                # nothing else can claim an event this one already projected.
                self._activation_by_event[event_id] = activation
            self._prune_activation_history()
            version_before = self.transcript.version
            before_chars = self.transcript.serialized_length()
            event_metrics: list[dict[str, Any]] = []
            input_added_chars = 0
            for event in batch:
                projected = self.transcript.project(event)
                self.inbox.mark_consumed(event)
                added_chars = int(projected["added_chars"])
                input_added_chars += added_chars
                detail: dict[str, Any] = {
                    "id": event.id,
                    "type": event.type,
                    "projected": projected["projected"],
                    "duplicate": projected["duplicate"],
                    "added_chars": added_chars,
                }
                if event.type == "python.finished":
                    detail["effect_state"] = event.payload.get("effect_state")
                    detail["output_preview_chars"] = sum(
                        len(str(event.payload.get(stream) or ""))
                        for stream in ("stdout", "stderr")
                    )
                    detail["stdout_bytes"] = event.payload.get("stdout_bytes")
                    detail["stderr_bytes"] = event.payload.get("stderr_bytes")
                    detail["truncated"] = bool(event.payload.get("truncated"))
                event_metrics.append(detail)
            record_after = self.transcript.serialized_length()
            try:
                await self._durable_commit_activation(activation)
            except Exception as exc:
                activation.error_kind = "commit_interrupted"
                activation.error_message = f"durable transcript commit failed: {exc}"
                self._pause_inplace(activation)
                self._ui.call(
                    "agent.error",
                    {
                        "kind": "commit_interrupted",
                        "message": activation.error_message,
                        "activation_id": activation.id,
                    },
                lane=Lane.DIAGNOSTIC
                )
                self._journal_activation(activation)
                self._settle(activation)
                return
            if self._stop:
                return
            accounting_mismatch = record_after - before_chars != input_added_chars
            if (
                not accounting_mismatch
                and self.projector.view_length() > self.context_limit - SUMMARY_RESERVE
            ):
                post_compaction = await self._maybe_compress(
                    current_event_ids=set(activation.input_event_ids)
                )
            elif accounting_mismatch and self.projector.view_length() > self.context_limit:
                post_compaction = {
                    "status": "skipped",
                    "reason": "duplicate_append",
                    "source": "model",
                    "chars_recovered": 0,
                    "completed_tool_interactions": 0,
                    "plain_turns": 0,
                    "pending_tool_interactions_kept": 0,
                }
            else:
                post_compaction = None
            compaction = post_compaction if post_compaction is not None else pre_compaction
            view_chars = self.projector.view_length()
            activation.context_metrics = {
                "measurement": "serialized transcript JSON characters; not tokenizer tokens",
                "configured_limit_chars": self.context_limit,
                "transcript_chars_before": before_chars,
                "input_added_chars": input_added_chars,
                "transcript_chars_after_inputs": record_after,
                "previous_request_chars": self._last_request_chars,
                "growth_since_previous_request_chars": (
                    None
                    if self._last_request_chars is None
                    else view_chars - self._last_request_chars
                ),
                "tool_schema_chars": len(json.dumps(self.tools, ensure_ascii=False)),
                "input_events": event_metrics,
                "attempts": [],
                "attempt_count": 0,
                "attempts_evicted": 0,
                "compaction": compaction,
            }
            activation.transcript_version = self.transcript.version
            if self.transcript.version == version_before and compaction is None:
                self._journal_activation(activation)
                await self._finish(activation, "committed")
                return

            if compaction is not None:
                activation.context_metrics["transcript_chars_after_compaction"] = view_chars
            if view_chars > self.context_limit:
                recovered = int((compaction or {}).get("chars_recovered") or 0)
                reason = str((compaction or {}).get("reason") or (compaction or {}).get("status") or "")
                usage = self._latest_provider_usage()
                usage_text = (
                    json.dumps(usage, ensure_ascii=False, separators=(",", ":"))
                    if usage is not None
                    else "unavailable"
                )
                prefix = ""
                if reason == "budget_config":
                    prefix = (
                        "Configured context budget is below the fixed prompt and live runtime status, "
                        "so history was not compressed to hide that. "
                    )
                elif reason == "duplicate_append":
                    prefix = (
                        "Context growth did not match one append of this batch, "
                        "so history was not compressed to hide a duplicate append. "
                    )
                if reason == "summary_failed":
                    request_note = "The summary request failed and the original context was kept. The task request was not sent."
                else:
                    request_note = "No provider request was sent."
                message = (
                    f"{prefix}"
                    f"serialized transcript estimate {view_chars:,} chars exceeds configured "
                    f"limit {self.context_limit:,} chars; this activation added {input_added_chars:,} "
                    f"chars before compaction, which recovered {recovered:,}. "
                    f"{request_note} The estimate is JSON characters, not tokens, "
                    "and excludes tool-schema/provider framing. Latest provider-reported usage "
                    f"(provider-defined units): {usage_text}."
                )
                self._journal_activation(activation)
                await self._pause(activation, "context", message)
                return

            activation.context_metrics["request_transcript_chars"] = view_chars
            activation.transcript_version = self.transcript.version
            self._journal_activation(activation)
            # A batch carrying new external input is a fresh conversational
            # turn, so it resets the between-input activation budget. Without
            # this an observer-driven caller (structured observations instead
            # of user.message) would pause permanently after max_activations
            # and could never be woken by later input. Internal events such as
            # tool results and handler feedback still consume the budget.
            has_external_input = bool(_EXTERNAL_INPUT & {event.type for event in batch})
            if not has_external_input and self._between_user_calls >= self.max_activations:
                await self._pause(
                    activation,
                    "budget",
                    f"activation budget of {self.max_activations} reached between external inputs",
                )
                return
            if has_external_input:
                self._between_user_calls = 0
            activation.snapshot = self.projector.snapshot()
            self._between_user_calls += 1
            await self._complete_and_commit(activation)
        finally:
            self.busy = False

    async def _maybe_compress(
        self, *, current_event_ids: set[str], manual: bool = False
    ) -> dict[str, Any] | None:
        view = self.projector.view_length()
        if not manual and view <= self.context_limit - SUMMARY_RESERVE:
            return None
        diagnosis = self.projector.diagnose(context_limit=self.context_limit)
        if diagnosis:
            return {
                "status": "skipped",
                "reason": diagnosis,
                "source": "model",
                "chars_before": view,
                "chars_after": view,
                "chars_recovered": 0,
                "completed_tool_interactions": 0,
                "plain_turns": 0,
                "pending_tool_interactions_kept": 0,
            }
        overhead = self.projector.status_overhead()
        floor = len(json.dumps([self.transcript._system_message()], ensure_ascii=False))
        target = self.context_limit - overhead - SUMMARY_RESERVE
        if target < floor:
            return {
                "status": "skipped",
                "reason": "budget_config",
                "source": "model",
                "chars_before": view,
                "chars_after": view,
                "chars_recovered": 0,
                "completed_tool_interactions": 0,
                "plain_turns": 0,
                "pending_tool_interactions_kept": 0,
            }
        if manual:
            record = view - overhead
            history = record - floor
            if history < 2 * SUMMARY_RESERVE:
                return None
            # Target roughly one third of the history, with room for the summary.
            target = min(target, max(floor, record - max(SUMMARY_RESERVE, history // 3)))
        plan = self.transcript.plan_compaction(current_event_ids=current_event_ids, limit=target)
        if not plan["remove_indices"] and view > self.context_limit:
            plan = self.transcript.plan_compaction(
                current_event_ids=current_event_ids,
                limit=max(floor, self.context_limit - overhead),
            )
        if manual and self.transcript._index_cost(plan["remove_indices"]) <= SUMMARY_RESERVE:
            return None
        if not plan["remove_indices"]:
            if view > self.context_limit:
                return {
                    "status": "skipped",
                    "reason": "nothing_compactable",
                    "source": "model",
                    "chars_before": view,
                    "chars_after": view,
                    "chars_recovered": 0,
                    "completed_tool_interactions": 0,
                    "plain_turns": 0,
                    "pending_tool_interactions_kept": plan.get("pending_tool_interactions_kept", 0),
                }
            return None
        self.compacting = True
        self._note(f"context  compressing  {view:,}/{self.context_limit:,}")
        try:
            text = await self._request_summary(plan["summary_input"])
            return await self._apply_summary(plan, text, view, manual=manual)
        finally:
            self.compacting = False

    async def _apply_summary(
        self, plan: dict[str, Any], text: str | None, view: int, *, manual: bool
    ) -> dict[str, Any]:
        if manual and self._stop:
            return {"status": "skipped", "reason": "runtime_not_running"}
        after_view = self.projector.view_length()
        if not text:
            self._note(f"context  kept original  {after_view:,}/{self.context_limit:,}")
            return {
                "status": "kept_original",
                "reason": "summary_failed",
                "source": "model",
                "chars_before": view,
                "chars_after": after_view,
                "chars_recovered": 0,
                "completed_tool_interactions": 0,
                "plain_turns": 0,
                "pending_tool_interactions_kept": plan.get("pending_tool_interactions_kept", 0),
            }
        if manual:
            applied = await _finish_before_cancelling(self._checkpoint_summary(plan, text))
            if applied["status"] == "kept_original":
                applied.setdefault("reason", "summary_did_not_shrink_context")
        else:
            applied = self.transcript.apply_model_summary(plan, text)
        after_view = self.projector.view_length()
        if applied["status"] == "applied":
            self._note(
                f"context  {after_view:,}/{self.context_limit:,}  recovered {applied['chars_recovered']:,}"
            )
        else:
            self._note(f"context  kept original  {after_view:,}/{self.context_limit:,}")
        return applied

    async def _checkpoint_summary(self, plan: dict[str, Any], text: str) -> dict[str, Any]:
        if self._stop:
            return {"status": "skipped", "reason": "runtime_not_running"}
        journal = self._journal
        if journal is None:
            return {"status": "skipped", "reason": "journal_unavailable"}

        # Summary application replaces the active arrays. Stage the bounded
        # archive and seen order separately so a failed commit changes nothing.
        staged = copy(self.transcript)
        staged.archive = staged.archive.copy()
        staged._archive_sizes = staged._archive_sizes.copy()
        staged._seen_order = staged._seen_order.copy()
        applied = staged.apply_model_summary(plan, text)
        if applied["status"] != "applied":
            return applied
        try:
            await asyncio.to_thread(
                journal.commit_activation_snapshot,
                session_id=self.session_id,
                activation_id=f"ctx_{uuid.uuid4().hex[:12]}",
                status="context_compacted",
                input_event_ids=[],
                transcript_version=staged.version,
                context={"compaction": applied},
                error=None,
                transcript_messages=staged.messages,
                transcript_event_ids=staged.event_ids,
                transcript_event_types=staged.event_types,
            )
        except Exception:
            return {"status": "kept_original", "reason": "persistence_failed"}
        self.transcript = self.projector.transcript = staged
        return applied

    async def _request_summary(self, summary_input: list[dict[str, Any]]) -> str | None:
        request = ModelRequest(
            messages=[
                {"role": "system", "content": SUMMARY_INSTRUCTION},
                {"role": "user", "content": json.dumps(summary_input, ensure_ascii=False)},
            ],
            tools=[],
            activation_id=f"sum_{uuid.uuid4().hex[:12]}",
            model=self.model,
            purpose="context_summary",
        )
        self._inflight = asyncio.create_task(self.backend.complete(request))
        try:
            response = await self._inflight
        except asyncio.CancelledError:
            raise
        except Exception:
            return None
        finally:
            self._inflight = None
        if (
            not isinstance(response, ModelResponse)
            or response.tool_calls
            or not isinstance(response.content, str)
        ):
            return None
        text = response.content.strip()
        if not text or len(text) > SUMMARY_RESERVE:
            return None
        return text

    def _note(self, text: str) -> None:
        note = self.note
        if note is not None:
            note(text)

    async def _retry(self, activation: Activation) -> None:
        if self._stop:
            return
        self.busy = True
        try:
            if activation.error_kind == "response_commit_failed" and activation.response is not None:
                activation.status = "running"
                await self._commit_response(activation, activation.response)
                return
            if activation.error_kind == "commit_interrupted" and activation.response is not None:
                activation.status = "running"
                await self._deliver_tools(activation, activation.response)
                if activation.status == "running" and not self._stop:
                    await self._finish(activation, "committed")
                return
            if activation.error_kind == "commit_interrupted":
                activation.status = "running"
                try:
                    await self._durable_commit_activation(activation)
                except Exception as exc:
                    activation.error_kind = "commit_interrupted"
                    activation.error_message = f"durable transcript commit failed: {exc}"
                    self._pause_inplace(activation)
                    self._journal_activation(activation)
                    self._settle(activation)
                    return
                if self._stop:
                    return
            if activation.error_kind == "budget":
                self._between_user_calls = max(0, self.max_activations - 1)
            self._between_user_calls += 1
            await self._complete_and_commit(activation)
        finally:
            self.busy = False

    async def _complete_and_commit(self, activation: Activation) -> None:
        if self._stop:
            return
        activation.status = "running"
        snapshot_missing = activation.snapshot is None
        if snapshot_missing:
            activation.snapshot = self.projector.snapshot()
        request = ModelRequest(
            messages=activation.snapshot,
            tools=self.tools,
            activation_id=activation.id,
            model=self.model,
            max_output_tokens=self.max_output_tokens,
        )
        request_chars = (
            activation.context_metrics.get("request_transcript_chars")
            if not snapshot_missing
            else None
        )
        if not isinstance(request_chars, int) or isinstance(request_chars, bool):
            request_chars = len(json.dumps(request.messages, ensure_ascii=False))
        tools_chars = activation.context_metrics.get("tool_schema_chars")
        if not isinstance(tools_chars, int) or isinstance(tools_chars, bool):
            tools_chars = len(json.dumps(request.tools, ensure_ascii=False))
        attempts = activation.context_metrics.setdefault("attempts", [])
        attempt_count = activation.context_metrics.get("attempt_count")
        if not isinstance(attempt_count, int) or isinstance(attempt_count, bool):
            attempt_count = len(attempts)
        attempt_count += 1
        activation.context_metrics["attempt_count"] = attempt_count
        attempt: dict[str, Any] = {
            "number": attempt_count,
            "transcript_chars": request_chars,
            "tool_schema_chars": tools_chars,
            "configured_limit_chars": self.context_limit,
            "started_at": time.time(),
            "status": "running",
        }
        attempts.append(attempt)
        if len(attempts) > REQUEST_ATTEMPT_RETENTION:
            evicted = len(attempts) - REQUEST_ATTEMPT_RETENTION
            del attempts[:evicted]
            attempts_evicted = activation.context_metrics.get("attempts_evicted", 0)
            if not isinstance(attempts_evicted, int) or isinstance(attempts_evicted, bool):
                attempts_evicted = 0
            activation.context_metrics["attempts_evicted"] = attempts_evicted + evicted
        activation.context_metrics["request_transcript_chars"] = request_chars
        activation.context_metrics["tool_schema_chars"] = tools_chars
        self._last_request_chars = request_chars
        self._journal_activation(activation)
        attempt_started = time.monotonic()

        def finish_attempt(
            status: str,
            *,
            response: ModelResponse | None = None,
            error: str | None = None,
        ) -> None:
            attempt["status"] = status
            attempt["duration_ms"] = max(0, int((time.monotonic() - attempt_started) * 1000))
            if response is not None:
                attempt["model"] = response.model or self.model
                attempt["usage"] = response.usage
                activation.context_metrics["provider_usage"] = response.usage
                activation.context_metrics["provider_model"] = response.model or self.model
                if isinstance(response.usage, dict):
                    self._last_provider_usage = response.usage
            if error:
                attempt["error"] = error[:REQUEST_ATTEMPT_ERROR_MAX_CHARS]
                if len(error) > REQUEST_ATTEMPT_ERROR_MAX_CHARS:
                    attempt["error_truncated"] = True

        self._inflight = asyncio.create_task(self.backend.complete(request))
        try:
            response = await self._inflight
        except asyncio.CancelledError:
            finish_attempt("cancelled")
            if self._stop:
                activation.error_kind = "shutdown"
                await self._finish(activation, "failed")
                return
            raise
        except ProviderFailure as exc:
            finish_attempt(exc.kind, error=exc.message)
            await self._pause(activation, exc.kind, exc.message)
            return
        except Exception as exc:
            message = f"provider response unknown: {exc}"
            finish_attempt("response_unknown", error=message)
            await self._pause(activation, "response_unknown", message)
            return
        finally:
            self._inflight = None
        if not isinstance(response, ModelResponse):
            finish_attempt("response_invalid", error="backend returned a non-response")
            await self._pause(activation, "response_invalid", "backend returned a non-response")
            return
        finish_attempt("response_received", response=response)
        # A backend can return a well-typed ModelResponse with wrongly-typed
        # fields. `_validate` reads `response.content`, so a non-string there
        # used to raise AttributeError inside the actor's own task: the task
        # died, `status()` said "stopped", no pause reason was recorded, and the
        # application could only report a timeout. One malformed response must
        # stop *this activation* with a visible reason, not the whole actor.
        malformed = self._malformed(response)
        if malformed:
            finish_attempt("response_invalid", error=malformed)
            await self._pause(activation, "response_invalid", malformed)
            return
        problems = self._validate(response)
        if problems:
            if problems == ["empty"]:
                await self._pause(activation, "response_invalid", "model response was empty")
                return
            await self._reject_all(activation, response, problems)
            return
        activation.response = response
        await self._commit_response(activation, response)

    async def _commit_response(self, activation: Activation, response: ModelResponse) -> None:
        if self._response_commit_hook is not None:
            try:
                await self._response_commit_hook(activation, response)
            except Exception as exc:
                await self._pause(activation, "response_commit_failed", f"response commit hook failed: {exc}")
                return
        if not activation.response_recorded:
            self.transcript.add_assistant(response)
            activation.response_recorded = True
            if response.content and response.content.strip():
                self._ui.call(
                    "assistant.message",
                    {"text": response.content, "activation_id": activation.id},
                )
        await self._deliver_tools(activation, response)
        if activation.status == "running" and not self._stop:
            await self._finish(activation, "committed")

    @staticmethod
    def _malformed(response: ModelResponse) -> str | None:
        """Describe the first field with a type that cannot be used, if any."""
        content = response.content
        if content is not None and not isinstance(content, str):
            return f"response content must be a string, got {type(content).__name__}"
        if not isinstance(response.tool_calls, list):
            return "response tool_calls must be a list"
        for call in response.tool_calls:
            if not isinstance(getattr(call, "id", None), str):
                return "tool call id must be a string"
            if not isinstance(getattr(call, "name", None), str):
                return "tool call name must be a string"
            arguments = getattr(call, "arguments", None)
            if arguments is not None and not isinstance(arguments, dict):
                return "tool call arguments must be an object"
        return None

    def _validate(self, response: ModelResponse) -> list[str]:
        if not response.tool_calls and not (response.content and response.content.strip()):
            return ["empty"]
        errors: list[str] = []
        seen: set[str] = set()
        for call in response.tool_calls:
            if call.invalid:
                errors.append(f"{call.id}:{call.invalid}")
                continue
            if not call.id or call.id in seen:
                errors.append(f"{call.id}:invalid_payload")
                continue
            seen.add(call.id)
            tool = self.tool_catalog.get(call.name)
            if tool is None:
                errors.append(f"{call.id}:unknown_tool")
                continue
            reason = tool.validate(call.arguments or {}, max_timeout=self.max_timeout)
            if reason:
                errors.append(f"{call.id}:{reason}")
        return errors

    async def _reject_all(self, activation: Activation, response: ModelResponse, problems: list[str]) -> None:
        if not activation.response_recorded:
            self.transcript.add_assistant(response)
            activation.response_recorded = True
        reasons = {item.split(":", 1)[0]: item.split(":", 1)[-1] for item in problems}
        rejections = []
        for call in response.tool_calls:
            if activation.tool_calls.get(call.id) in {"accepted", "rejected"}:
                continue
            reason = reasons.get(call.id, "invalid_payload")
            receipt = {"status": "rejected", "reason": "invalid_payload", "executed": False, "detail": reason}
            self.transcript.add_tool(call.id, receipt)
            activation.tool_calls[call.id] = "rejected"
            rejections.append({"tool_call_id": call.id, "reason": reason})
            self._journal_tool(activation, call.id, None, "rejected", reason)
        self._emit_feedback(activation, rejections or [{"tool_call_id": "", "reason": "invalid_payload"}])
        await self._finish(activation, "committed")

    async def _deliver_tools(self, activation: Activation, response: ModelResponse) -> None:
        rejections: list[dict[str, str]] = []
        for index, call in enumerate(response.tool_calls):
            if self._stop:
                return
            state = activation.tool_calls.get(call.id)
            pending = self._pending_tool_receipts.get(activation.id)
            if state in {"accepted", "rejected"} and (pending is None or pending[0] != call.id):
                continue
            try:
                if pending is not None and pending[0] == call.id:
                    _, execution_id, status, receipt = pending
                else:
                    activation.tool_calls[call.id] = "pending"
                    receipt, status = await self._deliver_one(activation, call)
                    self.transcript.add_tool(call.id, receipt)
                    activation.tool_calls[call.id] = status
                    execution_id = receipt.get("execution_id") if status == "accepted" else None
                    execution_id = execution_id if isinstance(execution_id, str) else None
                reason = receipt.get("reason") if status == "rejected" else None
                try:
                    receipt = await self._durable_commit_tool_receipt(activation, call.id, execution_id, status, receipt)
                except Exception as exc:
                    activation.error_kind = "commit_interrupted"
                    activation.error_message = f"commit interrupted: {exc}"
                    self._pause_inplace(activation)
                    self._ui.call(
                        "agent.error",
                        {
                            "kind": "commit_interrupted",
                            "message": activation.error_message,
                            "activation_id": activation.id,
                        },
                    lane=Lane.DIAGNOSTIC
                    )
                    self._settle(activation)
                    return
                self._pending_tool_receipts.pop(activation.id, None)
                self._journal_tool(
                    activation,
                    call.id,
                    execution_id if isinstance(execution_id, str) else None,
                    status,
                    reason if isinstance(reason, str) else None,
                )
                if status == "rejected":
                    rejections.append(
                        {"tool_call_id": call.id, "reason": str(receipt.get("reason") or "rejected")}
                    )
                if self.after_tool is not None:
                    self.after_tool(index, call)
            except Exception as exc:
                activation.error_kind = "commit_interrupted"
                activation.error_message = f"commit interrupted: {exc}"
                self._pause_inplace(activation)
                self._settle(activation)
                return
        if rejections and not activation.feedback_sent:
            self._emit_feedback(activation, rejections)

    async def _deliver_one(self, activation: Activation, call: ToolCall) -> tuple[dict[str, Any], str]:
        tool = self.tool_catalog.get(call.name)
        if tool is None:
            return {"status": "rejected", "reason": "unknown_tool", "executed": False}, "rejected"
        return await tool.invoke(call.arguments or {}, context=self._tool_context, activation=activation, call=call)

    def _emit_feedback(self, activation: Activation, rejections: list[dict[str, str]]) -> None:
        delivery = self._emitter.call(
            "agent.feedback",
            {"activation_id": activation.id, "rejections": rejections},
            lane=Lane.FEEDBACK,
            lane_key=activation.id,
        )
        activation.feedback_sent = delivery.accepted
        if not delivery.accepted:
            self._ui.call(
                "agent.error",
                {
                    "kind": "feedback_undelivered",
                    "message": f"correction feedback for {activation.id} was not delivered: {delivery.reason}",
                },
            lane=Lane.DIAGNOSTIC
            )

    async def _pause(self, activation: Activation, kind: str, message: str) -> None:
        activation.error_kind = kind
        activation.error_message = message
        await _finish_before_cancelling(self._pause_after_commit(activation))

    async def _pause_after_commit(self, activation: Activation) -> None:
        paused = replace(activation, status="paused")
        try:
            await self._durable_commit_activation(paused)
        except Exception as exc:
            self._ui.call(
                "agent.error",
                {
                    "kind": "commit_interrupted",
                    "message": f"durable activation commit failed: {exc}",
                    "activation_id": activation.id,
                },
            lane=Lane.DIAGNOSTIC
            )
        activation.transcript_version = paused.transcript_version
        self._pause_inplace(activation)
        self._journal_activation(activation)
        self._settle(activation)

    def _pause_inplace(self, activation: Activation) -> None:
        activation.status = "paused"
        self._paused = activation
        kind = activation.error_kind or "paused"
        message = activation.error_message or kind
        hint = _PAUSE_HINTS.get(kind)
        if hint:
            base = message.rstrip()
            if base and base[-1] not in ".!?":
                base += "."
            message = f"{base} {hint}" if base else hint
        self._ui.call("agent.error", {"kind": kind, "message": message, "activation_id": activation.id}, lane=Lane.DIAGNOSTIC)

    def _settle(self, activation: Activation) -> None:
        """Publish that one activation is no longer running.

        Two audiences, one fact: `wait_for_activation` is woken by the flag and
        listeners get `agent.activation_finished` in the trace and journal.
        A successful durable final commit precedes either audience seeing it;
        commit failures settle as an explicit pause instead.
        """
        if activation.ended_at is None:
            activation.ended_at = time.time()
        activation.settle_version += 1
        self._settled.set()
        self._emitter.call(
            "agent.activation_finished",
            {
                "activation_id": activation.id,
                "input_event_ids": list(activation.input_event_ids),
                "status": activation.status,
                "error_kind": activation.error_kind,
                "ended_at": activation.ended_at,
                "settle_version": activation.settle_version,
            },
            lane=Lane.DIAGNOSTIC,
        )
        self._retain_recent_diagnostics(activation)

    def _retain_recent_diagnostics(self, activation: Activation) -> None:
        """Keep the recent per-activation diagnostics, not every one ever made.

        `snapshot` is the message list a request actually carried and
        `input_events` is its per-event projection record: together the bulk of
        what an activation holds, and both grow with the conversation. Only the
        recent past stays in memory; each activation also has a durable row in
        the journal, so an older view is inspectable from disk rather than
        resident forever.

        A paused activation is never pruned: a retry replays that exact snapshot
        instead of rebuilding it from a transcript that has moved on.
        """
        if activation.status != "committed":
            return
        self._recent_snapshots.append(activation)
        while len(self._recent_snapshots) > ACTIVATION_SNAPSHOT_RETENTION:
            retired = self._recent_snapshots.popleft()
            if retired.status == "committed":
                retired.snapshot = None
                retired.context_metrics.pop("input_events", None)

    def _prune_activation_history(self) -> None:
        excess = len(self.activations) - ACTIVATION_LEDGER_RETENTION
        if excess <= 0:
            return
        retire_count = max(_ACTIVATION_LEDGER_PRUNE_BATCH, excess)
        retired: list[Activation] = []
        for activation in self.activations:
            if activation is self._paused or activation.status == "running":
                continue
            retired.append(activation)
            if len(retired) == retire_count:
                break
        if not retired:
            return

        retired_ids = {activation.id for activation in retired}
        self.activations[:] = [
            activation
            for activation in self.activations
            if activation.id not in retired_ids
        ]
        for activation in retired:
            self._activation_history_floor_seq = max(
                self._activation_history_floor_seq,
                activation.input_high_water_seq,
            )
            if self._activation_by_id.get(activation.id) is activation:
                self._activation_by_id.pop(activation.id, None)
            for event_id in activation.input_event_ids:
                if self._activation_by_event.get(event_id) is activation:
                    self._activation_by_event.pop(event_id, None)
            # A retired pause is no longer retryable; a committed view also
            # lives durably in the journal.
            activation.snapshot = None
            activation.context_metrics.pop("input_events", None)


    async def _finish(self, activation: Activation, status: str) -> None:
        # Cancellation must not strand a durable final row without publishing
        # its matching in-memory settlement.
        await _finish_before_cancelling(self._finish_after_commit(activation, status))

    async def _finish_after_commit(self, activation: Activation, status: str) -> None:
        finished = replace(activation, status=status, ended_at=time.time())
        if status == "committed":
            finished.error_kind = None
            finished.error_message = None
        if activation.context_metrics:
            after_commit = self.transcript.serialized_length()
            activation.context_metrics["transcript_chars_after_commit"] = after_commit
            request_chars = activation.context_metrics.get("request_transcript_chars")
            if isinstance(request_chars, int):
                activation.context_metrics["response_and_receipt_added_chars"] = (
                    after_commit - request_chars
                )
        try:
            await self._durable_commit_activation(finished)
        except Exception as exc:
            activation.error_kind = "commit_interrupted"
            activation.error_message = f"durable activation commit failed: {exc}"
            self._pause_inplace(activation)
            self._ui.call(
                "agent.error",
                {
                    "kind": "commit_interrupted",
                    "message": activation.error_message,
                    "activation_id": activation.id,
                },
            lane=Lane.DIAGNOSTIC
            )
            self._journal_activation(activation)
            self._settle(activation)
            return
        activation.status = finished.status
        activation.error_kind = finished.error_kind
        activation.error_message = finished.error_message
        activation.ended_at = finished.ended_at
        activation.transcript_version = finished.transcript_version
        if self._paused is activation:
            self._paused = None
        self._journal_activation(activation)
        self._settle(activation)

    async def _durable_commit_activation(self, activation: Activation) -> None:
        """Commit a detached activation and transcript off the owning loop.

        Raises on any SQLite failure so callers must fail explicitly instead of
        silently marking committed. Read-only inspection material only; never
        fed back into any mailbox or worker namespace.
        """
        journal = self._journal
        if journal is None:
            return
        activation.transcript_version = self.transcript.version
        error: dict[str, Any] | None = None
        if activation.error_kind:
            error = {"kind": activation.error_kind, "message": activation.error_message}
        await _finish_before_cancelling(asyncio.to_thread(
            journal.commit_activation_snapshot,
            session_id=self.session_id,
            activation_id=activation.id,
            status=activation.status,
            input_event_ids=list(activation.input_event_ids),
            transcript_version=activation.transcript_version,
            context=deepcopy(activation.context_metrics),
            error=error,
            transcript_messages=deepcopy(self.transcript.messages),
            transcript_event_ids=list(self.transcript.event_ids),
            transcript_event_types=list(self.transcript.event_types),
        ))

    async def _durable_commit_tool_receipt(
        self,
        activation: Activation,
        tool_call_id: str,
        execution_id: str | None,
        status: str,
        receipt: dict[str, Any],
    ) -> dict[str, Any]:
        journal = self._journal
        if journal is None:
            return receipt
        activation_id = activation.id
        pending = self._pending_tool_receipts.get(activation_id)
        if pending is None:
            pending = (tool_call_id, execution_id, status, deepcopy(receipt))
            self._pending_tool_receipts[activation_id] = pending
        tool_call_id, execution_id, status, receipt = pending
        await _finish_before_cancelling(asyncio.to_thread(
            journal.commit_tool_receipt,
            session_id=self.session_id,
            activation_id=activation_id,
            tool_call_id=tool_call_id,
            execution_id=execution_id,
            status=status,
            receipt=receipt,
        ))
        return receipt

    def _journal_activation(self, activation: Activation) -> None:
        journal = self._journal
        if journal is None:
            return
        error = None
        if activation.error_kind:
            error = {"kind": activation.error_kind, "message": activation.error_message}
        journal.activation(
            {
                "id": activation.id,
                "session_id": self.session_id,
                "input_event_ids": list(activation.input_event_ids),
                "transcript_version": activation.transcript_version,
                "status": activation.status,
                "started_at": activation.started_at,
                "ended_at": activation.ended_at,
                "model": self.model or "scripted",
                "usage": activation.context_metrics.get("provider_usage"),
                "context": activation.context_metrics,
                "error": error,
            }
        )

    def _latest_provider_usage(self) -> dict[str, Any] | None:
        return self._last_provider_usage


    def _journal_tool(
        self,
        activation: Activation,
        tool_call_id: str,
        execution_id: str | None,
        status: str,
        reason: str | None,
    ) -> None:
        journal = self._journal
        if journal is None:
            return
        journal.tool_call(
            {
                "session_id": self.session_id,
                "activation_id": activation.id,
                "tool_call_id": tool_call_id,
                "execution_id": execution_id,
                "status": status,
                "reason": reason,
            }
        )
