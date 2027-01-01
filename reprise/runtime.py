"""Async-first sequential workflow runtime."""

import asyncio
import hashlib
import json
import math
from collections.abc import Awaitable, Callable
from typing import Any

from .storage import (
    ConcurrentExecutionError,
    InMemoryStore,
    RecordState,
    ReplayMismatchError,
)


class InvalidJSONError(ValueError):
    """An input or result is outside the supported JSON-native types."""


class StepExecutionError(RuntimeError):
    """A step call is nested or made from a different task."""


def _validate_json(value: Any, ancestors: set[int]) -> None:
    if value is None or type(value) in (str, bool, int):
        return
    if type(value) is float:
        if not math.isfinite(value):
            raise InvalidJSONError("non-finite floats are not supported")
        return
    if type(value) not in (list, dict):
        raise InvalidJSONError(f"unsupported JSON type: {type(value).__name__}")
    identity = id(value)
    if identity in ancestors:
        raise InvalidJSONError("cyclic JSON value")
    ancestors.add(identity)
    try:
        if type(value) is list:
            for item in value:
                _validate_json(item, ancestors)
        else:
            for key, item in value.items():
                if type(key) is not str:
                    raise InvalidJSONError("JSON object keys must be strings")
                _validate_json(item, ancestors)
    finally:
        ancestors.remove(identity)


def _encode_json(value: Any) -> bytes:
    try:
        _validate_json(value, set())
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode("utf-8")
    except (UnicodeError, RecursionError, ValueError) as exc:
        raise InvalidJSONError("value cannot be encoded as strict UTF-8 JSON") from exc


def _decode_json(data: bytes) -> Any:
    return json.loads(data)


def _fingerprint(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _nonempty_name(value: str, kind: str) -> None:
    if type(value) is not str or not value:
        raise ValueError(f"{kind} must be a nonempty string")


class ExecutionContext:
    """Provides durable sequential steps to one workflow attempt."""

    def __init__(self, store: InMemoryStore, run_id: str, owner: asyncio.Task[Any]):
        self._store = store
        self._run_id = run_id
        self._owner = owner
        self._ordinal = 0
        self._inside_step = False

    @property
    def run_id(self) -> str:
        return self._run_id

    @property
    def consumed_invocations(self) -> int:
        return self._ordinal

    async def step(
        self, name: str, business_input: Any, body: Callable[[], Awaitable[Any]]
    ) -> Any:
        if asyncio.current_task() is not self._owner:
            raise StepExecutionError("step calls must remain in the workflow task")
        if self._inside_step:
            raise StepExecutionError("nested step calls are not supported")
        _nonempty_name(name, "step name")
        input_bytes = _encode_json(business_input)
        ordinal = self._ordinal
        record = self._store.prepare_invocation(
            self.run_id, ordinal, name, input_bytes, _fingerprint(input_bytes)
        )
        self._ordinal += 1
        if record.state is RecordState.COMPLETED:
            return _decode_json(record.result_bytes)
        self._inside_step = True
        try:
            result = await body()
            result_bytes = _encode_json(result)
            self._store.complete_invocation(self.run_id, ordinal, result_bytes)
            return _decode_json(result_bytes)
        finally:
            self._inside_step = False


class Runtime:
    def __init__(self, store: InMemoryStore):
        self._store = store

    async def run(
        self,
        run_id: str,
        workflow_name: str,
        workflow: Callable[[ExecutionContext, Any], Awaitable[Any]],
        business_input: Any,
    ) -> Any:
        _nonempty_name(run_id, "run ID")
        _nonempty_name(workflow_name, "workflow name")
        input_bytes = _encode_json(business_input)
        self._store.acquire(run_id)
        try:
            record = self._store.prepare_run(
                run_id, workflow_name, input_bytes, _fingerprint(input_bytes)
            )
            if record.state is RecordState.COMPLETED:
                return _decode_json(record.result_bytes)
            owner = asyncio.current_task()
            if owner is None:
                raise RuntimeError("workflow execution requires an asyncio task")
            context = ExecutionContext(self._store, run_id, owner)
            result = await workflow(context, _decode_json(input_bytes))
            if context.consumed_invocations != self._store.invocation_count(run_id):
                raise ReplayMismatchError("workflow returned before consuming recorded steps")
            result_bytes = _encode_json(result)
            self._store.complete_run(run_id, result_bytes)
            return _decode_json(result_bytes)
        finally:
            self._store.release(run_id)
