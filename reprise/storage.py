"""Process-local records for sequential workflow execution."""

from dataclasses import dataclass, replace
from enum import Enum


class RecordState(Enum):
    INCOMPLETE = "incomplete"
    COMPLETED = "completed"


class ReplayMismatchError(Exception):
    """A recovery attempt does not match its recorded run or step."""


class ConcurrentExecutionError(Exception):
    """The run ID is already executing in this store."""


@dataclass(frozen=True)
class WorkflowRunRecord:
    run_id: str
    workflow_name: str
    input_bytes: bytes
    input_sha256: str
    state: RecordState = RecordState.INCOMPLETE
    result_bytes: bytes | None = None


@dataclass(frozen=True)
class InvocationRecord:
    run_id: str
    ordinal: int
    name: str
    input_bytes: bytes
    input_sha256: str
    state: RecordState = RecordState.INCOMPLETE
    result_bytes: bytes | None = None


class InMemoryStore:
    """Keeps simulated durable state across Runtime instances in one process."""

    def __init__(self) -> None:
        self._runs: dict[str, WorkflowRunRecord] = {}
        self._invocations: dict[str, list[InvocationRecord]] = {}
        self._executing: set[str] = set()

    def acquire(self, run_id: str) -> None:
        if run_id in self._executing:
            raise ConcurrentExecutionError(f"run {run_id!r} is already executing")
        self._executing.add(run_id)

    def release(self, run_id: str) -> None:
        self._executing.remove(run_id)

    def get_run(self, run_id: str) -> WorkflowRunRecord | None:
        return self._runs.get(run_id)

    def get_invocation(self, run_id: str, ordinal: int) -> InvocationRecord | None:
        records = self._invocations.get(run_id, [])
        return records[ordinal] if 0 <= ordinal < len(records) else None

    def invocation_count(self, run_id: str) -> int:
        return len(self._invocations.get(run_id, []))

    def prepare_run(
        self, run_id: str, workflow_name: str, input_bytes: bytes, input_sha256: str
    ) -> WorkflowRunRecord:
        record = self._runs.get(run_id)
        if record is None:
            record = WorkflowRunRecord(run_id, workflow_name, input_bytes, input_sha256)
            self._runs[run_id] = record
            self._invocations[run_id] = []
        elif record.workflow_name != workflow_name or record.input_bytes != input_bytes:
            raise ReplayMismatchError(f"workflow identity differs for run {run_id!r}")
        return record

    def prepare_invocation(
        self, run_id: str, ordinal: int, name: str, input_bytes: bytes, input_sha256: str
    ) -> InvocationRecord:
        run = self._runs[run_id]
        if run.state is RecordState.COMPLETED:
            raise ReplayMismatchError(f"run {run_id!r} is already completed")
        records = self._invocations[run_id]
        if ordinal < len(records):
            record = records[ordinal]
            if record.name != name or record.input_bytes != input_bytes:
                raise ReplayMismatchError(f"step identity differs at ordinal {ordinal}")
            return record
        if ordinal != len(records):
            raise ReplayMismatchError(f"nonsequential ordinal {ordinal}")
        record = InvocationRecord(run_id, ordinal, name, input_bytes, input_sha256)
        records.append(record)
        return record

    def complete_invocation(self, run_id: str, ordinal: int, result_bytes: bytes) -> None:
        record = self._invocations[run_id][ordinal]
        if record.state is RecordState.COMPLETED:
            raise ReplayMismatchError(f"step {ordinal} is already completed")
        self._invocations[run_id][ordinal] = replace(
            record, state=RecordState.COMPLETED, result_bytes=result_bytes
        )

    def complete_run(self, run_id: str, result_bytes: bytes) -> None:
        record = self._runs[run_id]
        if record.state is RecordState.COMPLETED:
            raise ReplayMismatchError(f"run {run_id!r} is already completed")
        self._runs[run_id] = replace(
            record, state=RecordState.COMPLETED, result_bytes=result_bytes
        )
