# Reprise — Workflow Failure Simulator

Reprise is a Python tool for exploring controlled workflow failure boundaries. Increment 2 provides a sequential in-memory runtime for synthetic workflows. The payment simulator, fault injection and trace replay are not implemented yet.

## Development setup

Use Python 3.12. A local virtual environment can be created with:

```sh
uv venv --python 3.12 --offline
```

Run the standard-library test suite with:

```sh
.venv/bin/python -m unittest discover -s tests -v
```

`pytest` remains an optional future development dependency and is not required for these tests.

## Runtime use

Create an `InMemoryStore`, then run an async workflow with a stable run ID and workflow name:

```python
from reprise.runtime import Runtime
from reprise.storage import InMemoryStore

async def workflow(context, order):
    async def validate():
        return {"valid": bool(order["id"])}

    return await context.step("validate", order, validate)

store = InMemoryStore()
result = await Runtime(store).run("run-1", "order-v1", workflow, {"id": 1})
```

Reusing a completed run ID with the same workflow name and input returns its stored result without calling the workflow again. Reusing an incomplete run ID re-enters the workflow and reuses committed step results. A new execution needs a new run ID. The in-memory store must be retained across runtime instances for recovery; it does not survive process exit.

## Approved Phase 0 execution contract

- The public workflow interface is async, with sequential durable step calls. External effects occur inside steps through injected adapters.
- A step invocation is identified by the workflow run ID and an ordinal assigned on every step call. Loop iterations receive distinct ordinals. Its stable name and business input are recorded before the step body runs.
- Workflow and step inputs and results must use JSON-native types: `None`, strings, booleans, integers, finite floats, lists and dictionaries with string keys. Canonical JSON uses sorted keys, compact separators and UTF-8; non-finite floats and unsupported types are rejected. Canonical bytes are authoritative for identity comparison, with SHA-256 fingerprints retained for diagnostics. Integer and float representations are distinct.
- Each run ID is bound to a workflow name and canonical input. A mismatch fails before business logic runs. A completed run returns its immutable stored result without re-entering the workflow.
- A step completes only when its result is committed to workflow storage. Recovery restarts an incomplete workflow from the beginning. A matching completed invocation returns its recorded result. An incomplete invocation checks its name and canonical input bytes, then retries its body.
- A name or input mismatch raises a replay error. An incomplete workflow returning before consuming the recorded invocation prefix also raises a replay error. Nested steps and step calls from other tasks are rejected. A store-level guard rejects overlapping executions of the same run ID while allowing different run IDs to execute concurrently.
- Completed run and invocation records are immutable. Results are decoded afresh on return, and inputs are copied through canonical JSON so caller mutations cannot change stored data. `None` is a valid completed result.
- Simulated workflow storage and external payment effects are separate durable states. A simulated worker crash discards runtime context while retaining both states. A payment effect can therefore succeed without a committed step result.
- Payment retries reuse a key derived from run ID and invocation ordinal when idempotency is enabled. The simulated adapter deduplicates matching keys and rejects conflicting reuse. Without a key, retries make separate synthetic charges.
- Workflow code must avoid uncontrolled time, randomness, and side effects outside steps. The design makes no general exactly-once guarantee.

## Scope

The initial demonstration will use a fictional order with validation, simulated payment, and completion steps. Its only fault boundary is after a payment effect succeeds and before its step result commits. Phase 0 will check safety, final correctness, and bounded progress, then record and replay a versioned JSON trace. Those capabilities are later increments. This increment uses no network service or real payment data. Its process-local execution guard and memory store provide no cross-process coordination or persistence. A workflow body must cooperate with cancellation and must avoid uncontrolled time, randomness and effects outside steps.
