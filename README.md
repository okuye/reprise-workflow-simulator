# Reprise — Workflow Failure Simulator

Reprise is a proposed Python tool for exploring controlled workflow failure boundaries. Phase 0 uses synthetic data and a small sequential runtime. The runtime and simulator have not been implemented yet.

## Development setup

Use Python 3.12. A local virtual environment can be created with:

```sh
uv venv --python 3.12 --offline
```

The project uses `pytest` for tests. Install it into the virtual environment when a permitted package source is available, then run `uv run --no-sync pytest`.

## Approved Phase 0 execution contract

- The public workflow interface is async, with sequential durable step calls. External effects occur inside steps through injected adapters.
- A step invocation is identified by the workflow run ID and an ordinal assigned on every step call. Loop iterations receive distinct ordinals. Its stable name and business input are recorded before the step body runs.
- Business inputs and results must be JSON compatible. Input fingerprints use canonical JSON with sorted object keys; unsupported values are rejected.
- A step completes only when its result is committed to workflow storage. Recovery restarts the workflow function from the beginning. A matching completed invocation returns its recorded result. An incomplete invocation checks its name and input fingerprint, then retries its body.
- A name or input mismatch raises a replay error. Returning before consuming the recorded invocation prefix also raises a replay error. Concurrent or nested durable steps are unsupported and must be rejected.
- Simulated workflow storage and external payment effects are separate durable states. A simulated worker crash discards runtime context while retaining both states. A payment effect can therefore succeed without a committed step result.
- Payment retries reuse a key derived from run ID and invocation ordinal when idempotency is enabled. The simulated adapter deduplicates matching keys and rejects conflicting reuse. Without a key, retries make separate synthetic charges.
- Workflow code must avoid uncontrolled time, randomness, and side effects outside steps. The design makes no general exactly-once guarantee.

## Scope

The initial demonstration will use a fictional order with validation, simulated payment, and completion steps. Its only fault boundary is after a payment effect succeeds and before its step result commits. Phase 0 will check safety, final correctness, and bounded progress, then record and replay a versioned JSON trace. No network service, real payment data, or later roadmap features are part of this increment.
