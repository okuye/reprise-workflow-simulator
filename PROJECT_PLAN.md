# Reprise — Workflow Failure Simulator

**Status:** Proposed design; Phase 0 not yet verified  
**Repository:** `okuye/reprise-workflow-simulator`  
**Local workspace:** `/Users/olakunlekuye/eclipse-workspace/reprise-workflow-simulator`

## 1. Instructions to Codex

Act as a collaborative senior Python engineer. The human owner drives the project and approves architectural decisions. Do not autonomously implement the entire roadmap.

- Inspect the repository, Git status, Python version and existing files first. Do not overwrite existing work.
- Present a concise implementation proposal, alternatives and trade-offs before making changes. Wait for approval before each substantive implementation increment.
- Ask the owner to decide unresolved execution semantics rather than silently selecting them.
- Keep changes small, explain the reasoning, run relevant tests and report actual results, limitations and changed files.
- Do not commit, push, install system software, access external accounts or change repository visibility without explicit permission.
- Never fabricate test results, development history or authorship. Record AI assistance transparently.
- Use synthetic data only. No employer, client or KLX proprietary code, credentials, production services or real payment data.
- Stop at the Phase 0 acceptance boundary. Later phases are discussion material only until explicitly authorised.
- Alignerr has not yet confirmed newly created codebase eligibility. Do not represent the project as approved or claim that AI-assisted preparation satisfies its rules. Confirm permitted preparation and code-sharing terms before official sessions.

## 2. Purpose

Build a workflow-aware failure simulation tool for Python developers. A small execution runtime supports the simulator; it is not intended to compete with full-featured orchestration platforms.

The tool should eventually explore controlled failure boundaries, detect violations of developer-defined business invariants and reproduce failing simulated executions using recorded traces.

Existing systems include DBOS and Temporal for durable execution, and simloom/simloop for deterministic simulation. Their existence is not a reason to abandon the project. Do not claim novelty or feature superiority without verification. Reprise is a provisional repository name; the PyPI name is reportedly occupied.

## 3. Proposed technical constraints

- Python 3.12; async-first public interface, sequential execution initially.
- Standard library wherever practical; pytest for tests, psycopg 3 for the later PostgreSQL adapter, Hypothesis when justified.
- No Docker, Redis, Celery, Kafka, Kubernetes, external payment APIs or network-dependent runtime.
- Target a Linux environment with restricted internet access and dependency availability. Develop locally on macOS, but avoid platform-specific assumptions.
- Use JSON-compatible business inputs and results. Inject service dependencies through execution context; do not serialize service objects.
- Keep the initial runtime small. No web API, dashboard, distributed scheduler or full event sourcing in Phase 0.

## 4. Execution contract — proposed, owner approval required

1. A workflow is an async function composed of sequential durable steps. All external effects occur inside steps through injected adapters.
2. Each step invocation has a stable identity consisting of workflow run ID and invocation ordinal. Record a stable step name and canonical business-input fingerprint to detect mismatches. Repeated calls in loops receive distinct ordinals.
3. A step is complete only after its result has been committed to the storage adapter. A successful external effect alone is not completion.
4. Recovery starts the workflow function from its beginning. A matching completed step returns its recorded result without repeating its body.
5. If an already recorded invocation has a different name or input fingerprint, fail explicitly with a replay mismatch. If execution returns before consuming the recorded prefix, also fail. Persist invocation identity before executing an effect so interrupted invocations can be checked.
6. The initial runtime supports sequential calls only. Reject unsupported concurrent or nested durable step execution explicitly. Workflow code must avoid uncontrolled time, randomness and side effects outside steps.
7. A simulated worker crash discards execution context but retains the simulated durable store and independent external-effect state. It is not an actual process kill.
8. A stable idempotency key derived from run ID and invocation ordinal is reused on retries. The simulated payment adapter must implement deduplication and return the original result for a matching key. Reject conflicting reuse. Without a key, repeated calls create separate synthetic charges.
9. External effects are not atomically committed with workflow state. Do not promise universal exactly-once execution or recovery from arbitrary failures.

Discuss these rules with the owner before implementing them, particularly input canonicalization, step identity, incomplete invocation handling and the distinction between workflow state and external-effect state.

## 5. Initial demonstration

Use a fictional order with three steps: validate order, charge simulated payment, complete order. Inject the payment adapter and allow the example to enable or disable idempotency.

The sole initial fault boundary is after the simulated payment effect succeeds but before the step result is committed. Inject the crash once, then recover with a fresh runtime context and the same durable state.

| Scenario | Expected outcome |
| --- | --- |
| No crash | Completed order; one charge |
| Crash, no idempotency | Completed order; two charges; safety and final correctness fail |
| Same crash, idempotency enabled | Completed order; one charge; all checks pass |
| Workflow never completes | Progress check fails, even if there are zero charges |

Check safety throughout observable execution (charge count never exceeds one), final correctness (completed order has exactly one charge), and bounded progress (completion within a configured execution/recovery budget). A passing run means no violation was observed in that scenario, not proof of safety or mathematical liveness.

## 6. Minimal architecture

```text
Example workflow -> runtime -> storage contract -> simulated durable store
                       |                             (PostgreSQL in Phase 1)
                       +-> injected payment adapter
                       +-> fault boundary hooks
Simulation controller -> runtime/recovery -> invariant checks -> JSON trace
```

Suggested layout (adapt after inspecting existing files):

```text
reprise-workflow-simulator/
  README.md
  PROJECT_PLAN.md
  pyproject.toml
  .gitignore
  reprise/
    __init__.py
    runtime.py
    storage.py
    simulator.py
    invariants.py
    trace.py
  examples/
    order_workflow.py
  tests/
    test_runtime.py
    test_recovery.py
    test_replay.py
```

Keep decorators optional until the runtime contract is agreed. Prefer straightforward interfaces and dependency injection over premature abstraction.

## 7. Trace contract

Propose a versioned JSON format containing scenario configuration, synthetic input, run identity, workflow version, ordered event sequence, step identities, fault boundary and occurrence, recovery decisions, idempotency mode, invariant outcomes and final status. Include a seed only if randomness is actually used. Replay must consume recorded decisions and reject incompatible traces; a seed alone does not guarantee reproducibility. Compare normalized logical events, excluding wall-clock timestamps and other incidental metadata. Never include secrets or real personal data.

## 8. Phase 0 — starter implementation

Suggested increments, each subject to owner approval:

1. Inspect environment; agree execution contract and minimal project layout. Establish Python virtual environment and test configuration if needed.
2. Implement sequential runtime, invocation records and simulated durable storage. Test completed-step reuse, distinct repeated invocations and replay mismatch.
3. Implement synthetic payment adapter, one-shot fault injection and recovery. Demonstrate duplicate charges without idempotency and successful deduplication with it.
4. Add safety, final correctness and bounded progress checks; add JSON trace recording and replay. Test malformed/incompatible traces and reproducibility.
5. Document setup, demo commands, observed results and limitations. Review the diff and stop.

### Acceptance criteria

- [ ] Three-step workflow runs without faults.
- [ ] Committed step results survive simulated runtime restart.
- [ ] One-shot crash occurs after payment effect and before step commit.
- [ ] Unprotected recovery produces two synthetic charges and reports violations.
- [ ] Protected recovery produces one charge and completes.
- [ ] Incomplete execution cannot pass bounded progress checks.
- [ ] Repeated step invocations have distinct identities; replay mismatches are rejected.
- [ ] JSON trace reproduces the controlled scenario and logical outcomes.
- [ ] Automated tests run successfully; actual commands and results are reported.
- [ ] README explains how to reproduce the demo and clearly states limitations.

Expected demo failure must be asserted as an expected outcome in tests, not left as a failing test suite. Do not mark acceptance items complete without evidence.

## 9. Future roadmap — do not implement yet

| Phase | Engineering direction |
| --- | --- |
| 1 | PostgreSQL adapter, shared storage contract tests, transaction boundaries, additional fault points before steps and after commits, systematic bounded scenario exploration. |
| 2 | Build-versus-reuse assessment of simloom/simloop and a custom scheduler; controlled time and task ordering, recorded nondeterministic decisions. Verify licences and offline availability. |
| 3 | Real worker processes, actual termination tests, leases, heartbeats, fencing tokens and concurrency. Fencing protects database writes, not arbitrary external effects. |
| 4 | Retries, durable timers, compensation, workflow versioning, property-based scenario generation and failure trace minimisation. |
| 5 | CLI improvements, execution timeline, visual replay, optional API and evaluation of existing workflow-engine integration. |

The simulator and PostgreSQL implementation must share behavioural contract tests, while real process scheduling remains nondeterministic. These are exploratory directions, not guaranteed paid milestones or a rigid prompt checklist.

## 10. First Codex response requested

Read this file and inspect the workspace without modifying it. Report the repository status, Python/tooling availability, existing files and any blockers. Challenge the proposed execution contract and identify the smallest first increment. Ask the owner to approve the design and increment before writing implementation code. Do not start later phases.
