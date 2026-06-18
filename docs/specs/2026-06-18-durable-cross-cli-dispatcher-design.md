# Durable Cross-CLI Dispatcher — Design

**Date:** 2026-06-18
**Status:** Draft for review
**Project:** `fleet` (working name)
**This spec covers:** Slice 1 of 5 — the durable, cost-aware dispatcher. Planner, action/policy layer, and GTM playbook are separate specs.

---

## 1. Vision (context, not this spec's scope)

A local, durable, cost-aware orchestrator that takes a long-term goal, turns it into a
persisted plan, and grinds the plan down by dispatching tasks across a fleet of
heterogeneous coding-agent CLIs (Claude Code, Codex, Cursor) — choosing *who runs what* to
minimize cost and maximize parallelism, surviving crashes and resuming exactly where it left
off, and taking real-world actions through a policy gate the operator controls. First goal it
serves: go-to-market for the SaaS products we ship.

**The architectural commitment that stops the rebuild cycle:** the scheduler / retry / state /
resume layer is *not ours to write* — it's a durable-execution engine (Temporal). The only code
we own is the three parts no one sells off the shelf: provider adapters, the policy/action layer,
and the plan templates.

The full stack, build order 1→5:

1. **Durable cross-CLI dispatcher** ← *this spec*
2. Planner + long-term memory
3. Action layer + autonomy policy (auto / ask-first / forbidden)
4. GTM domain pack (plan templates + tools)
5. Operator UI / approvals

---

## 2. Scope of this spec

**In scope (Slice 1):** Given a batch of independent tasks and a model of each provider's cost
and current health, fan them across all three CLIs under a per-provider concurrency cap,
cheapest-capable-first, fail over on quota exhaustion, record cost/result per task, and resume
cleanly after the process is killed — running on a locally self-hosted Temporal.

**Explicit non-goals (later slices):** the planner / DAG of dependent tasks, long-term semantic
memory, any real-world side-effecting action or its policy gate, multi-machine scaling, a UI.
Tasks in this slice are independent and side-effect-free (they produce text/artifacts only).

**Success criteria:**
- Submit N canned tasks → they run in parallel across the three CLIs, never exceeding each
  provider's concurrency cap.
- Selection prefers the cheapest healthy provider; when one returns a quota/rate-limit error the
  task transparently reroutes to the next candidate and the provider is benched for a cooldown.
- `kill -9` the worker mid-run → on restart it resumes; already-finished tasks are not re-run,
  in-flight ones are retried.
- Every task run is queryable afterward: provider used, status, tokens, cost, artifact ref.

---

## 3. Architecture

```
                 Temporal (self-hosted, `temporal server start-dev`)
                 ─ owns: scheduling, retries, state, crash-recovery, resume ─
                              │
          DispatchWorkflow(batch)         ← durable plan state lives here
                 │  per task:
                 │   1. selectProvider(task)            (Activity, pure-ish)
                 │   2. runAgentActivity(task,provider) (Activity, shells out to a CLI)
                 ▼
   ┌─────────────┬──────────────┬──────────────┐   task-queue-per-provider,
   │ queue:claude│ queue:codex  │ queue:cursor │   worker concurrency = the cap
   └─────────────┴──────────────┴──────────────┘
        │              │               │
   ClaudeAdapter   CodexAdapter   CursorAdapter      ← the only bespoke code
        │              │               │
   `claude -p`     `codex exec`   `cursor-agent -p`  ← headless CLI invocations
        │
   Postgres: task_runs ledger (queryable cost/results outside Temporal)
```

**Why task-queue-per-provider:** Temporal worker concurrency (`maxConcurrentActivityExecutions`)
per queue *is* the per-provider load cap, for free. No hand-built semaphore.

**Language/runtime:** TypeScript + Temporal TS SDK. Node child_process to drive the CLIs.

---

## 4. Components

### 4.1 Provider adapter (the core interface)

```ts
interface ProviderAdapter {
  id: 'claude-code' | 'codex' | 'cursor';
  profile(): ProviderProfile;                       // capabilities + cost class
  health(): Promise<ProviderHealth>;                // available | rate-limited | quota-exhausted
  run(task: AgentTask, opts: RunOpts): Promise<AgentResult>;
}

interface ProviderProfile {
  id: string;
  capabilities: Capability[];   // e.g. ['code','refactor','research','copy']
  costClass: 'flat-quota' | 'metered';  // subscription vs pay-per-token
  costPerTask?: (task: AgentTask) => number; // metered estimate; flat-quota → 0 until wall
}

interface AgentResult {
  ok: boolean;
  output: string;
  artifacts?: ArtifactRef[];
  usage?: { inputTokens?: number; outputTokens?: number; costUsd?: number };
  error?: { kind: 'quota' | 'rate-limit' | 'transient' | 'fatal'; message: string };
}
```

Headless invocations (exact flags to verify against each CLI's current `--help` before coding —
not asserting them blind):
- **Claude Code:** `claude -p "<prompt>" --output-format json` → JSON includes `total_cost_usd`
  and usage, so cost is *measured*, not estimated.
- **Codex:** `codex exec "<prompt>"` (non-interactive).
- **Cursor:** `cursor-agent -p "<prompt>"` (headless print mode).

**Key modeling insight:** these are *subscription* CLIs, not metered APIs. "Cost" is really
"quota consumption." So `costClass: 'flat-quota'` providers count as **0 cost while quota
remains, and `quota-exhausted` (unavailable) once the wall is hit** — the router naturally drains
flat-rate quota before touching anything metered. The cost function is pluggable so this policy
can evolve without touching the engine.

### 4.2 Provider selection (`selectProvider`)

Pure function, unit-testable in isolation:

```
candidates = providers where profile.capabilities ⊇ task.requires
                          and health == 'available'
rank candidates by (costForTask asc, currentInFlight asc)
return top; if none available → throw RetryableNoProviderError (workflow waits + retries)
```

Health is read from a small shared store (Postgres or Temporal-side) updated by adapters when
they hit a wall, with a cooldown timestamp so benched providers auto-recover.

### 4.3 Dispatch workflow

```
DispatchWorkflow(batch: AgentTask[]):
  for each task (in parallel, bounded by Temporal):
    provider = await selectProvider(task)
    result   = await runAgentActivity(task, provider)   // on provider's task queue
       on error.kind in {quota, rate-limit}:
            mark provider unhealthy(cooldown); reselect excluding it; retry
       on error.kind == transient: Temporal activity retry policy handles it
       on error.kind == fatal: record failure, move on
    persist result to task_runs
  return summary(costs per provider, successes, failures)
```

Workflow state (which tasks done/pending) is persisted by Temporal automatically — that's the
resume guarantee. No checkpoint code of our own.

---

## 5. Data model (Postgres — the queryable ledger)

```
task_runs(
  id, batch_id, task_id,
  provider text, status text,            -- pending|running|done|failed|rerouted
  input_tokens int, output_tokens int, cost_usd numeric,
  artifact_ref text, error_kind text, error_msg text,
  started_at, ended_at
)
```

Temporal holds the source-of-truth execution state; `task_runs` exists so cost/results are
queryable with plain SQL outside Temporal (dashboards, the future planner's memory).

---

## 6. Failover & cost semantics

- **Cheapest-capable-first:** flat-quota providers (cost 0) outrank metered ones until exhausted.
- **Quota wall:** adapter returns `error.kind: 'quota'` → provider benched for a cooldown,
  task reselected excluding it. No task is lost.
- **Rate-limit:** same as quota but shorter cooldown.
- **All candidates benched:** `selectProvider` throws retryable → workflow waits (Temporal timer)
  and retries when a cooldown expires.

---

## 7. Crash recovery

Relies entirely on Temporal: workflow event history + activity heartbeats. On worker restart the
workflow replays to its last durable point and continues; activities killed mid-flight are
retried per their retry policy. We write nothing custom for this.

---

## 8. Error handling

Typed `error.kind` from adapters drives routing (quota/rate-limit/transient/fatal). Raw CLI
stderr is **never** propagated upward verbatim — adapters map it to a typed kind + a scrubbed
message, logging the raw text server-side only. (Carries forward the global rule about not leaking
third-party error text.)

---

## 9. Testing strategy

- **Adapter unit tests:** point each adapter at a fake CLI — a shell script that echoes canned
  JSON / exit codes. Zero real API spend. Covers quota-error parsing, cost extraction.
- **Selection unit tests:** pure function — given profiles + health + load, assert the pick and
  the failover exclusion.
- **Workflow tests:** Temporal `TestWorkflowEnvironment` (time-skipping, mocked activities) —
  assert failover reroutes, concurrency cap respected, resume-after-crash continues, all-benched
  waits then recovers.
- **One real smoke test:** `claude -p` writes a haiku, end to end, asserting cost is recorded.

---

## 10. Open questions

1. Exact headless flags + JSON shape for Codex and Cursor (Claude Code is known). Verify against
   each CLI before implementing the adapters.
2. Where health/cooldown state lives — Postgres row vs. a Temporal-internal entity. Leaning
   Postgres for simplicity + queryability.
3. Capability tagging: who assigns `task.requires`? In this slice, the batch submitter sets it
   by hand; the future planner will infer it.

---

## 11. Future slices (out of scope here)

2. Planner + memory — goal → DAG of dependent tasks, persisted, resumable; learnings in Postgres/pgvector.
3. Action layer + policy — git push / publish / send / spend wrapped as capabilities with
   auto / ask-first / forbidden per class; irreversible outward actions default to ask-first.
4. GTM domain pack — keyword research, landing-page gen, copy, outreach sequences, analytics.
5. Operator UI — approval inbox for gated actions, cost dashboard, plan progress.
