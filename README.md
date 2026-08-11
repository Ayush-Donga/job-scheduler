# Job Scheduler

A production-grade, dependency-aware asynchronous job scheduler built from scratch in TypeScript with zero external scheduling dependencies.

## Overview

The `JobScheduler` processes directed acyclic graph (DAG) job execution models with bounded concurrency, retry attempts with exponential backoff, immediate release of concurrency slots during backoff waiting, transitive failure propagation (`skipped` status), runtime status inspection, and pre-run graph validation (cycle detection).

---

## Architecture

For complete implementation details, component diagrams, state lifecycle transitions, concurrency control flow, and failure propagation, see [Architecture Documentation](docs/ARCHITECTURE.md).

---

## Features

- **Dependency-Aware Scheduling**: Supports arbitrary dependency graphs where jobs start only after all prerequisite dependencies have succeeded.
- **Bounded Concurrency**: Guarantees that at most `maxConcurrency` jobs execute simultaneously.
- **Exponential Backoff Retries**: Automatically retries failed jobs using exponential backoff formula: `delay = baseBackoffMs * 2^(retryIndex)`.
- **Non-Blocking Backoff**: Retrying jobs release their active execution slots immediately during backoff delay, allowing other ready jobs to consume available capacity.
- **Transitive Failure Propagation**: When all retries for a job are exhausted (`failed`), all direct and transitive dependent jobs automatically transition to `skipped`.
- **Graph & Cycle Validation**: Rejects duplicate job IDs, unknown dependencies, self-dependencies, and circular dependency chains before starting execution.
- **Runtime Status Querying**: Query individual job status (`getStatus(id)`) or full graph snapshot (`getAllStatuses()`) at any time (`pending`, `running`, `succeeded`, `failed`, `skipped`).
- **Terminal Execution Guarantee**: `run()` returns a Promise that resolves only when every registered job reaches a terminal state (`succeeded`, `failed`, or `skipped`).

---

## Installation

```bash
npm install
```

---

## Run Tests & Build

```bash
# Run typecheck
npm run typecheck

# Run test suite
npm test

# Run TypeScript build
npm run build
```

---

## Usage Example

```typescript
import { JobScheduler } from './src/index.js';

const scheduler = new JobScheduler({
  maxConcurrency: 3,
  defaultRetries: 2,
  baseBackoffMs: 100,
});

// Register job A (no dependencies)
scheduler.addJob('A', async () => {
  console.log('Executing Job A...');
});

// Register job B (depends on A)
scheduler.addJob(
  'B',
  async () => {
    console.log('Executing Job B...');
  },
  ['A']
);

// Register job C (depends on A)
scheduler.addJob(
  'C',
  async () => {
    console.log('Executing Job C...');
  },
  ['A']
);

// Register job D (depends on both B and C)
scheduler.addJob(
  'D',
  async () => {
    console.log('Executing Job D...');
  },
  ['B', 'C']
);

// Execute the graph
await scheduler.run();

console.log(scheduler.getStatus('D')); // Output: 'succeeded'
console.log(scheduler.getAllStatuses());
```

---

## Design Decisions

### 1. Dependency Graph Representation
Jobs are stored in an internal `Map<string, InternalJobRecord>`. Each record tracks both incoming dependencies (`dependencies: Set<string>`) and outgoing dependents (`dependents: Set<string>`). This dual-link structure allows $O(1)$ lookup during readiness checks and $O(V + E)$ traversal during failure propagation.

### 2. Concurrency Control
Concurrency is controlled by an active execution counter (`activeExecutionCount`). When job completions or retries occur, the scheduler evaluates the queue and launches ready jobs up to the `maxConcurrency` threshold without spawning unnecessary loops or threads.

### 3. Retry Lifecycle & Slot Capacity
When a job attempt fails and retries remain:
- `activeExecutionCount` is decremented immediately.
- The job's status reverts to `pending` with `isWaitingBackoff = true`.
- The backoff timer (`setTimeout`) is scheduled asynchronously.
- The scheduler immediately invokes `processNext()`, enabling other pending ready jobs to occupy the freed execution slot.
- Once the backoff timer expires, `isWaitingBackoff` is set to `false`, and the job competes for an available execution slot again.

### 4. Failure Propagation Strategy
When a job exhausts all retries, its status becomes `failed`. The scheduler triggers a Breadth-First Search (BFS) starting from its direct dependents. Any dependent in `pending` status transitions to `skipped`, and its own dependents are pushed to the queue to achieve transitive skipping. Unrelated graph branches remain unaffected and continue running.

### 5. Cycle Detection
Prior to execution, `GraphValidator.validateGraph` performs a Depth-First Search (DFS) with 3-state tracking (`UNVISITED`, `VISITING`, `VISITED`). If a `VISITING` node is encountered, a cycle is detected and formatted cleanly (e.g. `Dependency cycle detected: A -> B -> C -> A`).

### 6. Terminal Job States
Every job in the scheduler must reach one of three terminal states:
- `succeeded`: Job handler completed successfully.
- `failed`: Job handler threw an error on initial run and all retries were exhausted.
- `skipped`: Job was canceled because one of its direct or transitive dependencies permanently failed or was skipped.

---

## Retry Semantics

`retries = 2` means **1 initial attempt + 2 retry attempts = 3 total attempts maximum**.

- Attempt #1 (Initial): 0ms delay
- Attempt #2 (Retry 1): `baseBackoffMs * 2^0` (e.g., 100ms)
- Attempt #3 (Retry 2): `baseBackoffMs * 2^1` (e.g., 200ms)

A dependent job remains blocked in `pending` status while any of its prerequisite dependencies are retrying. A dependency is **not** considered permanently failed after a temporary attempt failure.

---

## Complexity

- **Graph Validation & Cycle Detection**: $O(V + E)$ time, $O(V)$ space where $V$ is number of jobs and $E$ is total dependency edges.
- **Job Readiness Evaluation**: $O(V \cdot D)$ worst-case per scheduling pass, where $D$ is max in-degree per job.
- **Transitive Skip Propagation**: $O(V + E)$ time using BFS traversal.

---

## Assumptions

1. **Static Registration**: All jobs are added via `addJob()` prior to calling `run()`.
2. **Single Run Lifecycle**: A `JobScheduler` instance executes a single graph lifecycle per `run()` call.
3. **Handler Idempotency**: Job handlers are responsible for their own external side-effect idempotency across retries.
4. **In-Memory State**: Job states are maintained in-memory and are not persisted across process restarts.

---

## Trade-offs & Production Considerations

For high-scale distributed production environments, a robust scheduler would additionally require:
- **Persistent Storage**: Database/Redis backing to recover job states across process crashes.
- **Distributed Locking**: Redlock / leader election to prevent duplicate executions across multiple scheduler instances.
- **Crash Recovery & Heartbeats**: Worker heartbeats and orphaned job adoption mechanisms.
- **Job Cancellation & Timeouts**: `AbortSignal` support to cancel long-running or stalled handlers.
- **Observability**: Metrics (Prometheus), structured logs, and distributed tracing (OpenTelemetry).
- **Durable Message Queues**: Integration with queues (Kafka, RabbitMQ, SQS) for event-driven distribution.
