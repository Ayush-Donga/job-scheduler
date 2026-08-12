# Job Scheduler Architecture

## 1. Problem Overview

The `JobScheduler` provides a lightweight, in-memory execution engine for directed acyclic graph (DAG) tasks in TypeScript. It addresses:

- **Asynchronous job execution**: Non-blocking asynchronous task execution using JavaScript promises.
- **Dependency-aware scheduling**: Jobs execute only after all declared prerequisite dependencies reach `succeeded` status.
- **Bounded concurrency**: Strict upper bound (`maxConcurrency`) on active simultaneous job executions.
- **Retries & exponential backoff**: Automated retry handling with exponentially increasing delays for transient failures.
- **Permanent failure handling**: Distinguishes between temporary attempt failures and permanent job failures.
- **Transitive skip propagation**: Automatic cascading of `skipped` status to direct and transitive dependents upon permanent failure.
- **Runtime job status querying**: Snapshot and single-job status inspection (`getStatus`, `getAllStatuses`) across the job execution lifecycle.

---

## 2. High-Level Architecture

```mermaid
flowchart TD
    Client["Client / Consumer"] -->|addJob / run| JobScheduler["JobScheduler"]
    JobScheduler -->|Validate Graph & Options| GraphValidator["GraphValidator"]
    JobScheduler -->|Store Records| JobRecords["Job State Map\n(Map<string, InternalJobRecord>)"]
    JobScheduler -->|Schedule Ready Jobs| SchedulingEngine["Scheduling Engine\n(processNext / findNextReadyJob)"]
    SchedulingEngine -->|Execute Handler| ExecutionContext["Execution Context\n(executeJob / activeExecutionCount)"]
    ExecutionContext -->|Attempt Failure| RetryEngine["Retry & Backoff\n(handleJobFailure / setTimeout)"]
    ExecutionContext -->|Exhausted Retries| FailurePropagator["Failure Propagation\n(propagateSkip BFS)"]
    Client -->|Query State| StatusQuery["Status API\n(getStatus / getAllStatuses)"]
```

### Component Responsibilities

- **`JobScheduler`**: Primary facade managing job registration, graph execution lifecycle, and concurrency tracking.
- **`GraphValidator`**: Static validation utility enforcing configuration rules, detecting missing/self dependencies, and tracing cycles via DFS.
- **`Job State Map`**: Internal store holding `InternalJobRecord` objects with reciprocal dependency (`dependencies`) and dependent (`dependents`) sets.
- **`Scheduling Engine`**: Evaluates ready pending jobs whose dependencies have succeeded and dispatches them subject to available concurrency capacity.
- **`Execution Context`**: Runs async job handlers, updates job statuses, tracks `activeExecutionCount`, and triggers downstream processing.
- **`Retry & Backoff`**: Manages retry attempt counts, releases active execution capacity immediately, and schedules backoff timers.
- **`Failure Propagation`**: Executes Breadth-First Search (BFS) starting from failed jobs to transitively flag blocked dependents as `skipped`.
- **`Status API`**: Provides synchronous snapshot queries for inspecting individual job status or the current status of the overall graph.

---

## 3. Dependency Graph

```mermaid
flowchart TD
    A["Job A"] --> B["Job B"]
    A["Job A"] --> C["Job C"]
    B["Job B"] --> D["Job D"]
    C["Job C"] --> D["Job D"]
```

### Dependency Semantics

- **Prerequisite Ordering**: Job B and Job C wait for Job A to complete successfully before becoming eligible.
- **Concurrent Execution**: After Job A succeeds, Job B and Job C can execute in parallel, bounded by `maxConcurrency`.
- **Shared / Multiple Dependencies**: Job D waits for **both** Job B and Job C to succeed before it can start.
- **DAG Structure**: Dependencies form a Directed Acyclic Graph (DAG) with static registration prior to execution.

---

## 4. Job State Lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running: Dependencies Succeeded & Capacity Available
    running --> succeeded: Handler Resolved Successfully
    running --> pending: Attempt Failed (retries remaining, isWaitingBackoff = true)
    running --> failed: Attempt Failed (retries exhausted)
    pending --> skipped: Dependency Failed or Skipped (propagateSkip)
    succeeded --> [*]
    failed --> [*]
    skipped --> [*]
```

### Lifecycle Semantics

- **`pending`**: Initial state upon job registration, or temporary state while waiting for backoff timer expiry after a failed attempt.
- **`running`**: Job handler is currently executing asynchronously.
- **`succeeded`**: Terminal state reached when job handler promise resolves without error.
- **`failed`**: Terminal state reached when job handler throws an error and all retry attempts are exhausted.
- **`skipped`**: Terminal state set when a prerequisite dependency permanently fails or is skipped.
- **Transient Failure vs Permanent Failure**: A temporary attempt failure reverts the job to `pending` with `isWaitingBackoff = true`. It transitions to `failed` only when retries are completely exhausted.

---

## 5. Scheduling and Concurrency

```mermaid
flowchart TD
    Ready["Ready Jobs Queue\n(pending & dependencies succeeded)"] --> CheckCapacity{"activeExecutionCount < maxConcurrency?"}
    CheckCapacity -->|Yes| StartJob["Set status = 'running'\nIncrement activeExecutionCount\nInvoke executeJob()"]
    CheckCapacity -->|No| WaitSlot["Wait for active job completion or retry release"]
    StartJob --> AsyncExec["Execute Job Handler Asynchronously"]
    AsyncExec --> ReleaseCapacity["Job Completes / Fails\nDecrement activeExecutionCount"]
    ReleaseCapacity --> TriggerNext["Invoke processNext()"]
```

### Concurrency Mechanisms

- **`maxConcurrency` Threshold**: Limits the maximum number of simultaneous active executions (`activeExecutionCount`).
- **Duplicate Execution Prevention**: When a job transitions to `running`, it is immediately marked as such, preventing duplicate selection in subsequent `findNextReadyJob()` passes.
- **Batch Readiness**: When multiple jobs become ready simultaneously (e.g. after a shared dependency completes), `processNext()` loops up to available capacity, starting eligible jobs synchronously up to `maxConcurrency`.

---

## 6. Retry and Exponential Backoff

```mermaid
flowchart TD
    ExecFail["Job Handler Throws Error"] --> ReleaseSlot["Decrement activeExecutionCount\nImmediately"]
    ReleaseSlot --> CheckRetries{"retryAttemptIndex < maxRetries?"}
    CheckRetries -->|Yes| IncIndex["Increment retryAttemptIndex\nSet status = 'pending'\nSet isWaitingBackoff = true"]
    IncIndex --> CalcDelay["Calculate Delay:\nbaseBackoffMs * 2^(retryAttemptIndex - 1)"]
    CalcDelay --> TriggerOther["Invoke processNext()\n(Allows other jobs to use freed slot)"]
    TriggerOther --> TimerWait["Set setTimeout(delayMs)"]
    TimerWait --> TimerFires["Timer Expires:\nSet isWaitingBackoff = false\nInvoke processNext()"]
    CheckRetries -->|No| PermFail["Set status = 'failed'\nInvoke propagateSkip()\nInvoke processNext()"]
```

### Retry Semantics & Capacity Allocation

- **Attempt Budget**: `retries = 2` means **1 initial attempt + 2 retries = 3 total attempts maximum**.
- **Formula**: `delayMs = baseBackoffMs * 2^(retryAttemptIndex - 1)` (with default `baseBackoffMs = 100`).
- **Capacity Release during Backoff**: When an attempt fails and retries remain, the scheduler **immediately releases** its concurrency slot (`activeExecutionCount--`) and calls `processNext()`.
- **Non-Blocking Behavior**: Retrying jobs do **not** block active execution slots while waiting on backoff timers. Unrelated pending ready jobs consume the available concurrency capacity during the backoff window.

---

## 7. Permanent Failure and Skip Propagation

```mermaid
flowchart TD
    A["Job A (FAILED)"] -->|propagateSkip| B["Job B (SKIPPED)"]
    A -->|propagateSkip| C["Job C (SKIPPED)"]
    B -->|propagateSkip| D["Job D (SKIPPED)"]
```

### Failure Handling & Branch Isolation

- **Skip Rationale**: If a prerequisite dependency permanently fails, dependent jobs can never execute successfully. Transitioning them to `skipped` ensures the scheduler reaches terminal completion without hanging in `pending`.
- **Transitive Propagation**: Failure propagates transitively using a BFS traversal starting from the failed job's direct dependents down through all downstream descendants.

### Branch Isolation Example

```mermaid
flowchart TD
    A["Job A (FAILED)"] --> D["Job D (SKIPPED)"]
    B["Job B (SUCCEEDED)"] --> D
    E["Job E (SUCCEEDED)"] --> F["Job F (SUCCEEDED)"]
```

- If **Job A** fails permanently, **Job D** transitions to `skipped`.
- Unrelated branches (**Job B**, **Job E**, **Job F**) continue normal execution unaffected.

---

## 8. Graph Validation

### Validations Enforced

1. **Scheduler Options (`validateSchedulerOptions`)**:
   - `maxConcurrency` must be an integer > 0.
   - `defaultRetries` must be an integer >= 0.
   - `baseBackoffMs` must be a finite non-negative number.
2. **Job Options (`validateJobOptions`)**: `retries` must be an integer >= 0.
3. **Registration Safety (`addJob`)**:
   - Rejects duplicate job IDs (`Job "X" already exists.`).
   - Rejects job registration after `run()` has started.
4. **Pre-flight Graph Integrity (`validateGraph`)**:
   - **Unknown Dependencies**: Throws if a job depends on an unregistered job ID.
   - **Self-Dependencies**: Throws if a job depends on itself.
   - **Cycle Detection**: Executes DFS cycle detection with 3-state node tracking (`UNVISITED`, `VISITING`, `VISITED`).

```mermaid
flowchart LR
    A["Job A"] --> B["Job B"]
    B --> C["Job C"]
    C --> A
```

- **Cycle Rejection**: Circular dependencies cause jobs to wait indefinitely. Pre-flight validation detects cycles before execution and formats the exact cycle path (e.g. `Dependency cycle detected: A -> B -> C -> A`).

---

## 9. Runtime Status Querying

### Status API Signatures

```typescript
// Query status of a single job
const status: JobStatus = scheduler.getStatus('job-id');

// Retrieve snapshot map of all job statuses
const allStatuses: Record<string, JobStatus> = scheduler.getAllStatuses();
```

- **Execution Independence**: Status queries can be invoked before `run()`, while execution is in progress, or after all jobs reach terminal states.
- **Valid Status Values**: `'pending' | 'running' | 'succeeded' | 'failed' | 'skipped'`.

---

## 10. Example Execution Walkthrough

### Scenario Setup

- **`maxConcurrency`**: 2
- **Graph**:
  - `A` (no dependencies)
  - `B` (depends on `A`)
  - `C` (depends on `A`)
  - `D` (depends on `B` and `C`)

```mermaid
flowchart TD
    A["Job A"] --> B["Job B"]
    A --> C["Job C"]
    B --> D["Job D"]
    C --> D
```

### Step-by-Step Execution Flow

1. **Initialization**: All jobs (`A`, `B`, `C`, `D`) are registered in `pending` status.
2. **Start Job A**: `processNext()` identifies `A` as the only ready job. `A` transitions to `running` (`activeExecutionCount = 1`).
3. **Job A Completes**: Handler resolves. `A` transitions to `succeeded` (`activeExecutionCount = 0`).
4. **Eligibility Check**: `processNext()` evaluates graph. Both `B` and `C` are now ready because dependency `A` succeeded.
5. **Concurrent Execution**: Since `maxConcurrency = 2`, `B` and `C` both transition to `running` (`activeExecutionCount = 2`).
6. **Job D Blocked**: `D` remains `pending` because prerequisite dependencies `B` and `C` are still running.
7. **Jobs B & C Succeed**: Handlers for `B` and `C` complete. Both transition to `succeeded` (`activeExecutionCount = 0`).
8. **Job D Executes**: `processNext()` identifies `D` as ready. `D` transitions to `running`, completes, and transitions to `succeeded`.
9. **Terminal Completion**: All 4 jobs reach `succeeded`. The `run()` promise resolves.

---

## 11. Failure Walkthrough

### Temporary Attempt Failure & Recovery

```mermaid
flowchart TD
    A1["Job A Attempt 1 Fails"] --> AWait["Release capacity\nisWaitingBackoff = true\nTimer scheduled"]
    AWait --> BBlocked["Job B remains blocked\nin 'pending' status"]
    AWait --> ATimerFires["Backoff Timer Expires"]
    ATimerFires --> A2["Job A Retry Attempt 2 Starts"]
    A2 --> ASucceeds["Job A Succeeds"]
    ASucceeds --> BReady["Job B becomes ready & executes"]
```

- **Key Rule**: Job B does **not** execute after Job A's temporary failure. Job B becomes eligible only when Job A eventually succeeds.

### Permanent Failure & Skip Propagation

If Job A exhausts all retries:
1. Job A transitions to `failed`.
2. `propagateSkip('A')` executes BFS traversal.
3. Job B (and dependent Job D) transition directly to `skipped`.

---

## 12. Design Decisions

| Decision | Technical Reason |
| :--- | :--- |
| **In-memory `Map` / `Set` Storage** | Enables $O(1)$ job record lookups and fast $O(1)$ set additions/checks for dependencies and dependents. |
| **Separate `GraphValidator` Utility** | Enforces single responsibility principle, decoupling graph inspection logic from execution runtime. |
| **Explicit 5-State Job Lifecycle** | Provides clear, non-ambiguous job states (`pending`, `running`, `succeeded`, `failed`, `skipped`) for querying and scheduling. |
| **Capacity-Releasing Backoff** | Immediately frees active execution slots during backoff delay so unrelated ready jobs can run without idle capacity loss. |
| **Exponential Backoff Formula** | Prevents thundering-herd resource contention by progressively widening retry intervals. |
| **Transitive BFS Failure Skipping** | Prevents scheduler deadlocks by eagerly marking unexecutable downstream branches as `skipped`. |
| **Zero External Scheduler Dependencies** | Lightweight implementation relying purely on native TypeScript and Node.js async primitives. |

---

## 13. Complexity

Let $V$ be the total number of registered jobs, and $E$ be the total number of directed dependency edges.

- **Graph & Cycle Validation**: $O(V + E)$ time complexity via DFS traversal; $O(V)$ auxiliary space for stack and visited tracking.
- **Job Readiness Evaluation**: $O(V \cdot D)$ worst-case per scheduling pass, where $D$ is max in-degree per job.
- **Failure Skip Propagation**: $O(V + E)$ time complexity via BFS traversal across downstream dependent nodes.
- **Memory Footprint**: $O(V + E)$ space to store adjacency maps (`dependencies` and `dependents`).

---

## 14. Production Evolution

This repository provides an in-memory job scheduler. For high-scale, distributed production environments, the architecture could evolve with:

- **Persistent Storage**: Database / Redis storage layer to persist job records across process restarts.
- **Distributed Locking**: Redlock or leader election to prevent duplicate execution across multiple worker instances.
- **Crash Recovery & Heartbeats**: Worker heartbeats and stale lock reclamation for orphaned jobs.
- **Job Timeouts & Cancellation**: `AbortSignal` integration for terminating stalled or runaway handlers.
- **Observability & Metrics**: Structured logging, Prometheus metrics, and OpenTelemetry distributed tracing.
- **Durable Message Queues**: Message broker integration (Kafka, SQS, RabbitMQ) for distributed job dispatching.

*Note: The items listed above represent architectural considerations for future distributed evolution and are not features of the current in-memory implementation.*

---

## 15. Video Walkthrough Order

1. **Problem Overview**: Briefly state what the scheduler does (DAG execution, bounded concurrency, retries, skip propagation).
2. **Dependency Graph**: Show the A -> B, C -> D diagram to explain prerequisite dependencies.
3. **High-Level Architecture**: Walk through the component flowchart (`JobScheduler`, `GraphValidator`, state maps, scheduling engine).
4. **State Lifecycle**: Explain the state diagram (`pending` -> `running` -> `succeeded` / `failed` / `skipped`).
5. **Concurrency Control**: Explain `maxConcurrency` and `activeExecutionCount` slot management.
6. **Retry & Backoff**: Detail retry semantics (`retries = 2` = 3 total attempts) and capacity release during backoff.
7. **Permanent Failure & Skipping**: Show how permanent failure triggers BFS skip propagation to prevent hanging jobs.
8. **Graph Validation**: Demonstrate pre-flight cycle detection (`A -> B -> C -> A`) via DFS.
9. **Automated Test Suite**: Highlight unit test coverage for concurrency, retries, and failure scenarios.
10. **Production Considerations**: Briefly outline distributed persistence and locking evolution steps.
