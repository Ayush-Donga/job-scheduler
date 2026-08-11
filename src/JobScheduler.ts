import { GraphValidator } from './GraphValidator.js';
import {
  InternalJobRecord,
  JobHandler,
  JobOptions,
  JobStatus,
  SchedulerOptions,
} from './types.js';

/**
 * JobScheduler manages asynchronous jobs with dependency graphs, max concurrency,
 * exponential backoff retries, failure skip propagation, and status reporting.
 */
export class JobScheduler {
  private readonly maxConcurrency: number;
  private readonly defaultRetries: number;
  private readonly baseBackoffMs: number;

  private readonly jobRecords: Map<string, InternalJobRecord> = new Map();
  private activeExecutionCount: number = 0;
  private isRunning: boolean = false;

  private resolveCompletion: (() => void) | null = null;
  private activeTimers: Set<ReturnType<typeof setTimeout>> = new Set();

  constructor(options: SchedulerOptions) {
    GraphValidator.validateSchedulerOptions(options);

    this.maxConcurrency = options.maxConcurrency;
    this.defaultRetries = options.defaultRetries ?? 0;
    this.baseBackoffMs = options.baseBackoffMs ?? 100;
  }

  /**
   * Registers a job with the scheduler.
   * Must be called before `run()`.
   */
  public addJob(
    id: string,
    handler: JobHandler,
    dependencies: string[] = [],
    options?: JobOptions
  ): void {
    if (this.isRunning) {
      throw new Error('Cannot add jobs while scheduler is running.');
    }

    if (this.jobRecords.has(id)) {
      throw new Error(`Job "${id}" already exists.`);
    }

    GraphValidator.validateJobOptions(options?.retries);

    const maxRetries = options?.retries ?? this.defaultRetries;

    const record: InternalJobRecord & { isWaitingBackoff: boolean } = {
      id,
      handler,
      dependencies: new Set(dependencies),
      dependents: new Set(),
      status: 'pending',
      maxRetries,
      retryAttemptIndex: 0,
      isWaitingBackoff: false,
    };

    this.jobRecords.set(id, record);
  }

  /**
   * Runs the scheduler, executing jobs according to dependency order and concurrency limits.
   * Returns a promise that resolves when all registered jobs reach a terminal state
   * ('succeeded', 'failed', or 'skipped').
   */
  public async run(): Promise<void> {
    if (this.isRunning) {
      throw new Error('Scheduler is already running.');
    }

    // Build reciprocal dependent links
    this.buildDependentsGraph();

    // Validate dependency integrity and check for cycles
    GraphValidator.validateGraph(this.jobRecords);

    // If there are no jobs, complete immediately
    if (this.jobRecords.size === 0) {
      return;
    }

    this.isRunning = true;

    return new Promise<void>((resolve) => {
      this.resolveCompletion = resolve;

      // Kick off processing
      this.processNext();
    });
  }

  /**
   * Retrieves the current status of a registered job.
   */
  public getStatus(id: string): JobStatus {
    const record = this.jobRecords.get(id);
    if (!record) {
      throw new Error(`Job "${id}" does not exist.`);
    }
    return record.status;
  }

  /**
   * Retrieves a snapshot map of all registered job IDs and their current statuses.
   */
  public getAllStatuses(): Record<string, JobStatus> {
    const statuses: Record<string, JobStatus> = {};
    for (const [id, record] of this.jobRecords) {
      statuses[id] = record.status;
    }
    return statuses;
  }

  /**
   * Cross-links dependent relationships in the job graph.
   */
  private buildDependentsGraph(): void {
    for (const [jobId, record] of this.jobRecords) {
      for (const dependencyId of record.dependencies) {
        const dependencyRecord = this.jobRecords.get(dependencyId);
        if (dependencyRecord) {
          dependencyRecord.dependents.add(jobId);
        }
      }
    }
  }

  /**
   * Schedules ready jobs up to the configured maximum concurrency limit.
   */
  private processNext(): void {
    if (!this.isRunning) {
      return;
    }

    while (this.activeExecutionCount < this.maxConcurrency) {
      const nextReadyRecord = this.findNextReadyJob();
      if (!nextReadyRecord) {
        break;
      }

      nextReadyRecord.status = 'running';
      this.activeExecutionCount++;

      // Launch execution asynchronously
      void this.executeJob(nextReadyRecord);
    }

    this.checkCompletion();
  }

  /**
   * Finds a job in 'pending' status whose dependencies have all succeeded and is not waiting on backoff.
   */
  private findNextReadyJob(): (InternalJobRecord & { isWaitingBackoff: boolean }) | null {
    for (const record of this.jobRecords.values()) {
      const jobWithBackoff = record as InternalJobRecord & { isWaitingBackoff: boolean };

      if (jobWithBackoff.status !== 'pending' || jobWithBackoff.isWaitingBackoff) {
        continue;
      }

      // Check if all dependencies have succeeded
      const allDependenciesSucceeded = Array.from(jobWithBackoff.dependencies).every(
        (dependencyId) => {
          const depRecord = this.jobRecords.get(dependencyId);
          return depRecord !== undefined && depRecord.status === 'succeeded';
        }
      );

      if (allDependenciesSucceeded) {
        return jobWithBackoff;
      }
    }

    return null;
  }

  /**
   * Executes a job handler and manages completion or failure.
   */
  private async executeJob(
    record: InternalJobRecord & { isWaitingBackoff: boolean }
  ): Promise<void> {
    try {
      await record.handler();
      record.status = 'succeeded';
      this.activeExecutionCount--;
      this.processNext();
    } catch (error) {
      this.handleJobFailure(record, error);
    }
  }

  /**
   * Handles job failure, managing exponential backoff retries and permanent failure propagation.
   */
  private handleJobFailure(
    record: InternalJobRecord & { isWaitingBackoff: boolean },
    _error: unknown
  ): void {
    // Release active concurrency slot immediately
    this.activeExecutionCount--;

    if (record.retryAttemptIndex < record.maxRetries) {
      record.retryAttemptIndex++;
      record.status = 'pending';
      record.isWaitingBackoff = true;

      // Formula: delay = baseBackoffMs * 2^(retryAttemptIndex - 1)
      const backoffExponent = record.retryAttemptIndex - 1;
      const delayMs = this.baseBackoffMs * Math.pow(2, backoffExponent);

      // Trigger processNext so another ready job can use the freed concurrency slot
      this.processNext();

      const timer = setTimeout(() => {
        this.activeTimers.delete(timer);
        record.isWaitingBackoff = false;
        this.processNext();
      }, delayMs);

      this.activeTimers.add(timer);
    } else {
      // Retries exhausted -> Permanent failure
      record.status = 'failed';
      this.propagateSkip(record.id);
      this.processNext();
    }
  }

  /**
   * Recursively propagates 'skipped' status to all direct and transitive dependents of a failed/skipped job.
   */
  private propagateSkip(failedJobId: string): void {
    const queue: string[] = [];
    const failedRecord = this.jobRecords.get(failedJobId);

    if (failedRecord) {
      queue.push(...Array.from(failedRecord.dependents));
    }

    while (queue.length > 0) {
      const dependentId = queue.shift()!;
      const dependentRecord = this.jobRecords.get(dependentId);

      if (dependentRecord && dependentRecord.status === 'pending') {
        dependentRecord.status = 'skipped';
        // Add dependents of this skipped job to queue for transitive propagation
        queue.push(...Array.from(dependentRecord.dependents));
      }
    }
  }

  /**
   * Checks if all registered jobs have reached terminal statuses ('succeeded', 'failed', or 'skipped').
   * If so, resolves the run() Promise and cleans up active state.
   */
  private checkCompletion(): void {
    if (!this.isRunning) {
      return;
    }

    let terminalCount = 0;
    for (const record of this.jobRecords.values()) {
      if (
        record.status === 'succeeded' ||
        record.status === 'failed' ||
        record.status === 'skipped'
      ) {
        terminalCount++;
      }
    }

    if (terminalCount === this.jobRecords.size) {
      // Clear any lingering timer references if any
      for (const timer of this.activeTimers) {
        clearTimeout(timer);
      }
      this.activeTimers.clear();

      this.isRunning = false;
      const resolve = this.resolveCompletion;
      this.resolveCompletion = null;
      resolve?.();
    }
  }
}
