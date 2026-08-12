/**
 * Exact statuses supported by the JobScheduler.
 */
export type JobStatus =
  | 'pending'
  | 'running'
  | 'succeeded'
  | 'failed'
  | 'skipped';

/**
 * Asynchronous job handler function signature.
 */
export type JobHandler = () => Promise<void>;

/**
 * Configuration options for initializing the JobScheduler instance.
 */
export interface SchedulerOptions {
  /** Maximum number of jobs that may actively execute at the same time. Must be > 0. */
  maxConcurrency: number;

  /** Default maximum retries per job if not overridden in JobOptions. Defaults to 0. */
  defaultRetries?: number;

  /** Base backoff duration in milliseconds for exponential retry delay. Defaults to 100ms. */
  baseBackoffMs?: number;
}

/**
 * Per-job execution options.
 */
export interface JobOptions {
  /** Maximum retry attempts for this job. If specified, overrides scheduler defaultRetries. */
  retries?: number;
}

/**
 * Internal tracking record for a job registered in the JobScheduler.
 * Tracks dependency relationships, statuses, and retry attempt indices.
 */
export interface InternalJobRecord {
  readonly id: string;
  readonly handler: JobHandler;
  /** Set of job IDs that this job directly depends upon. */
  readonly dependencies: Set<string>;
  /** Set of job IDs that directly depend upon this job. */
  readonly dependents: Set<string>;
  /** Current job status. */
  status: JobStatus;
  /** Maximum number of retries allowed for this job. */
  readonly maxRetries: number;
  /**
   * Number of retries attempted so far (0 for initial run).
   * maxRetries = 2 means 1 initial attempt + 2 retries = 3 total attempts maximum.
   */
  retryAttemptIndex: number;
  /** Whether the job is currently waiting for backoff timer to expire after a failed attempt. */
  isWaitingBackoff: boolean;
}
