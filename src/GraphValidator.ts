import { InternalJobRecord, SchedulerOptions } from './types.js';

export class GraphValidator {
  /**
   * Validates scheduler initialization options.
   * Throws an Error if any option is invalid.
   */
  public static validateSchedulerOptions(options: SchedulerOptions): void {
    if (
      typeof options.maxConcurrency !== 'number' ||
      !Number.isInteger(options.maxConcurrency) ||
      options.maxConcurrency <= 0
    ) {
      throw new Error('maxConcurrency must be greater than 0.');
    }

    if (
      options.defaultRetries !== undefined &&
      (typeof options.defaultRetries !== 'number' ||
        !Number.isInteger(options.defaultRetries) ||
        options.defaultRetries < 0)
    ) {
      throw new Error('defaultRetries must be a non-negative integer.');
    }

    if (
      options.baseBackoffMs !== undefined &&
      (typeof options.baseBackoffMs !== 'number' ||
        !Number.isFinite(options.baseBackoffMs) ||
        options.baseBackoffMs < 0)
    ) {
      throw new Error('baseBackoffMs must be a finite non-negative number.');
    }
  }

  /**
   * Validates per-job options upon job registration.
   */
  public static validateJobOptions(retries?: number): void {
    if (
      retries !== undefined &&
      (typeof retries !== 'number' ||
        !Number.isInteger(retries) ||
        retries < 0)
    ) {
      throw new Error('retries must be a non-negative integer.');
    }
  }

  /**
   * Validates the complete dependency graph prior to execution.
   * Checks for unknown dependencies, self-dependencies, and circular dependencies.
   */
  public static validateGraph(jobRecords: Map<string, InternalJobRecord>): void {
    // 1. Check for unknown dependencies and self-dependencies
    for (const [jobId, record] of jobRecords) {
      for (const dependencyId of record.dependencies) {
        if (dependencyId === jobId) {
          throw new Error(`Job "${jobId}" cannot depend on itself.`);
        }

        if (!jobRecords.has(dependencyId)) {
          throw new Error(
            `Job "${jobId}" depends on unknown job "${dependencyId}".`
          );
        }
      }
    }

    // 2. Detect dependency cycles using DFS stack-based path tracing
    const visitedState = new Map<string, 'UNVISITED' | 'VISITING' | 'VISITED'>();
    for (const jobId of jobRecords.keys()) {
      visitedState.set(jobId, 'UNVISITED');
    }

    const dfsPath: string[] = [];

    const detectCycleDfs = (currentId: string): void => {
      visitedState.set(currentId, 'VISITING');
      dfsPath.push(currentId);

      const record = jobRecords.get(currentId);
      if (record) {
        for (const dependencyId of record.dependencies) {
          const state = visitedState.get(dependencyId);

          if (state === 'VISITING') {
            // Cycle detected! Extract exact cycle path slice
            const cycleStartIndex = dfsPath.indexOf(dependencyId);
            const cyclePath = [...dfsPath.slice(cycleStartIndex), dependencyId];
            throw new Error(
              `Dependency cycle detected: ${cyclePath.join(' -> ')}`
            );
          }

          if (state === 'UNVISITED') {
            detectCycleDfs(dependencyId);
          }
        }
      }

      dfsPath.pop();
      visitedState.set(currentId, 'VISITED');
    };

    for (const jobId of jobRecords.keys()) {
      if (visitedState.get(jobId) === 'UNVISITED') {
        detectCycleDfs(jobId);
      }
    }
  }
}
