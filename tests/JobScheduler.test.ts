import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { JobScheduler } from '../src/JobScheduler.js';

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe('JobScheduler', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  // 1. Executes a single job
  it('1. executes a single job', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 2 });
    let executed = false;

    scheduler.addJob('job1', async () => {
      executed = true;
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(executed).toBe(true);
    expect(scheduler.getStatus('job1')).toBe('succeeded');
  });

  // 2. Executes independent jobs
  it('2. executes independent jobs', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 2 });
    const completed: string[] = [];

    scheduler.addJob('job1', async () => {
      completed.push('job1');
    });
    scheduler.addJob('job2', async () => {
      completed.push('job2');
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(completed).toContain('job1');
    expect(completed).toContain('job2');
    expect(scheduler.getStatus('job1')).toBe('succeeded');
    expect(scheduler.getStatus('job2')).toBe('succeeded');
  });

  // 3. Respects maximum concurrency
  it('3. respects maximum concurrency', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 2 });
    let activeJobs = 0;
    let maxObservedConcurrency = 0;

    const createJobHandler = () => async () => {
      activeJobs++;
      maxObservedConcurrency = Math.max(maxObservedConcurrency, activeJobs);
      await delay(50);
      activeJobs--;
    };

    scheduler.addJob('j1', createJobHandler());
    scheduler.addJob('j2', createJobHandler());
    scheduler.addJob('j3', createJobHandler());
    scheduler.addJob('j4', createJobHandler());

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(maxObservedConcurrency).toBeLessThanOrEqual(2);
    expect(scheduler.getAllStatuses()).toEqual({
      j1: 'succeeded',
      j2: 'succeeded',
      j3: 'succeeded',
      j4: 'succeeded',
    });
  });

  // 4. Child waits for dependency
  it('4. child waits for dependency', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 2 });
    const executionOrder: string[] = [];

    scheduler.addJob('parent', async () => {
      await delay(20);
      executionOrder.push('parent');
    });

    scheduler.addJob(
      'child',
      async () => {
        executionOrder.push('child');
      },
      ['parent']
    );

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(executionOrder).toEqual(['parent', 'child']);
  });

  // 5. Job with multiple dependencies waits for all of them
  it('5. job with multiple dependencies waits for all of them', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 3 });
    const executionOrder: string[] = [];

    scheduler.addJob('depA', async () => {
      await delay(30);
      executionOrder.push('depA');
    });

    scheduler.addJob('depB', async () => {
      await delay(10);
      executionOrder.push('depB');
    });

    scheduler.addJob(
      'target',
      async () => {
        executionOrder.push('target');
      },
      ['depA', 'depB']
    );

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(executionOrder.indexOf('target')).toBeGreaterThan(
      executionOrder.indexOf('depA')
    );
    expect(executionOrder.indexOf('target')).toBeGreaterThan(
      executionOrder.indexOf('depB')
    );
  });

  // 6. Multiple jobs can share the same dependency
  it('6. multiple jobs can share the same dependency', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 3 });
    const completed: string[] = [];

    scheduler.addJob('shared', async () => {
      completed.push('shared');
    });

    scheduler.addJob(
      'child1',
      async () => {
        completed.push('child1');
      },
      ['shared']
    );

    scheduler.addJob(
      'child2',
      async () => {
        completed.push('child2');
      },
      ['shared']
    );

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(completed[0]).toBe('shared');
    expect(completed).toContain('child1');
    expect(completed).toContain('child2');
  });

  // 7. Successful job is not retried
  it('7. successful job is not retried', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1, defaultRetries: 3 });
    let runCount = 0;

    scheduler.addJob('job1', async () => {
      runCount++;
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(runCount).toBe(1);
    expect(scheduler.getStatus('job1')).toBe('succeeded');
  });

  // 8. Failed job retries
  it('8. failed job retries', async () => {
    const scheduler = new JobScheduler({
      maxConcurrency: 1,
      defaultRetries: 2,
      baseBackoffMs: 10,
    });
    let attempts = 0;

    scheduler.addJob('flaky', async () => {
      attempts++;
      throw new Error('Transient failure');
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    // 1 initial attempt + 2 retries = 3 attempts total
    expect(attempts).toBe(3);
    expect(scheduler.getStatus('flaky')).toBe('failed');
  });

  // 9. Retry can eventually succeed
  it('9. retry can eventually succeed', async () => {
    const scheduler = new JobScheduler({
      maxConcurrency: 1,
      defaultRetries: 2,
      baseBackoffMs: 10,
    });
    let attempts = 0;

    scheduler.addJob('flaky', async () => {
      attempts++;
      if (attempts < 3) {
        throw new Error('Temporary failure');
      }
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(attempts).toBe(3);
    expect(scheduler.getStatus('flaky')).toBe('succeeded');
  });

  // 10. Exponential backoff is applied
  it('10. exponential backoff is applied', async () => {
    const scheduler = new JobScheduler({
      maxConcurrency: 1,
      defaultRetries: 2,
      baseBackoffMs: 100,
    });
    const timestamps: number[] = [];

    scheduler.addJob('backoffJob', async () => {
      timestamps.push(Date.now());
      throw new Error('Fail always');
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(timestamps).toHaveLength(3);
    // Retry 1 delay: 100ms * 2^0 = 100ms
    // Retry 2 delay: 100ms * 2^1 = 200ms
    const delay1 = timestamps[1]! - timestamps[0]!;
    const delay2 = timestamps[2]! - timestamps[1]!;
    expect(delay1).toBe(100);
    expect(delay2).toBe(200);
  });

  // 11. Dependent job does not start after a temporary first failure
  it('11. dependent job does not start after a temporary first failure', async () => {
    const scheduler = new JobScheduler({
      maxConcurrency: 2,
      defaultRetries: 2,
      baseBackoffMs: 50,
    });
    let dependentRanDuringBackoff = false;
    let parentAttempts = 0;

    scheduler.addJob('parent', async () => {
      parentAttempts++;
      if (parentAttempts === 1) {
        throw new Error('First attempt failed');
      }
    });

    scheduler.addJob(
      'dependent',
      async () => {
        if (parentAttempts < 2) {
          dependentRanDuringBackoff = true;
        }
      },
      ['parent']
    );

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(dependentRanDuringBackoff).toBe(false);
    expect(scheduler.getStatus('parent')).toBe('succeeded');
    expect(scheduler.getStatus('dependent')).toBe('succeeded');
  });

  // 12. Dependent starts after dependency succeeds on retry
  it('12. dependent starts after dependency succeeds on retry', async () => {
    const scheduler = new JobScheduler({
      maxConcurrency: 2,
      defaultRetries: 1,
      baseBackoffMs: 20,
    });
    let parentAttempts = 0;
    let dependentExecuted = false;

    scheduler.addJob('parent', async () => {
      parentAttempts++;
      if (parentAttempts === 1) {
        throw new Error('Fail attempt 1');
      }
    });

    scheduler.addJob(
      'dependent',
      async () => {
        dependentExecuted = true;
      },
      ['parent']
    );

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(parentAttempts).toBe(2);
    expect(dependentExecuted).toBe(true);
    expect(scheduler.getStatus('dependent')).toBe('succeeded');
  });

  // 13. Retries exhausted results in failed status
  it('13. retries exhausted results in failed status', async () => {
    const scheduler = new JobScheduler({
      maxConcurrency: 1,
      defaultRetries: 1,
      baseBackoffMs: 10,
    });

    scheduler.addJob('job1', async () => {
      throw new Error('Fatal');
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(scheduler.getStatus('job1')).toBe('failed');
  });

  // 14. Direct dependent becomes skipped
  it('14. direct dependent becomes skipped', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1, defaultRetries: 0 });

    scheduler.addJob('A', async () => {
      throw new Error('A failed');
    });

    scheduler.addJob('B', async () => {}, ['A']);

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(scheduler.getStatus('A')).toBe('failed');
    expect(scheduler.getStatus('B')).toBe('skipped');
  });

  // 15. Transitive dependent becomes skipped
  it('15. transitive dependent becomes skipped', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1, defaultRetries: 0 });

    scheduler.addJob('A', async () => {
      throw new Error('A failed');
    });
    scheduler.addJob('B', async () => {}, ['A']);
    scheduler.addJob('C', async () => {}, ['B']);

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(scheduler.getStatus('A')).toBe('failed');
    expect(scheduler.getStatus('B')).toBe('skipped');
    expect(scheduler.getStatus('C')).toBe('skipped');
  });

  // 16. Independent branch continues after another branch fails
  it('16. independent branch continues after another branch fails', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 2, defaultRetries: 0 });
    let independentExecuted = false;

    scheduler.addJob('failingBranch', async () => {
      throw new Error('Branch 1 failed');
    });
    scheduler.addJob('dependentOfFailing', async () => {}, ['failingBranch']);

    scheduler.addJob('independentBranch', async () => {
      independentExecuted = true;
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(independentExecuted).toBe(true);
    expect(scheduler.getStatus('failingBranch')).toBe('failed');
    expect(scheduler.getStatus('dependentOfFailing')).toBe('skipped');
    expect(scheduler.getStatus('independentBranch')).toBe('succeeded');
  });

  // 17. Shared dependency graph behaves correctly
  it('17. shared dependency graph behaves correctly', async () => {
    // A -> D, B -> D. A fails permanently, B succeeds. D must be skipped because A failed.
    const scheduler = new JobScheduler({ maxConcurrency: 2, defaultRetries: 0 });
    let bRan = false;

    scheduler.addJob('A', async () => {
      throw new Error('A failed');
    });
    scheduler.addJob('B', async () => {
      bRan = true;
    });
    scheduler.addJob('D', async () => {}, ['A', 'B']);

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(bRan).toBe(true);
    expect(scheduler.getStatus('A')).toBe('failed');
    expect(scheduler.getStatus('B')).toBe('succeeded');
    expect(scheduler.getStatus('D')).toBe('skipped');
  });

  // 18. getStatus returns pending before run
  it('18. getStatus returns pending before run', () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1 });
    scheduler.addJob('job1', async () => {});

    expect(scheduler.getStatus('job1')).toBe('pending');
  });

  // 19. getStatus returns running during execution
  it('19. getStatus returns running during execution', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1 });
    let statusDuringExecution: string = '';

    scheduler.addJob('job1', async () => {
      statusDuringExecution = scheduler.getStatus('job1');
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(statusDuringExecution).toBe('running');
  });

  // 20. getStatus returns succeeded after completion
  it('20. getStatus returns succeeded after completion', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1 });
    scheduler.addJob('job1', async () => {});

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(scheduler.getStatus('job1')).toBe('succeeded');
  });

  // 21. Skipped status is queryable
  it('21. skipped status is queryable', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1, defaultRetries: 0 });
    scheduler.addJob('A', async () => {
      throw new Error('Failed');
    });
    scheduler.addJob('B', async () => {}, ['A']);

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(scheduler.getStatus('B')).toBe('skipped');
    expect(scheduler.getAllStatuses()).toEqual({
      A: 'failed',
      B: 'skipped',
    });
  });

  // 22. Duplicate job ID is rejected
  it('22. duplicate job ID is rejected', () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1 });
    scheduler.addJob('job1', async () => {});

    expect(() => {
      scheduler.addJob('job1', async () => {});
    }).toThrow('Job "job1" already exists.');
  });

  // 23. Unknown dependency is rejected
  it('23. unknown dependency is rejected', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1 });
    scheduler.addJob('job1', async () => {}, ['ghostJob']);

    await expect(scheduler.run()).rejects.toThrow(
      'Job "job1" depends on unknown job "ghostJob".'
    );
  });

  // 24. Self dependency is rejected
  it('24. self dependency is rejected', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1 });
    scheduler.addJob('job1', async () => {}, ['job1']);

    await expect(scheduler.run()).rejects.toThrow(
      'Job "job1" cannot depend on itself.'
    );
  });

  // 25. Circular dependency is rejected
  it('25. circular dependency is rejected', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 1 });
    scheduler.addJob('A', async () => {}, ['B']);
    scheduler.addJob('B', async () => {}, ['C']);
    scheduler.addJob('C', async () => {}, ['A']);

    await expect(scheduler.run()).rejects.toThrow(
      'Dependency cycle detected: A -> B -> C -> A'
    );
  });

  // 26. Invalid maxConcurrency is rejected
  it('26. invalid maxConcurrency is rejected', () => {
    expect(() => new JobScheduler({ maxConcurrency: 0 })).toThrow(
      'maxConcurrency must be greater than 0.'
    );
    expect(() => new JobScheduler({ maxConcurrency: -2 })).toThrow(
      'maxConcurrency must be greater than 0.'
    );
    expect(() => new JobScheduler({ maxConcurrency: 1.5 })).toThrow(
      'maxConcurrency must be greater than 0.'
    );
  });

  // 27. Concurrent job count never exceeds configured maximum
  it('27. concurrent job count never exceeds configured maximum', async () => {
    const maxConcurrency = 3;
    const scheduler = new JobScheduler({ maxConcurrency });
    let currentConcurrent = 0;
    let maxObserved = 0;

    for (let i = 0; i < 20; i++) {
      scheduler.addJob(`job_${i}`, async () => {
        currentConcurrent++;
        maxObserved = Math.max(maxObserved, currentConcurrent);
        await delay(Math.floor(Math.random() * 20) + 10);
        currentConcurrent--;
      });
    }

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(maxObserved).toBeLessThanOrEqual(maxConcurrency);
  });

  // 28. Retry waiting does not consume an active execution slot
  it('28. retry waiting does not consume an active execution slot', async () => {
    const scheduler = new JobScheduler({
      maxConcurrency: 1,
      defaultRetries: 1,
      baseBackoffMs: 200,
    });
    const executionOrder: string[] = [];

    // Job A fails on attempt 1, enters 200ms backoff
    scheduler.addJob('A', async () => {
      executionOrder.push('A_attempt');
      if (executionOrder.filter((item) => item === 'A_attempt').length === 1) {
        throw new Error('A failed attempt 1');
      }
    });

    // Job B is independent. Since maxConcurrency = 1, B can ONLY execute while A is waiting for backoff!
    scheduler.addJob('B', async () => {
      executionOrder.push('B');
    });

    const runPromise = scheduler.run();
    await vi.runAllTimersAsync();
    await runPromise;

    expect(executionOrder).toEqual(['A_attempt', 'B', 'A_attempt']);
    expect(scheduler.getStatus('A')).toBe('succeeded');
    expect(scheduler.getStatus('B')).toBe('succeeded');
  });

  // 29. run() does not complete before pending retries finish
  it('29. run() does not complete before pending retries finish', async () => {
    const scheduler = new JobScheduler({
      maxConcurrency: 1,
      defaultRetries: 1,
      baseBackoffMs: 100,
    });
    let completed = false;
    let attempts = 0;

    scheduler.addJob('flaky', async () => {
      attempts++;
      if (attempts === 1) {
        throw new Error('First try fails');
      }
    });

    const runPromise = scheduler.run().then(() => {
      completed = true;
    });

    // Advance 50ms (before 100ms backoff completes)
    await vi.advanceTimersByTimeAsync(50);
    expect(completed).toBe(false);

    // Advance remaining 50ms (total 110ms)
    await vi.advanceTimersByTimeAsync(60);
    await runPromise;

    expect(completed).toBe(true);
    expect(scheduler.getStatus('flaky')).toBe('succeeded');
  });

  // 30. Empty scheduler run completes safely
  it('30. empty scheduler run completes safely', async () => {
    const scheduler = new JobScheduler({ maxConcurrency: 2 });
    await expect(scheduler.run()).resolves.toBeUndefined();
  });

  // 31. Invalid baseBackoffMs is rejected
  it('31. invalid baseBackoffMs is rejected', () => {
    expect(
      () => new JobScheduler({ maxConcurrency: 1, baseBackoffMs: Number.NaN })
    ).toThrow('baseBackoffMs must be a finite non-negative number.');
    expect(
      () => new JobScheduler({ maxConcurrency: 1, baseBackoffMs: Infinity })
    ).toThrow('baseBackoffMs must be a finite non-negative number.');
    expect(
      () => new JobScheduler({ maxConcurrency: 1, baseBackoffMs: -Infinity })
    ).toThrow('baseBackoffMs must be a finite non-negative number.');
    expect(
      () => new JobScheduler({ maxConcurrency: 1, baseBackoffMs: -50 })
    ).toThrow('baseBackoffMs must be a finite non-negative number.');
  });
});
