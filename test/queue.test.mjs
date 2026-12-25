import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

const at = (day, hour = 0) => Date.UTC(2027, 0, day, hour);

test('deduplicates only within the same workspace and preserves the original row', async () => {
  const queue = createQueue({ dailyLimit: 5, publish: async () => {} });
  const first = queue.enqueue({ workspaceId: 'a', requestId: 'shared', destination: 'one', scheduledAt: at(5, 10) });
  const replay = queue.enqueue({ workspaceId: 'a', requestId: 'shared', destination: 'changed', scheduledAt: at(5, 12) });
  const otherWorkspace = queue.enqueue({ workspaceId: 'b', requestId: 'shared', destination: 'two', scheduledAt: at(5, 11) });

  assert.deepEqual(replay, first);
  assert.notEqual(otherWorkspace.id, first.id);
  assert.equal(queue.list().length, 2);

  await queue.processDue(at(5, 11));
  const sentReplay = queue.enqueue({ workspaceId: 'a', requestId: 'shared', destination: 'changed-again', scheduledAt: at(5, 13) });
  assert.equal(sentReplay.status, 'sent');
  assert.equal(sentReplay.destination, 'one');
  assert.equal(sentReplay.scheduledAt, at(5, 10));

  const cancelled = queue.enqueue({ workspaceId: 'a', requestId: 'cancelled', destination: 'cancel-me', scheduledAt: at(5, 10) });
  assert.equal(queue.cancel(cancelled.id), true);
  const cancelledReplay = queue.enqueue({ workspaceId: 'a', requestId: 'cancelled', destination: 'changed', scheduledAt: at(5, 14) });
  assert.equal(cancelledReplay.status, 'cancelled');
  assert.equal(cancelledReplay.destination, 'cancel-me');
  assert.equal(cancelledReplay.scheduledAt, at(5, 10));
});

test('processes at-now jobs in scheduled and enqueue order, skipping future and cancelled jobs', async () => {
  const published = [];
  const queue = createQueue({ dailyLimit: 5, publish: async job => published.push(job.id) });
  const first = queue.enqueue({ workspaceId: 'a', requestId: 'one', destination: '1', scheduledAt: at(5, 10) });
  const second = queue.enqueue({ workspaceId: 'a', requestId: 'two', destination: '2', scheduledAt: at(5, 10) });
  const earlier = queue.enqueue({ workspaceId: 'a', requestId: 'three', destination: '3', scheduledAt: at(5, 9) });
  const future = queue.enqueue({ workspaceId: 'a', requestId: 'four', destination: '4', scheduledAt: at(5, 11) });
  const cancelled = queue.enqueue({ workspaceId: 'a', requestId: 'five', destination: '5', scheduledAt: at(5, 8) });

  assert.equal(queue.cancel(cancelled.id), true);
  await queue.processDue(at(5, 10));

  assert.deepEqual(published, [earlier.id, first.id, second.id]);
  assert.equal(queue.list().find(job => job.id === future.id).status, 'queued');
});

test('applies daily limits per workspace and UTC day', async () => {
  const published = [];
  const queue = createQueue({
    dailyLimit: 2,
    publish: async job => published.push(`${job.workspaceId}:${job.requestId}`),
  });
  queue.enqueue({ workspaceId: 'a', requestId: 'a1', destination: '1', scheduledAt: at(5, 9) });
  queue.enqueue({ workspaceId: 'a', requestId: 'a2', destination: '2', scheduledAt: at(5, 9) });
  queue.enqueue({ workspaceId: 'a', requestId: 'a3', destination: '3', scheduledAt: at(5, 9) });
  queue.enqueue({ workspaceId: 'b', requestId: 'b1', destination: '4', scheduledAt: at(5, 9) });

  await queue.processDue(at(5, 10));
  assert.deepEqual(published, ['a:a1', 'a:a2', 'b:b1']);

  await queue.processDue(at(5, 11));
  assert.equal(published.length, 3);
  assert.equal(queue.list().find(job => job.requestId === 'a3').status, 'queued');

  await queue.processDue(at(6, 10));
  assert.deepEqual(published.slice(-1), ['a:a3']);
});

test('records each rejection, fails on the third, clears errors on success, and continues', async () => {
  const calls = [];
  let rejected = 0;
  const queue = createQueue({
    dailyLimit: 5,
    publish: async job => {
      calls.push(job.id);
      if (job.requestId === 'retry') {
        rejected += 1;
        if (rejected === 1) throw new Error(`failure-${rejected}`);
      }
    },
  });
  const retry = queue.enqueue({ workspaceId: 'a', requestId: 'retry', destination: '1', scheduledAt: at(5, 9) });
  const later = queue.enqueue({ workspaceId: 'a', requestId: 'later', destination: '2', scheduledAt: at(5, 9) });

  await queue.processDue(at(5, 10));
  assert.deepEqual(calls, [retry.id, later.id]);
  assert.equal(queue.list().find(job => job.id === retry.id).status, 'queued');

  await queue.processDue(at(5, 11));
  assert.equal(queue.list().find(job => job.id === retry.id).status, 'sent');
  assert.equal(queue.list().find(job => job.id === retry.id).attempts, 2);
  assert.equal(queue.list().find(job => job.id === retry.id).lastError, null);
  assert.equal(queue.list().find(job => job.id === retry.id).sentAt, at(5, 11));

  let terminalCalls = 0;
  const alwaysFailQueue = createQueue({
    dailyLimit: 5,
    publish: async () => {
      terminalCalls += 1;
      throw new Error('rejected');
    },
  });
  const doomed = alwaysFailQueue.enqueue({ workspaceId: 'a', requestId: 'doomed', destination: '3', scheduledAt: at(5, 9) });
  await alwaysFailQueue.processDue(at(5, 10));
  await alwaysFailQueue.processDue(at(5, 10));
  await alwaysFailQueue.processDue(at(5, 10));
  await alwaysFailQueue.processDue(at(5, 10));
  const doomedRow = alwaysFailQueue.list().find(job => job.id === doomed.id);
  assert.equal(doomedRow.status, 'failed');
  assert.equal(doomedRow.attempts, 3);
  assert.equal(doomedRow.lastError, 'rejected');
  assert.equal(terminalCalls, 3);
});

test('serializes overlapping calls and prevents double publish or cancellation while sending', async () => {
  let release;
  let started;
  const startedPromise = new Promise(resolve => { started = resolve; });
  const published = [];
  const queue = createQueue({
    dailyLimit: 2,
    publish: async job => {
      published.push(job.id);
      started();
      await new Promise(resolve => { release = resolve; });
    },
  });
  const job = queue.enqueue({ workspaceId: 'a', requestId: 'one', destination: '1', scheduledAt: at(5, 9) });

  const first = queue.processDue(at(5, 10));
  await startedPromise;
  assert.equal(queue.list()[0].status, 'sending');
  assert.equal(queue.cancel(job.id), false);

  const second = queue.processDue(at(5, 11));
  release();
  await Promise.all([first, second]);

  assert.deepEqual(published, [job.id]);
  assert.equal(queue.list()[0].status, 'sent');
  assert.equal(queue.list()[0].attempts, 1);
});

test('does not publish a due job cancelled while another job is publishing', async () => {
  let release;
  let firstStarted;
  const started = new Promise(resolve => { firstStarted = resolve; });
  const published = [];
  const queue = createQueue({
    dailyLimit: 5,
    publish: async job => {
      published.push(job.id);
      if (job.requestId === 'first') {
        firstStarted();
        await new Promise(resolve => { release = resolve; });
      }
    },
  });
  const first = queue.enqueue({ workspaceId: 'a', requestId: 'first', destination: '1', scheduledAt: at(5, 9) });
  const second = queue.enqueue({ workspaceId: 'a', requestId: 'second', destination: '2', scheduledAt: at(5, 10) });

  const processing = queue.processDue(at(5, 10));
  await started;
  assert.equal(queue.cancel(second.id), true);
  release();
  await processing;

  assert.deepEqual(published, [first.id]);
  assert.equal(queue.list().find(job => job.id === second.id).status, 'cancelled');
});

test('returns detached snapshots and protects cancellation from mutation races', () => {
  const queue = createQueue({ dailyLimit: 2, publish: async () => {} });
  const first = queue.enqueue({ workspaceId: 'a', requestId: 'one', destination: '1', scheduledAt: at(5, 9) });
  first.destination = 'changed';

  const replay = queue.enqueue({ workspaceId: 'a', requestId: 'one', destination: 'changed', scheduledAt: at(5, 12) });
  assert.equal(replay.destination, '1');
  assert.equal(replay.scheduledAt, at(5, 9));

  const snapshot = queue.list();
  snapshot[0].status = 'cancelled';
  assert.equal(queue.list()[0].status, 'queued');
});

test('failed attempts consume no daily quota', async () => {
  const published = [];
  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => {
      if (job.requestId === 'bad') throw new Error('bad');
      published.push(job.requestId);
    },
  });
  const bad = queue.enqueue({ workspaceId: 'a', requestId: 'bad', destination: '1', scheduledAt: at(5, 9) });
  queue.enqueue({ workspaceId: 'a', requestId: 'good', destination: '2', scheduledAt: at(5, 9) });

  await assert.doesNotReject(queue.processDue(at(5, 10)));
  assert.deepEqual(published, ['good']);
  const badRow = queue.list().find(job => job.id === bad.id);
  assert.equal(badRow.status, 'queued');
  assert.equal(badRow.attempts, 1);
});

test('overlapping calls retry a rejection and share the daily quota', async () => {
  let release;
  let firstStarted;
  const started = new Promise(resolve => { firstStarted = resolve; });
  const calls = [];
  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => {
      calls.push(job.requestId);
      if (job.attempts === 1) {
        firstStarted();
        await new Promise(resolve => { release = resolve; });
        throw new Error('rejected');
      }
    },
  });
  const retry = queue.enqueue({ workspaceId: 'a', requestId: 'retry', destination: '1', scheduledAt: at(5, 9) });

  const first = queue.processDue(at(5, 10));
  await started;
  const second = queue.processDue(at(5, 11));
  const later = queue.enqueue({ workspaceId: 'a', requestId: 'later', destination: '2', scheduledAt: at(5, 11) });
  release();
  await Promise.all([first, second]);

  assert.deepEqual(calls, ['retry', 'retry']);
  const retryRow = queue.list().find(job => job.id === retry.id);
  const laterRow = queue.list().find(job => job.id === later.id);
  assert.equal(retryRow.status, 'sent');
  assert.equal(retryRow.attempts, 2);
  assert.equal(retryRow.sentAt, at(5, 11));
  assert.equal(retryRow.lastError, null);
  assert.equal(laterRow.status, 'queued');
});
