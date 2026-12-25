# Findings

## Replay and scheduling

Enqueue the same `requestId` in two different workspaces

Each workspace should have its own job

Before the fix both workspaces could receive the same job

The queue now matches both `workspaceId` and `requestId`

The test checks separate workspaces and replay after sending or cancellation

Call `processDue` exactly at the scheduled time of a job

The due job should publish while future jobs remain queued

Before the fix jobs scheduled exactly at `now` were skipped

Cancelled jobs could also reach the publisher

The queue now uses `scheduledAt <= now` and checks queued status

The status is checked again before each publish

The scheduling test checks due jobs and excludes future and cancelled jobs

Jobs should follow scheduled time and original enqueue order

Stable sorting preserves enqueue order when scheduled times are equal

The scheduling test checks both earlier jobs and equal scheduled times

## Daily limits

Set `dailyLimit` to two and create three jobs in one workspace

Create another job in a different workspace

Each workspace should have its own daily limit

Before the fix one global count controlled all workspaces

The count also included successful jobs from previous days

The queue now counts successful publishes by workspace and UTC day

The supplied `now` determines the UTC day and `sentAt`

The test checks separate workspace limits and new daily capacity

Failed attempts should not consume daily capacity

Before the fix a rejected publish stopped other eligible jobs

The queue now records failures and continues processing

The failed quota test checks that rejected attempts consume no capacity

## Retries and errors

Reject a publish and allow a later attempt to succeed

The job should remain queued until success or its third failure

Before the fix a rejection stopped the processing call

The third failure also did not mark the job as failed

The queue now counts every publish attempt and records each rejection

After three failures the job becomes permanently failed

A successful attempt clears the previous `lastError`

The retry test checks attempts and status changes and error clearing

The fourth processing call confirms failed jobs cannot publish again

## Cancellation and snapshots

Cancel a queued job while another job is publishing

The queued job should cancel successfully

Cancelling a sending job should return false

Before the fix jobs remained queued during publishing

Cancelled jobs could also reach the publisher

The queue now sets sending status before calling the publisher

It checks queued status again before each attempt

The cancellation tests verify both situations

Changing a returned job should not change the stored job

The queue returns copies from `enqueue` and `list`

The snapshot test changes returned values and checks the stored values

## Overlapping calls

Call `processDue` again while another processing call is running

Both calls should complete without duplicate publishing

Before the fix overlapping calls could publish the same job twice

They could also exceed the daily limit

The queue now uses a promise chain to process calls in order

Each call keeps its own supplied `now` value

The overlap tests check duplicate publishing and shared daily limits

They also check retries after an earlier processing call fails to publish

## Tradeoff

The promise chain keeps the processing logic simple

A slow publisher delays later processing calls

This avoids extra locking logic but limits parallel processing

Vendor timeouts with unknown delivery outcomes are outside the exercise scope

## Tests and tools

Ran `npm test` and all 10 tests passed with zero failures

Used ChatGPT and Codex for debugging and implementation and testing

Verified the changes against README requirements and regression tests

No new dependencies were added