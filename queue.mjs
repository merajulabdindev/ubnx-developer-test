const MAX_ATTEMPTS = 3;

export function createQueue({ dailyLimit, publish }) {
  const jobs = [];
  const publishedByWorkspace = new Map();
  let nextId = 1;
  let processing = Promise.resolve();

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    const existing = jobs.find(job =>
      job.workspaceId === workspaceId && job.requestId === requestId
    );
    if (existing) return { ...existing };

    const job = {
      id: String(nextId++),
      workspaceId,
      requestId,
      destination,
      scheduledAt,
      status: 'queued',
      attempts: 0,
      sentAt: null,
      lastError: null,
    };
    jobs.push(job);
    return { ...job };
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (job?.status !== 'queued') return false;
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return jobs.map(job => ({ ...job }));
  }

  async function processPass(now) {
    const day = Math.floor(now / 86400000);
    const due = jobs
      .filter(job => job.status === 'queued' && job.scheduledAt <= now)
      .sort((a, b) => a.scheduledAt - b.scheduledAt);

    for (const job of due) {
      if (job.status !== 'queued') continue;
      let byDay = publishedByWorkspace.get(job.workspaceId);
      if (!byDay) {
        byDay = new Map();
        publishedByWorkspace.set(job.workspaceId, byDay);
      }
      const sent = byDay.get(day) || 0;
      if (sent >= dailyLimit) continue;

      job.status = 'sending';
      job.attempts += 1;
      try {
        await publish({ ...job });
        job.status = 'sent';
        job.sentAt = now;
        job.lastError = null;
        byDay.set(day, sent + 1);
      } catch (error) {
        job.lastError = error instanceof Error ? error.message : String(error);
        job.status = job.attempts >= MAX_ATTEMPTS ? 'failed' : 'queued';
      }
    }
  }

  function processDue(now) {
    const pass = processing.then(() => processPass(now));
    processing = pass.catch(() => {});
    return pass;
  }

  return { enqueue, cancel, list, processDue };
}
