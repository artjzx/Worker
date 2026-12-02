import test from 'node:test';
import assert from 'node:assert/strict';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mkdtempSync, rmSync } from 'node:fs';
import { MonitoringWorker, SqliteRepository, defaultConfig, type Video, type VideoSource, type ObjectStore, type Notifier } from '../worker.ts';

class Videos implements VideoSource {
  data = new Map<string, Video>();
  async listVideos(limit: number) { return [...this.data.values()].slice(0, limit); }
  async getVideo(id: string) { return this.data.get(id); }
}
class Store implements ObjectStore { keys = new Set<string>(); async exists(key: string) { return this.keys.has(key); } }
class Sender implements Notifier { messages: string[] = []; fail = false; async send(text: string) { if (this.fail) throw Error('offline'); this.messages.push(text); } }
const video = (id: string, status: string, updatedAt: number, extra: Partial<Video> = {}): Video => ({ id, status, updatedAt, attempt: 1, maxAttempts: 3, stage: 'transcoding', worker: 'worker-1', artifacts: {}, completedStages: [], ...extra });

function setup() {
  const dir = mkdtempSync(join(tmpdir(), 'monitor-worker-'));
  const repo = new SqliteRepository(join(dir, 'worker.sqlite'));
  const videos = new Videos(); const store = new Store(); const sender = new Sender();
  const worker = new MonitoringWorker({ ...defaultConfig, requiredFiles: [], reminderSeconds: 100 }, repo, videos, store, sender);
  return { dir, repo, videos, store, sender, worker };
}

test('failed event creates one incident and duplicate delivery does not duplicate alert', async () => {
  const s = setup();
  try {
    const event = { eventId: 'e1', type: 'processing.failed', videoId: 'v1', stage: 'transcoding' };
    await s.worker.handleEvent(event, 200); await s.worker.handleEvent(event, 201);
    assert.equal(s.repo.activeIncidents('v1').length, 1);
    assert.equal(s.repo.dueNotifications(201).length, 1);
  } finally { s.repo.close(); rmSync(s.dir, { recursive: true, force: true }); }
});

test('scheduled scan detects stuck videos without an event', async () => {
  const s = setup();
  try {
    s.videos.data.set('v2', video('v2', 'processing', 1));
    const worker = new MonitoringWorker({ ...defaultConfig, requiredFiles: [], processingTimeoutSeconds: 10 }, s.repo, s.videos, s.store, s.sender);
    assert.equal(await worker.scan(100), true);
    assert.equal(s.repo.activeIncidents('v2').some(x => x.kind === 'processing_timeout'), true);
  } finally { s.repo.close(); rmSync(s.dir, { recursive: true, force: true }); }
});

test('completed video without output gets an incident', async () => {
  const s = setup();
  try {
    await s.worker.inspect(video('v3', 'completed', 100), 101);
    assert.equal(s.repo.activeIncidents('v3').some(x => x.kind === 'output_missing'), true);
  } finally { s.repo.close(); rmSync(s.dir, { recursive: true, force: true }); }
});

test('resolved problem closes and adds recovery to outbox', async () => {
  const s = setup();
  try {
    await s.worker.handleEvent({ type: 'processing.failed', videoId: 'v4' }, 200);
    s.videos.data.set('v4', video('v4', 'completed', 201, { outputKey: 'out' })); s.store.keys.add('out');
    await s.worker.inspect(s.videos.data.get('v4')!, 202);
    assert.equal(s.repo.activeIncidents('v4').length, 0);
    assert.equal(s.repo.dueNotifications(202).some(x => x.text.includes('RECOVERED')), true);
  } finally { s.repo.close(); rmSync(s.dir, { recursive: true, force: true }); }
});

test('Telegram failure leaves notification retryable', async () => {
  const s = setup();
  try {
    await s.worker.handleEvent({ type: 'processing.failed', videoId: 'v5' }, 200);
    s.sender.fail = true; await s.worker.flushOutbox(200);
    assert.equal(s.repo.dueNotifications(200).length, 0);
    assert.equal(s.repo.dueNotifications(210).length, 1);
  } finally { s.repo.close(); rmSync(s.dir, { recursive: true, force: true }); }
});

test('object store outage does not create a missing-file issue', async () => {
  const s = setup();
  try {
    const broken: ObjectStore = { async exists() { throw Error('storage offline'); } };
    const worker = new MonitoringWorker({ ...defaultConfig, requiredFiles: [] }, s.repo, s.videos, broken, s.sender);
    await assert.rejects(worker.inspect(video('v6', 'completed', 100, { outputKey: 'out' }), 200));
    assert.equal(s.repo.activeIncidents('v6').length, 0);
  } finally { s.repo.close(); rmSync(s.dir, { recursive: true, force: true }); }
});
