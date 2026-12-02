import { DatabaseSync } from 'node:sqlite';

export type VideoStatus = 'queued' | 'processing' | 'failed' | 'completed' | string;
export interface Video {
  id: string;
  status: VideoStatus;
  updatedAt: number; // Unix seconds
  attempt: number;
  maxAttempts: number;
  stage: string;
  worker: string;
  sourceKey?: string;
  outputKey?: string;
  artifacts: Record<string, string | undefined>;
  completedStages: string[];
}
export interface VideoSource {
  listVideos(limit: number): Promise<Video[]>;
  getVideo(id: string): Promise<Video | undefined>;
}
export interface ObjectStore {
  // Implement with HEAD/metadata only; do not download the object.
  exists(key: string): Promise<boolean>;
}
export interface Notifier { send(message: string): Promise<void> }

export class TelegramNotifier implements Notifier {
  private token: string;
  private chatId: string;
  constructor(token: string, chatId: string) {
    if (!token || !chatId) throw new Error('Telegram token and chat ID are required');
    this.token = token; this.chatId = chatId;
  }
  async send(message: string): Promise<void> {
    const response = await fetch(`https://api.telegram.org/bot${this.token}/sendMessage`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ chat_id: this.chatId, text: message }),
      signal: AbortSignal.timeout(10000),
    });
    if (!response.ok) throw new Error(`Telegram HTTP error ${response.status}`);
    const result = await response.json() as { ok?: boolean };
    if (!result.ok) throw new Error('Telegram rejected the notification');
  }
}
export interface Config {
  batchSize: number;
  queuedTimeoutSeconds: number;
  processingTimeoutSeconds: number;
  reminderSeconds: number;
  maxAttempts: number;
  requiredFiles: string[];
  requiredStages: string[];
  lockSeconds: number;
}
export const defaultConfig: Config = {
  batchSize: 100, queuedTimeoutSeconds: 1800, processingTimeoutSeconds: 3600,
  reminderSeconds: 21600, maxAttempts: 3, requiredFiles: ['preview', 'metadata'],
  requiredStages: [], lockSeconds: 300,
};

export interface Incident { id: number; videoId: string; kind: string; details: string }
export interface OutboxItem { id: number; text: string; attempts: number }
export interface Repository {
  acquireScanLock(now: number, ttl: number): boolean;
  releaseScanLock(): void;
  recordProblem(videoId: string, kind: string, details: string, text: string, now: number, reminder: number): void;
  activeIncidents(videoId: string): Incident[];
  closeIncident(id: number, text: string, now: number): void;
  dueNotifications(now: number, limit?: number): OutboxItem[];
  markSent(id: number, now: number): void;
  retryLater(id: number, attempts: number, now: number): void;
}

// The small demo uses Node's built-in SQLite API. Production deployments can implement
// Repository with their existing shared SQL database and distributed lock.
export class SqliteRepository implements Repository {
  closeIncident(id: number, text: string, now: number): void {
  this.db.exec('BEGIN IMMEDIATE');

  try {
    const changed = this.db
      .prepare(
        'UPDATE incidents SET closed_at=?, updated_at=? WHERE id=? AND closed_at IS NULL'
      )
      .run(now, now, id);

    if (Number(changed.changes)) {
      this.db
        .prepare(
          'INSERT INTO outbox(incident_id,event,text,created_at,next_attempt_at) VALUES(?,?,?,?,?)'
        )
        .run(id, 'recovery', text, now, now);
    }

    this.db.exec('COMMIT');
  } catch (error) {
    this.db.exec('ROLLBACK');
    throw error;
  }
}
  private db: DatabaseSync;
  constructor(path: string) {
    this.db = new DatabaseSync(path);
    this.db.exec(`
      PRAGMA journal_mode=WAL;
      CREATE TABLE IF NOT EXISTS incidents (
        id INTEGER PRIMARY KEY, video_id TEXT NOT NULL, kind TEXT NOT NULL, details TEXT NOT NULL,
        opened_at REAL NOT NULL, updated_at REAL NOT NULL, last_notified_at REAL, closed_at REAL
      );
      CREATE UNIQUE INDEX IF NOT EXISTS one_open_incident
        ON incidents(video_id, kind) WHERE closed_at IS NULL;
      CREATE TABLE IF NOT EXISTS outbox (
        id INTEGER PRIMARY KEY, incident_id INTEGER NOT NULL, event TEXT NOT NULL, text TEXT NOT NULL,
        created_at REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at REAL NOT NULL,
        sent_at REAL, FOREIGN KEY(incident_id) REFERENCES incidents(id)
      );
      CREATE TABLE IF NOT EXISTS worker_lock (name TEXT PRIMARY KEY, expires_at REAL NOT NULL);
    `); 
    
  }
  close(): void { this.db.close(); }
  acquireScanLock(now: number, ttl: number): boolean {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const row = this.db.prepare("SELECT expires_at FROM worker_lock WHERE name='scan'").get() as { expires_at: number } | undefined;
      if (row && row.expires_at > now) { this.db.exec('COMMIT'); return false; }
      this.db.prepare("INSERT INTO worker_lock(name,expires_at) VALUES('scan',?) ON CONFLICT(name) DO UPDATE SET expires_at=excluded.expires_at").run(now + ttl);
      this.db.exec('COMMIT'); return true;
    } catch (error) { this.db.exec('ROLLBACK'); throw error; }
  }
  releaseScanLock(): void { this.db.prepare("DELETE FROM worker_lock WHERE name='scan'").run(); }
  recordProblem(videoId: string, kind: string, details: string, text: string, now: number, reminder: number): void {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const row = this.db.prepare('SELECT id,last_notified_at FROM incidents WHERE video_id=? AND kind=? AND closed_at IS NULL').get(videoId, kind) as { id: number; last_notified_at: number | null } | undefined;
      let incidentId: number; let notify = false;
      if (row) {
        incidentId = row.id;
        notify = row.last_notified_at === null || now - row.last_notified_at >= reminder;
        this.db.prepare('UPDATE incidents SET details=?,updated_at=?,last_notified_at=? WHERE id=?').run(details, now, notify ? now : row.last_notified_at, incidentId);
      } else {
        const result = this.db.prepare('INSERT INTO incidents(video_id,kind,details,opened_at,updated_at,last_notified_at) VALUES(?,?,?,?,?,?)').run(videoId, kind, details, now, now, now);
        incidentId = Number(result.lastInsertRowid); notify = true;
      }
      if (notify) this.db.prepare('INSERT INTO outbox(incident_id,event,text,created_at,next_attempt_at) VALUES(?,?,?,?,?)').run(incidentId, 'problem', text, now, now);
      this.db.exec('COMMIT');
    } catch (error) { this.db.exec('ROLLBACK'); throw error; }
  }
  activeIncidents(videoId: string): Incident[] {
  const rows = this.db
    .prepare(
      'SELECT id, video_id AS videoId, kind, details FROM incidents WHERE video_id=? AND closed_at IS NULL'
    )
    .all(videoId) as {
      id: number;
      videoId: string;
      kind: Incident['kind'];
      details: string;
    }[];

  return rows.map((row) => ({
    id: row.id,
    videoId: row.videoId,
    kind: row.kind,
    details: row.details,
  }));
}
  dueNotifications(now: number, limit = 100): OutboxItem[] {
  const rows = this.db
    .prepare(
      'SELECT id, text, attempts FROM outbox WHERE sent_at IS NULL AND next_attempt_at<=? ORDER BY id LIMIT ?'
    )
    .all(now, limit) as {
      id: number;
      text: string;
      attempts: number;
    }[];

  return rows.map((row) => ({
    id: row.id,
    text: row.text,
    attempts: row.attempts,
  }));
}
  markSent(id: number, now: number): void {
    this.db.prepare('UPDATE outbox SET sent_at=? WHERE id=? AND sent_at IS NULL').run(now, id);
  }
  retryLater(id: number, attempts: number, now: number): void {
    const delay = Math.min(3600, 2 ** Math.min(attempts + 1, 10));
    this.db.prepare('UPDATE outbox SET attempts=attempts+1,next_attempt_at=? WHERE id=? AND sent_at IS NULL').run(now + delay, id);
  }
}

export class MonitoringWorker {
  private config: Config;
  private repository: Repository;
  private videos: VideoSource;
  private storage: ObjectStore;
  private notifier: Notifier;
  constructor(config: Config, repository: Repository, videos: VideoSource, storage: ObjectStore, notifier: Notifier) {
    this.config = config; this.repository = repository; this.videos = videos; this.storage = storage; this.notifier = notifier;
  }

  private async findProblems(video: Video, now: number): Promise<Map<string, string>> {
    const found = new Map<string, string>();
    const age = now - video.updatedAt;
    if (video.status === 'failed') found.set('processing_failed', `Processing failed at ${video.stage}`);
    if (video.status === 'queued' && age > this.config.queuedTimeoutSeconds) found.set('queued_timeout', 'Video stayed queued too long');
    if (video.status === 'processing' && age > this.config.processingTimeoutSeconds) found.set('processing_timeout', 'Video stayed processing too long');
    if (video.attempt >= Math.min(video.maxAttempts, this.config.maxAttempts) && ['failed','queued','processing'].includes(video.status)) found.set('attempts_exhausted', 'Maximum processing attempts reached');
    // Await all checks before opening incidents. An outage throws and cannot masquerade as a missing file.
    if (video.sourceKey && !await this.storage.exists(video.sourceKey)) found.set('source_missing', 'Source object is missing');
    if (video.status === 'completed') {
      if (!video.outputKey || !await this.storage.exists(video.outputKey)) found.set('output_missing', 'Completed output object is missing');
      for (const name of this.config.requiredFiles) {
        const key = video.artifacts[name];
        if (!key || !await this.storage.exists(key)) found.set(`artifact_missing:${name}`, `Required artifact is missing: ${name}`);
      }
      for (const stage of this.config.requiredStages) if (!video.completedStages.includes(stage)) found.set(`stage_missing:${stage}`, `Required stage is missing: ${stage}`);
    }
    return found;
  }
  async inspect(video: Video, now = Date.now() / 1000): Promise<void> {
    const problems = await this.findProblems(video, now);
    for (const [kind, details] of problems) {
      const message = `VIDEO WORKER ALERT\nVideo: ${video.id}\nStage: ${video.stage}\nStatus: ${video.status}\nProblem: ${details}\nWorker: ${video.worker}\nAttempt: ${video.attempt} of ${video.maxAttempts}`;
      this.repository.recordProblem(video.id, kind, details, message, now, this.config.reminderSeconds);
    }
    for (const incident of this.repository.activeIncidents(video.id)) {
      if (!problems.has(incident.kind)) this.repository.closeIncident(incident.id, `VIDEO RECOVERED\nVideo: ${video.id}\nProblem resolved: ${incident.kind}`, now);
    }
  }
  async handleEvent(event: { eventId?: string; type: string; videoId: string; stage?: string; worker?: string; attempt?: number; maxAttempts?: number }, now = Date.now() / 1000): Promise<void> {
    const current = await this.videos.getVideo(event.videoId);
    if (event.type === 'processing.failed' || event.type === 'failed') {
      const failed: Video = {
        id: event.videoId, status: 'failed', updatedAt: now,
        attempt: event.attempt ?? current?.attempt ?? 1,
        maxAttempts: event.maxAttempts ?? current?.maxAttempts ?? this.config.maxAttempts,
        stage: event.stage ?? current?.stage ?? 'unknown', worker: event.worker ?? current?.worker ?? 'unknown',
        sourceKey: current?.sourceKey, outputKey: current?.outputKey,
        artifacts: current?.artifacts ?? {}, completedStages: current?.completedStages ?? [],
      };
      await this.inspect(failed, now);
    } else if (current) await this.inspect(current, now);
  }
  async scan(now = Date.now() / 1000): Promise<boolean> {
    if (!this.repository.acquireScanLock(now, this.config.lockSeconds)) return false;
    try {
      // A DB or object-store error aborts this check; it never opens a false incident.
      for (const video of await this.videos.listVideos(this.config.batchSize)) await this.inspect(video, now);
      return true;
    } finally { this.repository.releaseScanLock(); }
  }
  async flushOutbox(now = Date.now() / 1000): Promise<void> {
    for (const item of this.repository.dueNotifications(now)) {
      try { await this.notifier.send(item.text); this.repository.markSent(item.id, now); }
      catch { this.repository.retryLater(item.id, item.attempts, now); }
    }
  }
  async runOnce(now = Date.now() / 1000): Promise<void> { await this.scan(now); await this.flushOutbox(now); }
}



