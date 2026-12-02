import { DatabaseSync } from 'node:sqlite';
import { existsSync } from 'node:fs';
import { basename, isAbsolute, relative, resolve, sep, posix } from 'node:path';
import type { FileEntry, FileSystem } from './file-system.ts';

export interface StatusRule { name: string; pathTemplate: string; timeoutMs: number }
export interface MonitorConfig {
  root: string; extensions: Set<string>; stableForMs: number; stabilitySamples: number;
  rules: StatusRule[]; scanLimit: number;
}
export interface Incident { id: number; filePath: string; kind: string; details: string; openedAt: number }
export interface OutboxItem { id: number; text: string; attempts: number }
export interface Notifier { send(item: OutboxItem): Promise<void> }
export type MonitorLog = (level: 'info'|'warn'|'error', message: string) => void;

export class MonitorRepository {
  private db: DatabaseSync;
  constructor(path: string) {
    this.db = new DatabaseSync(path);
    this.db.exec(`PRAGMA journal_mode=WAL;
      CREATE TABLE IF NOT EXISTS files(path TEXT PRIMARY KEY, size INTEGER NOT NULL, mtime_ms REAL NOT NULL,
        first_seen_ms REAL NOT NULL, last_changed_ms REAL NOT NULL, stable_samples INTEGER NOT NULL DEFAULT 0,
        state TEXT NOT NULL, last_seen_ms REAL NOT NULL);
      CREATE TABLE IF NOT EXISTS incidents(id INTEGER PRIMARY KEY, file_path TEXT NOT NULL, kind TEXT NOT NULL,
        details TEXT NOT NULL, opened_at REAL NOT NULL, updated_at REAL NOT NULL, last_notified_at REAL,
        closed_at REAL);
      CREATE UNIQUE INDEX IF NOT EXISTS one_open_incident ON incidents(file_path,kind) WHERE closed_at IS NULL;
      CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY, incident_id INTEGER NOT NULL, event TEXT NOT NULL,
        text TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at REAL NOT NULL, sent_at REAL,
        FOREIGN KEY(incident_id) REFERENCES incidents(id));
      CREATE TABLE IF NOT EXISTS telegram_subscribers(chat_id TEXT PRIMARY KEY, registered_at REAL NOT NULL,
        updated_at REAL NOT NULL, active INTEGER NOT NULL DEFAULT 1);
      CREATE TABLE IF NOT EXISTS telegram_state(name TEXT PRIMARY KEY,value TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS telegram_deliveries(outbox_id INTEGER NOT NULL,chat_id TEXT NOT NULL,
        sent_at REAL,PRIMARY KEY(outbox_id,chat_id));`);
  }
  close() { this.db.close(); }
  getFile(path: string): { size: number; mtimeMs: number; firstSeenMs: number; lastChangedMs: number; samples: number; state: string } | undefined {
    const r = this.db.prepare('SELECT size,mtime_ms AS mtimeMs,first_seen_ms AS firstSeenMs,last_changed_ms AS lastChangedMs,stable_samples AS samples,state FROM files WHERE path=?').get(path) as any;
    return r;
  }
  upsertFile(entry: FileEntry, now: number, state: string, samples: number, lastChanged: number) {
    this.db.prepare(`INSERT INTO files(path,size,mtime_ms,first_seen_ms,last_changed_ms,stable_samples,state,last_seen_ms)
      VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(path) DO UPDATE SET size=excluded.size,mtime_ms=excluded.mtime_ms,
      last_changed_ms=excluded.last_changed_ms,stable_samples=excluded.stable_samples,state=excluded.state,last_seen_ms=excluded.last_seen_ms`)
      .run(entry.path, entry.size, entry.mtimeMs, now, lastChanged, samples, state, now);
  }
  setState(path: string, state: string) { this.db.prepare('UPDATE files SET state=? WHERE path=?').run(state,path); }
  listTracked(): { path: string; state: string; lastSeen: number }[] {
    return this.db.prepare('SELECT path,state,last_seen_ms AS lastSeen FROM files').all() as any;
  }
  recordProblem(path: string, kind: string, details: string, text: string, now: number): boolean {
    let created = false;
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const found = this.db.prepare('SELECT id FROM incidents WHERE file_path=? AND kind=? AND closed_at IS NULL').get(path,kind) as {id:number}|undefined;
      if (found) this.db.prepare('UPDATE incidents SET details=?,updated_at=? WHERE id=?').run(details,now,found.id);
      else {
        created = true;
        const id = Number(this.db.prepare('INSERT INTO incidents(file_path,kind,details,opened_at,updated_at,last_notified_at) VALUES(?,?,?,?,?,?)').run(path,kind,details,now,now,now).lastInsertRowid);
        this.db.prepare('INSERT INTO outbox(incident_id,event,text,next_attempt_at) VALUES(?,?,?,?)').run(id,'problem',text,now);
      }
      this.db.exec('COMMIT');
      return created;
    } catch(e) { this.db.exec('ROLLBACK'); throw e; }
  }
  active(path: string): Incident[] { return this.db.prepare('SELECT id,file_path AS filePath,kind,details,opened_at AS openedAt FROM incidents WHERE file_path=? AND closed_at IS NULL').all(path) as any; }
  recover(id: number, text: string, now: number) {
    this.db.exec('BEGIN IMMEDIATE');
    try { const r = this.db.prepare('UPDATE incidents SET closed_at=?,updated_at=? WHERE id=? AND closed_at IS NULL').run(now,now,id);
      if (Number(r.changes)) this.db.prepare('INSERT INTO outbox(incident_id,event,text,next_attempt_at) VALUES(?,?,?,?)').run(id,'recovery',text,now);
      this.db.exec('COMMIT'); } catch(e) { this.db.exec('ROLLBACK'); throw e; }
  }
  due(now: number): OutboxItem[] { return this.db.prepare('SELECT id,text,attempts FROM outbox WHERE sent_at IS NULL AND next_attempt_at<=? ORDER BY id LIMIT 100').all(now) as any; }
  sent(id: number, now: number) { this.db.prepare('UPDATE outbox SET sent_at=? WHERE id=?').run(now,id); }
  retry(id: number, attempts: number, now: number) { this.db.prepare('UPDATE outbox SET attempts=attempts+1,next_attempt_at=? WHERE id=?').run(now+Math.min(3600000,1000*2**Math.min(attempts+1,10)),id); }
  registerSubscriber(chatId:string,now=Date.now()):boolean {
    const exists=this.db.prepare('SELECT active FROM telegram_subscribers WHERE chat_id=?').get(chatId) as {active:number}|undefined;
    this.db.prepare(`INSERT INTO telegram_subscribers(chat_id,registered_at,updated_at,active) VALUES(?,?,?,1)
      ON CONFLICT(chat_id) DO UPDATE SET updated_at=excluded.updated_at,active=1`).run(chatId,now,now);
    const added=!exists||!exists.active;
    if(added)this.db.prepare('UPDATE outbox SET next_attempt_at=? WHERE sent_at IS NULL').run(now);
    return added;
  }
  unregisterSubscriber(chatId:string,now=Date.now()):boolean {
    return Number(this.db.prepare('UPDATE telegram_subscribers SET active=0,updated_at=? WHERE chat_id=? AND active=1').run(now,chatId).changes)>0;
  }
  isSubscriber(chatId:string):boolean {
    return Boolean(this.db.prepare('SELECT 1 FROM telegram_subscribers WHERE chat_id=? AND active=1').get(chatId));
  }
  subscribers():string[] {
    return (this.db.prepare('SELECT chat_id AS chatId FROM telegram_subscribers WHERE active=1 ORDER BY registered_at').all() as {chatId:string}[]).map(row=>row.chatId);
  }
  saveTelegramOffset(offset:number):void {
    this.db.prepare(`INSERT INTO telegram_state(name,value) VALUES('update_offset',?) ON CONFLICT(name) DO UPDATE SET value=excluded.value`).run(String(offset));
  }
  telegramOffset():number {
    const row=this.db.prepare(`SELECT value FROM telegram_state WHERE name='update_offset'`).get() as {value:string}|undefined;
    return row?Number(row.value):0;
  }
  addDeliveries(outboxId:number,chatIds:string[]):void {
    const insert=this.db.prepare('INSERT OR IGNORE INTO telegram_deliveries(outbox_id,chat_id) VALUES(?,?)');
    for(const chatId of chatIds)insert.run(outboxId,chatId);
  }
  pendingDeliveries(outboxId:number):string[] {
    return (this.db.prepare(`SELECT d.chat_id AS chatId FROM telegram_deliveries d
      JOIN telegram_subscribers s ON s.chat_id=d.chat_id AND s.active=1
      WHERE d.outbox_id=? AND d.sent_at IS NULL ORDER BY d.chat_id`).all(outboxId) as {chatId:string}[]).map(row=>row.chatId);
  }
  markDeliverySent(outboxId:number,chatId:string,now=Date.now()):void {
    this.db.prepare('UPDATE telegram_deliveries SET sent_at=? WHERE outbox_id=? AND chat_id=?').run(now,outboxId,chatId);
  }
}

export class Monitor {
  private readonly fs: FileSystem;
  private readonly db: MonitorRepository;
  private readonly notifier: Notifier;
  private readonly config: MonitorConfig;
  private readonly now: () => number;
  private readonly log: MonitorLog;
  constructor(fs: FileSystem, db: MonitorRepository, notifier: Notifier, config: MonitorConfig, now = () => Date.now(), log: MonitorLog = () => {}) {
    this.fs=fs; this.db=db; this.notifier=notifier; this.config=config; this.now=now; this.log=log;
  }
  private async walk(path: string, out: FileEntry[]): Promise<void> {
    const entries = await this.fs.list(path);
    for (const entry of entries) {
      if (entry.isDirectory) await this.walk(entry.path,out);
      else if (this.config.extensions.has(posix.extname(entry.name).toLowerCase())) {
        if (out.length >= this.config.scanLimit) throw new Error(`Превышен лимит сканирования (${this.config.scanLimit} файлов); проверка пропусков отменена`);
        out.push(entry);
      }
    }
  }
  async scan(): Promise<void> {
    const now = this.now(); const found: FileEntry[] = [];
    await this.walk(this.config.root,found);
    const foundPaths=new Set(found.map(entry=>entry.path));
    for (const entry of found) await this.checkFile(entry,now);
    for (const tracked of this.db.listTracked()) {
      if (foundPaths.has(tracked.path)) continue;
      // The persistent monitor database can contain paths from a previous WATCH_ROOT.
      // Do not ask a root-confined filesystem adapter to inspect paths outside its root.
      if(isAbsolute(this.config.root)) {
        const rel=relative(resolve(this.config.root),resolve(tracked.path));
        if(rel==='..'||rel.startsWith(`..${sep}`)||isAbsolute(rel)) continue;
      }
      // A successful full scan plus a successful stat distinguishes deletion from scan outage.
      const current = await this.fs.stat(tracked.path);
      if (!current) {
        this.db.setState(tracked.path,'missing');
        const details = `Исходный видеофайл больше не найден: ${tracked.path}`;
        const opened = this.db.recordProblem(tracked.path,'source_missing',details,
          `⚠️ ПРОПАЛ ИСХОДНЫЙ ФАЙЛ\nФайл: ${tracked.path}\nПодробности: ${details}`,now);
        if (opened) this.log('error',`Не найден файл, который воркер отслеживал ранее: ${tracked.path}`);
      }
    }
  }
  /** Read the converter's real job table without opening it for writes. */
  async scanConverterDatabase(path: string, inputRoot: string): Promise<void> {
    if (!existsSync(path)) {
      this.log('warn',`База конвертера пока не найдена: ${path}`);
      return;
    }
    const sourceRoot=resolve(inputRoot);
    const db=new DatabaseSync(path,{readOnly:true});
    try {
      const tables=db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='jobs'").get();
      if(!tables) { this.log('warn',`В базе конвертера нет таблицы jobs: ${path}`); return; }
      const rows=db.prepare(`SELECT input_path AS inputPath,file_name AS name,state,attempts,max_attempts AS maxAttempts,
        created_at AS createdAt,updated_at AS updatedAt,last_error AS lastError,output_path AS outputPath
        FROM jobs WHERE state IN ('queued','processing','failed','completed')`).all() as {
          inputPath:string;name:string;state:string;attempts:number;maxAttempts:number;createdAt:number;updatedAt:number;lastError:string|null;outputPath:string;
        }[];
      const now=this.now();
      const issueLabels:Record<string,string>={
        conversion_failed:'Конвертация завершилась ошибкой',
        conversion_queued_timeout:'Задание слишком долго ждёт обработки',
        conversion_processing_timeout:'Обработка слишком долго не обновляла прогресс',
        conversion_output_incomplete:'Не все итоговые файлы созданы',
      };
      for(const row of rows) {
        // SQLite may have been copied from the Windows test machine; never reinterpret those paths as Linux-relative paths.
        if(/^[A-Za-z]:[\\/]/.test(row.inputPath)||row.inputPath.includes('\\')) continue;
        const input=resolve(row.inputPath); const rel=relative(sourceRoot,input);
        if(rel==='..'||rel.startsWith(`..${sep}`)||isAbsolute(rel)) continue; // Ignore copied jobs from another host/path.
        const issues=new Set<string>(); let details='';
        if(row.state==='failed') { issues.add('conversion_failed'); details=`Конвертация завершилась ошибкой (${row.attempts}/${row.maxAttempts} попыток): ${row.lastError??'причина не записана'}`; }
        const activeQueued=Number(process.env.CONVERTER_QUEUED_TIMEOUT_MS??0);
        const activeProcessing=Number(process.env.CONVERTER_PROCESSING_TIMEOUT_MS??0);
        if(row.state==='queued'&&activeQueued>0&&now-row.createdAt>activeQueued) { issues.add('conversion_queued_timeout'); details=`Задание ${row.name} находится в очереди дольше ${Math.round(activeQueued/60000)} мин.`; }
        if(row.state==='processing'&&activeProcessing>0&&now-row.updatedAt>activeProcessing) { issues.add('conversion_processing_timeout'); details=`Задание ${row.name} не обновляло прогресс дольше ${Math.round(activeProcessing/60000)} мин.`; }
        if(row.state==='completed') {
          const required=['master.m3u8','stream_1080p.m3u8','stream_720p.m3u8','stream_480p.m3u8','stream_360p.m3u8','thumb.jpg'];
          let missing:string|undefined;
          for(const filename of required) if(!await this.fs.stat(posix.join(row.outputPath,filename))) { missing=filename; break; }
          if(missing) { issues.add('conversion_output_incomplete'); details=`Статус completed, но в результате отсутствует ${missing}: ${row.outputPath}`; }
        }
        for(const kind of issues) {
          const statusLabels:Record<string,string>={queued:'В очереди',processing:'Обрабатывается',failed:'Ошибка',completed:'Завершено'};
          const attempts=row.state==='failed'?`Попытки: ${row.attempts} из ${row.maxAttempts}\n`:'';
          const text=`⚠️ ПРОБЛЕМА С ВИДЕО\n\nФайл: ${row.name}\nСтатус: ${statusLabels[row.state]??row.state}\nПроблема: ${issueLabels[kind]??kind}\n${attempts}Подробности: ${details}`;
          const opened=this.db.recordProblem(input,kind,details,text,now);
          if(opened)this.log('error',`Инцидент конвертера ${kind}: ${row.name}; ${details}`);
        }
        for(const issue of this.db.active(input)) if(issue.kind.startsWith('conversion_')&&!issues.has(issue.kind)) {
          this.db.recover(issue.id,`✅ ПРОБЛЕМА УСТРАНЕНА\n\nФайл: ${row.name}\nЧто исправлено: ${issueLabels[issue.kind]??issue.kind}`,now);
          this.log('info',`Инцидент конвертера устранён: ${issue.kind}; ${row.name}`);
        }
      }
    } finally { db.close(); }
  }
  private async checkFile(entry: FileEntry, now: number): Promise<void> {
    const old = this.db.getFile(entry.path);
    const changed = !old || old.size !== entry.size || old.mtimeMs !== entry.mtimeMs;
    const lastChanged = changed ? now : old!.lastChangedMs;
    const samples = changed ? 0 : old!.samples + 1;
    const ready = !changed && samples >= this.config.stabilitySamples && now-lastChanged >= this.config.stableForMs;
    const state = changed ? 'observing' : ready ? 'stable' : old?.state === 'stable' ? 'stable' : 'observing';
    this.db.upsertFile(entry,now,state,samples,lastChanged);
    if (state === 'stable') this.db.setState(entry.path,'stable');
    if (!old) this.log('info',`Обнаружен видеофайл: ${entry.path}`);
    else if (changed) this.log('info',`Файл изменился; заново ожидаю завершения загрузки: ${entry.path}`);
    else if (state === 'stable' && old.state !== 'stable') this.log('info',`Файл загружен полностью и стабилен: ${entry.path}`);
    const active = new Set<string>();
    for (const rule of this.config.rules) {
      const marker = rule.pathTemplate.replaceAll('{path}',entry.path).replaceAll('{name}',basename(entry.path));
      const markerStat = await this.fs.stat(marker);
      if (!markerStat && now-lastChanged > rule.timeoutMs) {
        active.add(rule.name);
        const details = `Не найден настроенный статусный файл: ${marker}`;
        const opened = this.db.recordProblem(entry.path,rule.name,details,
          `⚠️ ПРОБЛЕМА ОБРАБОТКИ\nФайл: ${entry.path}\nПроблема: ${rule.name}\nОжидаемый файл: ${marker}`,now);
        if (opened) this.log('error',`Обнаружена проблема «${rule.name}»: ${entry.path}; ожидается ${marker}`);
      }
    }
    for (const issue of this.db.active(entry.path)) if (!active.has(issue.kind)) {
      this.db.recover(issue.id,`✅ ПРОБЛЕМА УСТРАНЕНА\nФайл: ${entry.path}\nПричина закрыта: ${issue.kind}`,now);
      this.log('info',`Проблема устранена: ${issue.kind}; ${entry.path}`);
    }
  }
  async flushOutbox(now = this.now()): Promise<void> {
    for (const item of this.db.due(now)) {
      try { await this.notifier.send(item); this.db.sent(item.id,now); }
      catch (error) {
        this.db.retry(item.id,item.attempts,now);
        const waitMs=Math.min(3600000,1000*2**Math.min(item.attempts+1,10));
        this.log('warn',`Не удалось отправить уведомление; повтор через ${Math.round(waitMs/1000)} сек.: ${error instanceof Error ? error.message : 'неизвестная ошибка'}`);
      }
    }
  }
}
