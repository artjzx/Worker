import { resolve } from 'node:path';
import type { MonitorConfig, StatusRule } from './monitoring.ts';

function number(name: string, fallback: number): number {
  const n = process.env[name] ? Number(process.env[name]) : fallback;
  if (!Number.isFinite(n) || n < 0) throw new Error(`${name} must be a non-negative number`);
  return n;
}
export interface AppConfig { watchRoot: string; databasePath: string; intervalMs: number;
  reconnectMaxMs: number; converterDatabasePath?: string; monitor: MonitorConfig; token?: string }
export function loadConfig(): AppConfig {
  const watchRoot=resolve(process.env.WATCH_ROOT ?? './data/remote');
  let rules: StatusRule[] = [];
  if (process.env.STATUS_RULES_JSON) {
    const parsed: unknown = JSON.parse(process.env.STATUS_RULES_JSON);
    if (!Array.isArray(parsed)) throw new Error('STATUS_RULES_JSON must be an array');
    rules = parsed.map((r: any) => {
      if (typeof r.name !== 'string' || typeof r.pathTemplate !== 'string' || !Number.isFinite(r.timeoutMs)) throw new Error('Each status rule needs name, pathTemplate, timeoutMs');
      return { name: r.name, pathTemplate: r.pathTemplate, timeoutMs: r.timeoutMs };
    });
  }
  return {
    watchRoot, databasePath: resolve(process.env.DATABASE_PATH ?? './data/worker.sqlite'),
    converterDatabasePath: process.env.CONVERTER_DATABASE_PATH ? resolve(process.env.CONVERTER_DATABASE_PATH) : undefined,
    intervalMs: number('POLL_INTERVAL_MS',5000), reconnectMaxMs: number('RECONNECT_MAX_MS',60000),
    monitor: { root: watchRoot, extensions: new Set((process.env.VIDEO_EXTENSIONS ?? '.mp4,.mov,.mkv,.webm,.avi,.m4v,.mpg,.mpeg,.ts,.mts,.m2ts,.wmv,.flv,.3gp').split(',').map(s=>s.trim().toLowerCase())),
      stableForMs: number('FILE_STABLE_FOR_MS',30000), stabilitySamples: number('FILE_STABILITY_SAMPLES',2), rules, scanLimit: number('SCAN_LIMIT',10000) },
    token: process.env.TELEGRAM_BOT_TOKEN,
  };
}
export function reconnectDelay(failures: number, maximum: number): number {
  return Math.min(maximum,1000*2**Math.max(0,Math.min(failures-1,10)));
}
