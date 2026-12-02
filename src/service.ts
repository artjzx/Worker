import { setTimeout as delay } from 'node:timers/promises';
import { reconnectDelay } from './config.ts';
import type { FileSystem } from './file-system.ts';

export interface ServiceOptions {
  createFileSystem(): FileSystem;
  cycle(fileSystem: FileSystem): Promise<void>;
  intervalMs: number;
  reconnectMaxMs: number;
  signal: AbortSignal;
  wait?: (milliseconds: number, signal: AbortSignal) => Promise<void>;
  onError?: (error: unknown, retryMs: number) => void;
}

/** Retries local filesystem scan failures with capped exponential backoff. */
export async function runService(options: ServiceOptions): Promise<void> {
  const wait = options.wait ?? ((ms, signal) => delay(ms,undefined,{signal}).then(()=>{}));
  let failures=0;
  while (!options.signal.aborted) {
    const fs=options.createFileSystem();
    try {
      await fs.connect(); failures=0;
      while (!options.signal.aborted) {
        await options.cycle(fs);
        await wait(options.intervalMs,options.signal);
      }
    } catch(error) {
      if (!options.signal.aborted) {
        failures++;
        const retryMs=reconnectDelay(failures,options.reconnectMaxMs);
        options.onError?.(error,retryMs);
        try { await wait(retryMs,options.signal); } catch { /* shutdown interrupted backoff */ }
      }
    } finally { await fs.close().catch(()=>{}); }
  }
}
