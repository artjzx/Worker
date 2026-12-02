import type { ReadStream } from 'node:fs';

export interface RemoteEntry {
  path: string;
  name: string;
  size: number;
  mtimeMs: number;
  isDirectory: boolean;
}

/** The monitor depends on this contract, not on a particular transport. */
export interface RemoteFileSystem {
  connect(): Promise<void>;
  list(path: string): Promise<RemoteEntry[]>;
  stat(path: string): Promise<RemoteEntry | undefined>;
  createReadStream(path: string): ReadStream | NodeJS.ReadableStream;
  close(): Promise<void>;
}
