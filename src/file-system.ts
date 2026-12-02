import type { ReadStream } from 'node:fs';

export interface FileEntry {
  path: string;
  name: string;
  size: number;
  mtimeMs: number;
  isDirectory: boolean;
}

/** Injectable local filesystem contract used by the monitor and its tests. */
export interface FileSystem {
  connect(): Promise<void>;
  list(path: string): Promise<FileEntry[]>;
  stat(path: string): Promise<FileEntry | undefined>;
  createReadStream(path: string): ReadStream | NodeJS.ReadableStream;
  close(): Promise<void>;
}
