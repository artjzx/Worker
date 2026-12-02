import { createReadStream } from 'node:fs';
import { readdir, stat } from 'node:fs/promises';
import { isAbsolute, join, relative, resolve, sep } from 'node:path';
import type { FileEntry, FileSystem } from './file-system.ts';

/** Reads only inside the configured local monitoring root. */
export class LocalFileSystem implements FileSystem {
  private readonly root: string;
  constructor(root: string) { this.root = resolve(root); }
  async connect(): Promise<void> { await stat(this.root); }
  private resolvePath(path: string): string {
    const candidate = isAbsolute(path) ? resolve(path) : resolve(this.root, path);
    const rel = relative(this.root, candidate);
    if (rel === '..' || rel.startsWith(`..${sep}`) || isAbsolute(rel)) throw new Error('Path escapes configured local root');
    return candidate;
  }
  async list(path: string): Promise<FileEntry[]> {
    const parent = this.resolvePath(path);
    const entries = await readdir(parent, { withFileTypes: true });
    return Promise.all(entries.map(async (item) => {
      const full = join(parent, item.name); const info = await stat(full);
      return { path: full, name: item.name, size: info.size, mtimeMs: info.mtimeMs, isDirectory: item.isDirectory() };
    }));
  }
  async stat(path: string): Promise<FileEntry | undefined> {
    try { const full = this.resolvePath(path); const info = await stat(full); return { path: full, name: full.split(/[\\/]/).at(-1)!, size: info.size, mtimeMs: info.mtimeMs, isDirectory: info.isDirectory() }; }
    catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined; throw error; }
  }
  createReadStream(path: string) { return createReadStream(this.resolvePath(path)); }
  async close(): Promise<void> {}
}
