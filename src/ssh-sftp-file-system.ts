import { readFile } from 'node:fs/promises';
import { basename, posix } from 'node:path';
import { Client, type SFTPWrapper } from 'ssh2';
import type { RemoteEntry, RemoteFileSystem } from './remote-file-system.ts';

export interface SshOptions {
  host: string; port: number; username: string; privateKeyPath: string;
  knownHostsPath?: string; readyTimeout: number; keepaliveInterval: number;
}

/** SSH transport uses SFTP exclusively; it never executes a remote shell command. */
export class SshSftpFileSystem implements RemoteFileSystem {
  private client = new Client();
  private sftp?: SFTPWrapper;
  private connecting?: Promise<void>;
  private closed = false;
  constructor(private readonly options: SshOptions) {}

  async connect(): Promise<void> {
    if (this.sftp) return;
    if (this.connecting) return this.connecting;
    this.closed = false;
    this.connecting = (async () => {
      const privateKey = await readFile(this.options.privateKeyPath);
      // Strict host key checking: known_hosts is required in production.
      const hostHash = await this.readKnownHostHash();
      this.client = new Client();
      await new Promise<void>((resolve, reject) => {
        const client = this.client;
        client.once('ready', () => client.sftp((error, sftp) => error ? reject(error) : (this.sftp = sftp, resolve())));
        client.once('error', reject);
        client.connect({ host: this.options.host, port: this.options.port, username: this.options.username,
          privateKey, readyTimeout: this.options.readyTimeout, keepaliveInterval: this.options.keepaliveInterval,
          hostHash: hostHash ? 'sha256' : undefined,
          hostVerifier: hostHash ? (hash: string) => hash === hostHash : undefined,
        });
      });
    })().finally(() => { this.connecting = undefined; });
    return this.connecting;
  }
  private async readKnownHostHash(): Promise<string | undefined> {
    if (!this.options.knownHostsPath) throw new Error('SSH_KNOWN_HOSTS must point to a pinned host key file');
    const file = (await readFile(this.options.knownHostsPath, 'utf8')).trim();
    const crypto = await import('node:crypto');
    const target = this.options.port === 22 ? this.options.host : `[${this.options.host}]:${this.options.port}`;
    const line = file.split(/\r?\n/).find((item) => {
      if (!item || item.startsWith('#')) return false;
      const fields = item.split(/\s+/); const hosts = fields[0] ?? '';
      if (hosts.startsWith('|1|')) {
        const [, version, salt64, hash64] = hosts.split('|');
        if (version !== '1' || !salt64 || !hash64) return false;
        const expected = Buffer.from(hash64,'base64');
        const actual = crypto.createHmac('sha1',Buffer.from(salt64,'base64')).update(target).digest();
        return expected.length === actual.length && crypto.timingSafeEqual(expected,actual);
      }
      return hosts.split(',').includes(target);
    });
    if (!line) throw new Error(`No SSH host key is pinned for ${target}`);
    const parts = line.split(/\s+/); const encoded = parts.at(-1);
    if (!encoded) throw new Error('SSH known_hosts entry is invalid');
    // ssh2's SHA-256 verifier expects the base64 digest without OpenSSH's SHA256: prefix.
    return crypto.createHash('sha256').update(Buffer.from(encoded, 'base64')).digest('base64').replace(/=+$/, '');
  }
  private get channel(): SFTPWrapper { if (!this.sftp) throw new Error('SFTP is not connected'); return this.sftp; }
  async list(path: string): Promise<RemoteEntry[]> {
    const rows = await new Promise<any[]>((resolve, reject) => this.channel.readdir(path, (error, items) => error ? reject(error) : resolve(items)));
    return rows.map((item) => ({ path: posix.join(path, item.filename), name: item.filename, size: item.attrs.size,
      mtimeMs: item.attrs.mtime * 1000, isDirectory: item.attrs.isDirectory() }));
  }
  async stat(path: string): Promise<RemoteEntry | undefined> {
    try { const attrs = await new Promise<any>((resolve, reject) => this.channel.stat(path, (error, value) => error ? reject(error) : resolve(value)));
      return { path, name: basename(path), size: attrs.size, mtimeMs: attrs.mtime * 1000, isDirectory: attrs.isDirectory() };
    } catch (error) { if ((error as NodeJS.ErrnoException).code === '2') return undefined; throw error; }
  }
  createReadStream(path: string) { return this.channel.createReadStream(path); }
  async close(): Promise<void> { this.closed = true; this.sftp = undefined; this.client.end(); }
}
