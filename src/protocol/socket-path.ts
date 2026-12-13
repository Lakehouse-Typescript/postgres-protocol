import { isAbsolute, join } from 'node:path';

export function postgresSocketPath(host: string, port: number): string | undefined {
  const fileName = '.s.PGSQL.' + String(port);
  if (host.startsWith('@')) {
    const directory = host.slice(1) || '/';
    return '\0' + join(directory, fileName);
  }
  return isAbsolute(host) ? join(host, fileName) : undefined;
}

export function isSocketDirectory(host: string): boolean {
  return host.startsWith('@') || isAbsolute(host);
}

export function isValidSocketPath(path: string): boolean {
  return path.length > 1 && (!path.includes('\0') || (path.startsWith('\0') && path.indexOf('\0', 1) === -1));
}
