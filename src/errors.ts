export interface PostgresErrorOptions {
  readonly code?: string;
  readonly severity?: string;
  readonly detail?: string;
  readonly hint?: string;
  readonly position?: number;
}

export class PostgresError extends Error {
  readonly code: string;
  readonly severity: string;
  readonly detail: string | undefined;
  readonly hint: string | undefined;
  readonly position: number | undefined;

  constructor(message: string, options: PostgresErrorOptions = {}) {
    super(message);
    this.name = 'PostgresError';
    this.code = options.code ?? 'XX000';
    this.severity = options.severity ?? 'ERROR';
    this.detail = options.detail;
    this.hint = options.hint;
    this.position = options.position;
  }
}

export class PostgresProtocolError extends PostgresError {
  constructor(message: string) {
    super(message, { code: '08P01', severity: 'FATAL' });
    this.name = 'PostgresProtocolError';
  }
}
