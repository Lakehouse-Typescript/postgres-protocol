export interface PostgresErrorOptions {
  readonly code?: string;
  readonly severity?: string;
  readonly detail?: string;
  readonly hint?: string;
  readonly position?: number;
  readonly internalPosition?: number;
  readonly internalQuery?: string;
  readonly where?: string;
  readonly schema?: string;
  readonly table?: string;
  readonly column?: string;
  readonly dataType?: string;
  readonly constraint?: string;
  readonly file?: string;
  readonly line?: number;
  readonly routine?: string;
}

export class PostgresError extends Error {
  readonly code: string;
  readonly severity: string;
  readonly detail: string | undefined;
  readonly hint: string | undefined;
  readonly position: number | undefined;
  readonly internalPosition: number | undefined;
  readonly internalQuery: string | undefined;
  readonly where: string | undefined;
  readonly schema: string | undefined;
  readonly table: string | undefined;
  readonly column: string | undefined;
  readonly dataType: string | undefined;
  readonly constraint: string | undefined;
  readonly file: string | undefined;
  readonly line: number | undefined;
  readonly routine: string | undefined;

  constructor(message: string, options: PostgresErrorOptions = {}) {
    super(message);
    this.name = 'PostgresError';
    this.code = options.code ?? 'XX000';
    this.severity = options.severity ?? 'ERROR';
    this.detail = options.detail;
    this.hint = options.hint;
    this.position = options.position;
    this.internalPosition = options.internalPosition;
    this.internalQuery = options.internalQuery;
    this.where = options.where;
    this.schema = options.schema;
    this.table = options.table;
    this.column = options.column;
    this.dataType = options.dataType;
    this.constraint = options.constraint;
    this.file = options.file;
    this.line = options.line;
    this.routine = options.routine;
  }
}

export class PostgresProtocolError extends PostgresError {
  constructor(message: string) {
    super(message, { code: '08P01', severity: 'FATAL' });
    this.name = 'PostgresProtocolError';
  }
}

/** Match PostgresError and optionally narrow its code. */
export function isPostgresError<
  Value extends PostgresError['code'],
>(
  error: unknown, code: Value, ...others: Value[]
): error is PostgresError & { readonly code: Value };
export function isPostgresError(
  error: unknown, ...codes: PostgresError['code'][]
): error is PostgresError;
export function isPostgresError(
  error: unknown, ...codes: PostgresError['code'][]
): error is PostgresError {
  return error instanceof PostgresError &&
    (codes.length === 0 || codes.includes(error.code));
}
