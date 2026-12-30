export interface SqlColumn {
  readonly name: string;
  readonly type: string;
}

export interface SqlResult {
  readonly columns: readonly SqlColumn[];
  /** Each row is either an array in column order or an object keyed by column name. */
  readonly rows: readonly object[] | AsyncIterable<object>;
  /** Release a pending query if its schema cannot be mapped. */
  readonly close?: () => void;
}

export interface Mapping<C, V> {
  readonly column: C;
  readonly encode: (value: unknown) => V;
}

export function mapResult<C extends { name: string }, V>(
  source: SqlResult,
  compile: (column: SqlColumn) => Mapping<C, V>,
) {
  let fields: Mapping<C, V>[];
  try {
    if (!source.columns.length) {
      throw new TypeError('Expected a query with result columns');
    }
    fields = source.columns.map(compile);
  } catch (error) {
    source.close?.();
    throw error;
  }
  const columns = fields.map((field) => field.column);
  const duplicateNames = new Set(columns.map((column) => column.name)).size !== columns.length;
  const convert = (row: object) => {
    const positional = Array.isArray(row);
    if (positional && row.length !== fields.length) {
      throw new RangeError('Row length differs from column count');
    }
    if (!positional && duplicateNames) {
      throw new TypeError('Use positional rows for duplicate column names');
    }
    return fields.map(({ column, encode }, i) => {
      const key = positional ? i : column.name;
      if (!Object.hasOwn(row, key)) {
        throw new TypeError(`Missing value for column ${column.name}`);
      }
      const value = (row as Record<string, unknown>)[key];
      return value === null ? null : encode(value);
    });
  };

  const input =
    Symbol.asyncIterator in source.rows ? source.rows[Symbol.asyncIterator]() : source.rows[Symbol.iterator]();
  let done = false;
  let count = 0;
  const close = async () => {
    if (!done) {
      done = true;
      await input.return?.();
    }
    return { done: true as const, value: undefined };
  };
  // Forward return() even before the first read, when a portal is described and immediately closed.
  const rows: AsyncIterableIterator<(V | null)[]> = {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      if (done) {
        return { done: true, value: undefined };
      }
      try {
        const item = await input.next();
        if (done || item.done) {
          done = true;
          return { done: true, value: undefined };
        }
        const value = convert(item.value);
        count++;
        return { done: false, value };
      } catch (error) {
        await close().catch(() => undefined);
        throw error;
      }
    },
    return: close,
  };
  return {
    columns,
    rows,
    get count() {
      return count;
    },
  };
}
