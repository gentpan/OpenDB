export type Parameter = null | boolean | number | bigint | string | Uint8Array | FloatParameter;
export interface FloatParameter { readonly type: 'float64'; readonly value: number }
export function float(value: number): FloatParameter;
export type Cell = null | boolean | number | bigint | string | Buffer;
export interface Column { name: string; type: 'Integer' | 'Boolean' | 'Float' | 'Text' | 'Blob'; nullable: boolean }
export interface Result { columns: Column[]; rows: Cell[][]; affectedRows: bigint; accessPath?: string }
export interface DatabaseInfo {
  abiVersion: number;
  formatVersion: number;
  pageSize: number;
  pageCount: bigint;
  catalogRoot: bigint;
  generation: bigint;
  uuid: string;
}
export class Statement {
  private constructor();
  readonly source: string;
  readonly parameterCount: number;
  pluck(toggle?: boolean): Statement;
  raw(toggle?: boolean): Statement;
  columns(...parameters: Parameter[]): Column[];
  execute(...parameters: Parameter[]): Result;
  run(...parameters: Parameter[]): Result;
  all(...parameters: Parameter[]): unknown[];
  get(...parameters: Parameter[]): unknown;
  iterate(...parameters: Parameter[]): IterableIterator<unknown>;
  close(): void;
}
export interface OpenOptions {
  passphrase?: string;
  rawKey?: Uint8Array | Buffer;
  busyTimeoutMs?: number;
  cachePages?: number;
  columnCacheBytes?: number;
}
export interface DatabaseOptions extends OpenOptions {
  create?: boolean;
  createIfMissing?: boolean;
}
export class Database {
  constructor(path: string, options?: DatabaseOptions);
  static create(path: string, options?: OpenOptions): Database;
  static open(path: string, options?: OpenOptions): Database;
  static inMemory(): Database;
  execute(sql: string, parameters?: Parameter[]): Result;
  exec(sql: string): Result;
  execScript(sql: string): Result;
  prepare(sql: string): Statement;
  begin(): void;
  commit(): void;
  rollback(): void;
  checkpoint(): void;
  savepoint(name: string): void;
  releaseSavepoint(name: string): void;
  rollbackToSavepoint(name: string): void;
  check(): bigint;
  info(): DatabaseInfo;
  readSnapshot(): Database;
  backup(destination: string): void;
  readonly inTransaction: boolean;
  transaction<T>(callback: (database: Database) => T): T;
  transactionFn<A extends unknown[], T>(fn: (...args: A) => T): ((...args: A) => T) & {
    default: (...args: A) => T;
    deferred: (...args: A) => T;
    immediate: (...args: A) => T;
    exclusive: (...args: A) => T;
  };
  close(): void;
}
export class AsyncStatement {
  private constructor();
  readonly parameterCount: number;
  execute(...parameters: Parameter[]): Promise<Result>;
  run(...parameters: Parameter[]): Promise<Result>;
  all(...parameters: Parameter[]): Promise<Record<string, Cell>[]>;
  get(...parameters: Parameter[]): Promise<Record<string, Cell> | undefined>;
  close(): Promise<void>;
}
export class AsyncDatabase {
  private constructor();
  static create(path: string, options?: OpenOptions): Promise<AsyncDatabase>;
  static open(path: string, options?: OpenOptions): Promise<AsyncDatabase>;
  static inMemory(): Promise<AsyncDatabase>;
  execute(sql: string, parameters?: Parameter[]): Promise<Result>;
  exec(sql: string): Promise<Result>;
  query(sql: string, parameters?: Parameter[], options?: { signal?: AbortSignal }): Promise<Result>;
  prepare(sql: string): Promise<AsyncStatement>;
  begin(): Promise<unknown>;
  commit(): Promise<unknown>;
  rollback(): Promise<unknown>;
  checkpoint(): Promise<unknown>;
  savepoint(name: string): Promise<unknown>;
  releaseSavepoint(name: string): Promise<unknown>;
  rollbackToSavepoint(name: string): Promise<unknown>;
  check(): Promise<bigint>;
  info(): Promise<DatabaseInfo>;
  backup(destination: string): Promise<void>;
  close(): Promise<void>;
}
