export type Parameter = null | boolean | number | bigint | string | Uint8Array | FloatParameter;
export interface FloatParameter { readonly type: 'float64'; readonly value: number }
export function float(value: number): FloatParameter;
export type Cell = null | boolean | number | bigint | string | Buffer;
export interface Column { name: string; type: 'Integer' | 'Boolean' | 'Float' | 'Text' | 'Blob'; nullable: boolean }
export interface Result { columns: Column[]; rows: Cell[][]; affectedRows: bigint; accessPath?: string }
export class Statement {
  private constructor();
  readonly parameterCount: number;
  execute(...parameters: Parameter[]): Result;
  run(...parameters: Parameter[]): Result;
  all(...parameters: Parameter[]): Record<string, Cell>[];
  get(...parameters: Parameter[]): Record<string, Cell> | undefined;
  close(): void;
}
export class Database {
  constructor(path: string, options?: {create?: boolean});
  static create(path: string): Database;
  static open(path: string): Database;
  execute(sql: string, parameters?: Parameter[]): Result;
  exec(sql: string): Result;
  prepare(sql: string): Statement;
  begin(): void;
  commit(): void;
  rollback(): void;
  checkpoint(): void;
  backup(destination: string): void;
  readonly inTransaction: boolean;
  transaction<T>(callback: (database: Database) => T): T;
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
  static create(path: string): Promise<AsyncDatabase>;
  static open(path: string): Promise<AsyncDatabase>;
  execute(sql: string, parameters?: Parameter[]): Promise<Result>;
  exec(sql: string): Promise<Result>;
  query(sql: string, parameters?: Parameter[], options?: {signal?: AbortSignal}): Promise<Result>;
  prepare(sql: string): Promise<AsyncStatement>;
  begin(): Promise<unknown>;
  commit(): Promise<unknown>;
  rollback(): Promise<unknown>;
  checkpoint(): Promise<unknown>;
  backup(destination: string): Promise<void>;
  close(): Promise<void>;
}
