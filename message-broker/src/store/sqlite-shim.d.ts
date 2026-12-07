/**
 * node:sqlite 在 Node 22 中是实验性内置模块，@types/node 未必包含其类型，
 * 这里只声明本项目实际用到的最小接口面。运行时由 Node 直接提供实现。
 */
declare module "node:sqlite" {
  export const SQLITE_OK: number;
  export const SQLITE_BUSY: number;
  export const SQLITE_CONSTRAINT: number;

  export interface StatementResult {
    changes: number | bigint;
    lastInsertRowid: number | bigint;
  }

  export interface DatabaseSyncOptions {
    open?: boolean;
    enableForeignKeyConstraints?: boolean;
    enableDoubleQuotedStringLiterals?: boolean;
    allowExtension?: boolean;
  }

  export class StatementSync {
    all(...params: unknown[]): unknown[];
    get(...params: unknown[]): unknown;
    run(...params: unknown[]): StatementResult;
  }

  export class DatabaseSync {
    constructor(path: string, options?: DatabaseSyncOptions);
    exec(sql: string): void;
    prepare(sql: string): StatementSync;
    close(): void;
  }
}
