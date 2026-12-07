import { DatabaseSync, StatementSync } from "node:sqlite";
import { mkdirSync } from "node:fs";
import * as path from "node:path";

/** 判断是否为可重试的并发锁错误（跨进程/跨 worker 写竞争） */
export function isBusyError(err: unknown): boolean {
  if (!err || typeof err !== "object") return false;
  const code = (err as { code?: string }).code;
  if (code === "SQLITE_BUSY" || code === "SQLITE_LOCKED") return true;
  const msg = (err as { message?: string }).message ?? "";
  return /database is locked|database table is locked|SQLITE_BUSY|SQLITE_LOCKED/i.test(msg);
}

/** 判断是否为唯一约束竞争（并发下输给另一个已提交事务） */
export function isConstraintError(err: unknown): boolean {
  if (!err || typeof err !== "object") return false;
  const code = (err as { code?: string }).code;
  if (code === "SQLITE_CONSTRAINT") return true;
  return /UNIQUE constraint|SQLITE_CONSTRAINT/i.test((err as { message?: string }).message ?? "");
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/**
 * 中转机与站点共用的 SQLite 封装。
 * 全部使用 DatabaseSync 同步 API：CLI 短进程模型下逻辑简单且天然串行；
 * 写操作一律包裹在 BEGIN IMMEDIATE 事务里，BUSY 时指数退避重试，
 * 支持多个记录器（多进程/多 worker）并发发布。
 */
export class Db {
  readonly sqlite: DatabaseSync;

  constructor(file: string) {
    mkdirSync(path.dirname(path.resolve(file)), { recursive: true });
    this.sqlite = new DatabaseSync(file, { enableForeignKeyConstraints: true });
    // 并发写入时最多等 10 秒拿锁；应用层另有退避重试兜底
    this.sqlite.exec("PRAGMA busy_timeout = 10000;");
    // DELETE 回滚日志模式：避免实验性 node:sqlite 在部分文件系统上
    // 多进程共享 WAL-shm/mmap 时的原生崩溃；短事务下性能足够。
    this.sqlite.exec("PRAGMA journal_mode = DELETE;");
    this.sqlite.exec("PRAGMA foreign_keys = ON;");
    this.sqlite.exec("PRAGMA synchronous = FULL;");
  }

  exec(sql: string): void {
    this.sqlite.exec(sql);
  }

  prepare(sql: string): StatementSync {
    return this.sqlite.prepare(sql);
  }

  /**
   * 写事务：BEGIN IMMEDIATE 立即拿写锁，避免死锁升级。
   * BEGIN 本身失败时不得再 ROLLBACK；锁竞争由 withRetry 重试整个事务。
   */
  transaction<T>(fn: () => T): T {
    this.sqlite.exec("BEGIN IMMEDIATE");
    let began = true;
    try {
      const result = fn();
      this.sqlite.exec("COMMIT");
      began = false;
      return result;
    } finally {
      if (began) {
        try {
          this.sqlite.exec("ROLLBACK");
        } catch {
          // 连接已失效等情况下忽略二次错误，保留原始异常
        }
      }
    }
  }

  /**
   * 在事务中执行 fn，遇到锁竞争时指数退避重试（整体可重入、无外部副作用）。
   * 最多约 12 秒总等待；仍失败则把最后一次错误抛出。
   */
  async withRetry<T>(fn: () => T, label = "write"): Promise<T> {
    const maxAttempts = 12;
    let lastErr: unknown;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      try {
        return this.transaction(fn);
      } catch (err) {
        lastErr = err;
        if (!isBusyError(err) || attempt === maxAttempts - 1) throw err;
        const backoff = Math.min(50 * 2 ** attempt, 800) + Math.floor(Math.random() * 25);
        await sleep(backoff);
      }
    }
    throw lastErr instanceof Error
      ? lastErr
      : new Error(`${label} 重试耗尽: ${String(lastErr)}`);
  }

  close(): void {
    this.sqlite.close();
  }
}

/** 中转机库表结构 */
export function migrateBroker(db: Db): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS meta (
      key   TEXT PRIMARY KEY,
      value TEXT NOT NULL
    );

    -- 仍在保留窗口内的消息；淘汰后整行迁走，只留 evictions 依据
    CREATE TABLE IF NOT EXISTS messages (
      seq         INTEGER PRIMARY KEY,
      logger_id   TEXT NOT NULL,
      dedup_key   TEXT NOT NULL,
      payload     TEXT NOT NULL,
      published_at TEXT NOT NULL
    );
    -- 幂等性由 dedup_index 统一担保；旧版本建过的 messages 唯一索引移除，
    -- 避免与 dedup_index 重复竞争
    DROP INDEX IF EXISTS idx_messages_dedup;

    -- 已淘汰消息的摘要依据，prev_hash 串成哈希链
    CREATE TABLE IF NOT EXISTS evictions (
      seq         INTEGER PRIMARY KEY,
      logger_id   TEXT NOT NULL,
      dedup_key   TEXT NOT NULL,
      payload_hash TEXT NOT NULL,
      prev_hash   TEXT NOT NULL,
      evicted_at  TEXT NOT NULL
    );

    -- 永久幂等索引：消息即使被淘汰，同一 (logger, dedupKey) 重发也不会重复建序号
    CREATE TABLE IF NOT EXISTS dedup_index (
      logger_id  TEXT NOT NULL,
      dedup_key  TEXT NOT NULL,
      seq        INTEGER NOT NULL,
      state      TEXT NOT NULL CHECK (state IN ('retained','evicted')),
      PRIMARY KEY (logger_id, dedup_key)
    );

    CREATE TABLE IF NOT EXISTS stations (
      station_id  TEXT PRIMARY KEY,
      start_seq   INTEGER NOT NULL,
      acked_seq   INTEGER NOT NULL DEFAULT 0,
      registered_at TEXT NOT NULL
    );

    -- 回执审计流水：同一站同进度只记一次
    CREATE TABLE IF NOT EXISTS receipt_log (
      id          INTEGER PRIMARY KEY AUTOINCREMENT,
      station_id  TEXT NOT NULL,
      acked_seq   INTEGER NOT NULL,
      received_at TEXT NOT NULL,
      UNIQUE(station_id, acked_seq)
    );
  `);
}

/** 站点库表结构 */
export function migrateStation(db: Db): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS meta (
      key   TEXT PRIMARY KEY,
      value TEXT NOT NULL
    );

    -- 导入消息缓存：同一条待处理消息只存一份（INSERT OR IGNORE）
    CREATE TABLE IF NOT EXISTS messages (
      seq         INTEGER PRIMARY KEY,
      logger_id   TEXT NOT NULL,
      dedup_key   TEXT NOT NULL,
      payload     TEXT NOT NULL,
      published_at TEXT NOT NULL,
      imported_at TEXT NOT NULL
    );

    -- 淘汰依据缓存，同样按序号去重；prev_hash 链可校验
    CREATE TABLE IF NOT EXISTS evictions (
      seq         INTEGER PRIMARY KEY,
      logger_id   TEXT NOT NULL,
      dedup_key   TEXT NOT NULL,
      payload_hash TEXT NOT NULL,
      prev_hash   TEXT NOT NULL,
      evicted_at  TEXT NOT NULL,
      imported_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS acks (
      seq INTEGER PRIMARY KEY
    );

    -- 至多一个未完成领取（当前项确认后才能领取下一项）
    CREATE TABLE IF NOT EXISTS claim (
      id          INTEGER PRIMARY KEY CHECK (id = 1),
      claim_uid   TEXT NOT NULL,
      kind        TEXT NOT NULL CHECK (kind IN ('message','eviction','gap')),
      from_seq    INTEGER NOT NULL,
      to_seq      INTEGER NOT NULL,
      token_version INTEGER NOT NULL,
      created_at  TEXT NOT NULL
    );
  `);
}

// ---- 简单的 meta KV 辅助 ----

export function getMeta(db: Db, key: string): string | undefined {
  const row = db.prepare("SELECT value FROM meta WHERE key = ?").get(key) as
    | { value: string }
    | undefined;
  return row?.value;
}

export function setMeta(db: Db, key: string, value: string): void {
  db.prepare(
    `INSERT INTO meta(key, value) VALUES(?, ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
  ).run(key, value);
}

export function getMetaInt(db: Db, key: string, dflt: number): number {
  const v = getMeta(db, key);
  return v === undefined ? dflt : Number(v);
}
