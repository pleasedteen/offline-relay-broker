import {
  Db,
  migrateStation,
  getMeta,
  setMeta,
  getMetaInt,
} from "./store/db.ts";
import type {
  ClaimUnit,
  ConfirmOutcome,
  EvictionBasis,
  ExportFile,
  Message,
  ReceiptFile,
  RegistrationFile,
  StationStatus,
} from "./types.ts";
import {
  assert,
  atomicWriteJson,
  canonicalJson,
  moveAfterImport,
  nowIso,
  readJsonFile,
  sha256,
  uuid,
} from "./util.ts";

interface MessageRow {
  seq: number;
  logger_id: string;
  dedup_key: string;
  payload: string;
  published_at: string;
  imported_at: string;
}

interface EvictionRow extends EvictionBasis {
  imported_at: string;
}

interface ClaimRow {
  claim_uid: string;
  kind: "message" | "eviction" | "gap";
  from_seq: number;
  to_seq: number;
  token_version: number;
  created_at: string;
}

/** 领取令牌（与文件回执解耦，仅在站点库内有效） */
export interface ClaimToken {
  claimId: string;
  storeVersion: number;
}

export interface ImportResult {
  file: string;
  movedTo: string;
  messagesInserted: number;
  messagesDuplicated: number;
  evictionsInserted: number;
  evictionsDuplicated: number;
  storeVersion: number;
}

/**
 * 站点：导入中转机导出文件（乱序/重复/重叠均可），按全局统一顺序
 * 向值班员逐项交付。同一时刻至多一个未完成领取；确认后进度才推进，
 * 重启后仍可再次领取未确认项。
 */
export class Station {
  readonly db: Db;
  stationId = "";
  brokerId = "";

  constructor(dbPath: string) {
    this.db = new Db(dbPath);
    migrateStation(this.db);
    this.stationId = getMeta(this.db, "station_id") ?? "";
    this.brokerId = getMeta(this.db, "broker_id") ?? "";
  }

  get initialized(): boolean {
    return Boolean(getMeta(this.db, "station_id"));
  }

  get startSeq(): number {
    return getMetaInt(this.db, "start_seq", 1);
  }

  /** 连续确认到的高水位序号 */
  get contiguousAckedSeq(): number {
    return getMetaInt(this.db, "acked_seq", 0);
  }

  /** 存储版本：每次有新内容导入即 +1，内嵌在领取令牌中，使旧令牌失效 */
  get storeVersion(): number {
    return getMetaInt(this.db, "store_version", 0);
  }

  /** 从中转机的登记文件初始化站点（重复初始化幂等，且校验一致性） */
  initFromRegistration(reg: RegistrationFile): void {
    if (reg.kind !== "registration" || reg.schemaVersion !== 1) {
      throw new Error("非法登记文件：kind/schemaVersion 不匹配");
    }
    this.db.transaction(() => {
      const existingStation = getMeta(this.db, "station_id");
      if (existingStation) {
        if (existingStation !== reg.stationId) {
          throw new Error(
            `该站点库已属于 ${existingStation}，不能初始化为 ${reg.stationId}`,
          );
        }
        if (getMeta(this.db, "broker_id") !== reg.brokerId) {
          throw new Error("登记文件来自不同中转机，拒绝初始化");
        }
        if (this.startSeq !== reg.startSeq) {
          throw new Error("登记文件起点与本站记录不一致");
        }
        return;
      }
      setMeta(this.db, "station_id", reg.stationId);
      setMeta(this.db, "broker_id", reg.brokerId);
      setMeta(this.db, "start_seq", String(reg.startSeq));
      setMeta(this.db, "acked_seq", "0");
      setMeta(this.db, "store_version", "0");
      this.stationId = reg.stationId;
      this.brokerId = reg.brokerId;
    });
  }

  async initFromRegistrationFile(filePath: string): Promise<void> {
    const reg = (await readJsonFile(filePath)) as RegistrationFile;
    this.initFromRegistration(reg);
  }

  /**
   * 导入导出文件。允许乱序、重复、重叠：
   *  - 同一条消息按 seq 只存一份（INSERT OR IGNORE）
   *  - 淘汰依据同理去重，并校验哈希链
   *  - 导入成功后原文件移走（archive 目录），新内容令存储版本 +1，
   *    从而使导入前领取的缺失区间令牌失效
   */
  async importExportFile(filePath: string, archiveDir: string): Promise<ImportResult> {
    const data = (await readJsonFile(filePath)) as ExportFile;
    const result = this.importExport(data);
    const movedTo = await moveAfterImport(filePath, archiveDir);
    return { ...result, file: filePath, movedTo };
  }

  importExport(data: ExportFile): Omit<ImportResult, "file" | "movedTo"> {
    if (!this.initialized) throw new Error("站点尚未用登记文件初始化");
    if (data.kind !== "export" || data.schemaVersion !== 1) {
      throw new Error("非法导出文件：kind/schemaVersion 不匹配");
    }
    if (data.brokerId !== this.brokerId) {
      throw new Error(`导出文件属于其他中转机 ${data.brokerId}`);
    }
    if (data.stationId !== this.stationId) {
      throw new Error(`导出文件面向站点 ${data.stationId}，与本站 ${this.stationId} 不符`);
    }
    const messages = Array.isArray(data.messages) ? data.messages : [];
    const evictions = Array.isArray(data.evictions) ? data.evictions : [];

    for (const m of messages) validateMessage(m);
    for (const e of evictions) validateEviction(e);
    if (typeof data.evictionChainAnchor !== "string" || !Number.isInteger(data.evictionAnchorSeq)) {
      throw new Error("导出文件缺少 evictionChainAnchor/evictionAnchorSeq 锚点字段");
    }

    // 同一序号不能同时是消息又是淘汰依据（文件内冲突直接拒收）
    const msgSeqs = new Set(messages.map((m) => m.seq));
    for (const e of evictions) {
      if (msgSeqs.has(e.seq)) {
        throw new Error(`序号 ${e.seq} 在文件中同时存在消息与淘汰依据，拒绝导入`);
      }
    }

    return this.db.transaction(() => {
      let messagesInserted = 0;
      let messagesDuplicated = 0;
      let evictionsInserted = 0;
      let evictionsDuplicated = 0;
      const importedAt = nowIso();

      const insMsg = this.db.prepare(
        `INSERT OR IGNORE INTO messages
           (seq, logger_id, dedup_key, payload, published_at, imported_at)
         VALUES(?, ?, ?, ?, ?, ?)`,
      );
      const hasEv = this.db.prepare("SELECT 1 FROM evictions WHERE seq = ?");
      for (const m of messages) {
        if (hasEv.get(m.seq)) {
          throw new Error(`序号 ${m.seq} 本站已有淘汰依据，与消息正文冲突，拒绝导入`);
        }
        const r = insMsg.run(
          m.seq,
          m.loggerId,
          m.dedupKey,
          canonicalJson(m.payload),
          m.publishedAt,
          importedAt,
        );
        if (Number(r.changes) === 0) messagesDuplicated++;
        else messagesInserted++;
      }

      // 淘汰依据：先按序号排序，校验批次内哈希链并与库存链尖对齐
      const sorted = [...evictions].sort((a, b) => a.seq - b.seq);
      const insEv = this.db.prepare(
        `INSERT OR IGNORE INTO evictions
           (seq, logger_id, dedup_key, payload_hash, prev_hash, evicted_at, imported_at)
         VALUES(?, ?, ?, ?, ?, ?, ?)`,
      );
      const getEv = this.db.prepare("SELECT * FROM evictions WHERE seq = ?");
      let expectedPrev: string | null = null;
      for (const e of sorted) {
        if (getEv.get(e.seq)) {
          evictionsDuplicated++;
          expectedPrev = linkHash(e);
          continue;
        }
        if (expectedPrev === null) {
          const prevRow = getEv.get(e.seq - 1) as EvictionRow | undefined;
          if (prevRow) {
            expectedPrev = linkHash(prevRow);
          } else if (data.evictionAnchorSeq === e.seq - 1) {
            // 锚点恰好是本条前驱（文件覆盖一段连续区间的开头）
            expectedPrev = data.evictionChainAnchor;
          } else if (data.evictionAnchorSeq === 0) {
            // 中转机确认本批之前没有任何淘汰，锚点即 genesis
            expectedPrev = data.evictionChainAnchor;
          } else {
            throw new Error(
              `序号 ${e.seq} 的前驱依据缺失，且文件锚点(seq=${data.evictionAnchorSeq})无法衔接，拒绝导入`,
            );
          }
        }
        if (e.prevHash !== expectedPrev) {
          throw new Error(
            `淘汰依据哈希链校验失败于 seq=${e.seq}：文件可能被篡改或缺漏`,
          );
        }
        insEv.run(
          e.seq,
          e.loggerId,
          e.dedupKey,
          e.payloadHash,
          e.prevHash,
          e.evictedAt,
          importedAt,
        );
        evictionsInserted++;
        expectedPrev = linkHash(e);
      }

      if (messagesInserted + evictionsInserted > 0) {
        setMeta(this.db, "store_version", String(this.storeVersion + 1));
      }
      return {
        messagesInserted,
        messagesDuplicated,
        evictionsInserted,
        evictionsDuplicated,
        storeVersion: this.storeVersion,
      };
    });
  }

  /**
   * 领取当前应处理的一项。
   * 规则：
   *  1. 已领取未确认时返回同一项（重启后依旧），除非该项已失效；
   *  2. 下一个序号有缓存消息 → 交付单条消息；
   *  3. 否则从下一个序号起、连续且“只有淘汰依据”的区段整段交付；
   *  4. 再否则交付缺失区间（gap），由值班员回中转机补传，不可确认。
   */
  claim(): ClaimUnit {
    this.requireInit();
    return this.db.transaction(() => {
      const existing = this.getClaimRow();
      if (existing) {
        const rebuilt = this.tryRebuildClaim(existing);
        if (rebuilt) return rebuilt;
        this.db.prepare("DELETE FROM claim WHERE id = 1").run();
      }

      const next = Math.max(this.startSeq, this.contiguousAckedSeq + 1);
      const msg = this.db.prepare("SELECT * FROM messages WHERE seq = ?").get(next) as
        | MessageRow
        | undefined;

      if (msg) {
        const claimId = uuid();
        this.db
          .prepare(
            `INSERT INTO claim(id, claim_uid, kind, from_seq, to_seq, token_version, created_at)
             VALUES(1, ?, 'message', ?, ?, ?, ?)`,
          )
          .run(claimId, next, next, this.storeVersion, nowIso());
        return {
          type: "message",
          claimId,
          seq: next,
          storeVersion: this.storeVersion,
          message: rowToMessage(msg),
        };
      }

      // 收集从 next 开始连续的淘汰依据段（遇到任何断档即停）
      const basis: EvictionRow[] = [];
      let cursor = next;
      for (;;) {
        const ev = this.db.prepare("SELECT * FROM evictions WHERE seq = ?").get(cursor) as
          | EvictionRow
          | undefined;
        if (!ev) break;
        basis.push(ev);
        cursor++;
      }

      if (basis.length > 0) {
        const claimId = uuid();
        this.db
          .prepare(
            `INSERT INTO claim(id, claim_uid, kind, from_seq, to_seq, token_version, created_at)
             VALUES(1, ?, 'eviction', ?, ?, ?, ?)`,
          )
          .run(claimId, next, basis[basis.length - 1]!.seq, this.storeVersion, nowIso());
        return {
          type: "eviction",
          claimId,
          fromSeq: next,
          toSeq: basis[basis.length - 1]!.seq,
          storeVersion: this.storeVersion,
          basis: basis.map(stripImportedAt),
        };
      }

      const claimId = uuid();
      this.db
        .prepare(
          `INSERT INTO claim(id, claim_uid, kind, from_seq, to_seq, token_version, created_at)
           VALUES(1, ?, 'gap', ?, ?, ?, ?)`,
        )
        .run(claimId, next, next, this.storeVersion, nowIso());
      return {
        type: "gap",
        claimId,
        fromSeq: next,
        storeVersion: this.storeVersion,
        reason: `序号 ${next} 既无缓存消息也无淘汰依据，请回中转机补传该范围`,
      };
    });
  }

  /**
   * 确认当前领取项。令牌（claimId + storeVersion）不符即拒绝；
   * 缺失区间补入内容后，旧区间确认返回 STALE_GAP_FILLED，进度留在原位，
   * 重新领取将按序交付补到的消息。
   */
  confirm(token: ClaimToken): ConfirmOutcome {
    this.requireInit();
    return this.db.transaction(() => {
      const row = this.getClaimRow();
      const acked = this.contiguousAckedSeq;
      if (!row) {
        return {
          ok: false,
          reason: "NO_OUTSTANDING_CLAIM",
          detail: "当前没有未确认的领取项，请先 claim",
          contiguousAckedSeq: acked,
        };
      }

      const tokenMismatch =
        token.claimId !== row.claim_uid || token.storeVersion !== row.token_version;

      if (row.kind === "gap") {
        const nowAvailable =
          (this.db.prepare("SELECT 1 FROM messages WHERE seq = ?").get(row.from_seq) as
            | { 1: number }
            | undefined) ??
          (this.db.prepare("SELECT 1 FROM evictions WHERE seq = ?").get(row.from_seq) as
            | { 1: number }
            | undefined);
        this.db.prepare("DELETE FROM claim WHERE id = 1").run();
        if (nowAvailable) {
          return {
            ok: false,
            reason: "STALE_GAP_FILLED",
            detail: `缺失区间已补入序号 ${row.from_seq} 的内容，原区间确认拒绝；请重新领取并处理补到的消息`,
            contiguousAckedSeq: acked,
          };
        }
        if (tokenMismatch) {
          return {
            ok: false,
            reason: "TOKEN_MISMATCH",
            detail: "领取令牌已过期（站点导入过新内容），请重新领取",
            contiguousAckedSeq: acked,
          };
        }
        return {
          ok: false,
          reason: "GAP_NOT_CONFIRMABLE",
          detail: "缺失区间不能确认，必须先补传消息或淘汰依据",
          contiguousAckedSeq: acked,
        };
      }

      if (tokenMismatch) {
        // 旧令牌一律拒绝，且领取项作废，连续进度留在原位
        this.db.prepare("DELETE FROM claim WHERE id = 1").run();
        return {
          ok: false,
          reason: "TOKEN_MISMATCH",
          detail: "领取令牌与当前待确认项不匹配（可能已导入新内容或已重新领取）",
          contiguousAckedSeq: acked,
        };
      }

      if (row.kind === "message") {
        const expected = Math.max(this.startSeq, acked + 1);
        if (row.from_seq !== expected) {
          this.db.prepare("DELETE FROM claim WHERE id = 1").run();
          return {
            ok: false,
            reason: "TOKEN_MISMATCH",
            detail: `待确认序号 ${row.from_seq} 不是连续下一项 ${expected}`,
            contiguousAckedSeq: acked,
          };
        }
        const msg = this.db.prepare("SELECT * FROM messages WHERE seq = ?").get(row.from_seq) as
          | MessageRow
          | undefined;
        if (!msg) {
          this.db.prepare("DELETE FROM claim WHERE id = 1").run();
          return {
            ok: false,
            reason: "TOKEN_MISMATCH",
            detail: `序号 ${row.from_seq} 的缓存消息已不存在`,
            contiguousAckedSeq: acked,
          };
        }
        this.db.prepare("INSERT OR IGNORE INTO acks(seq) VALUES(?)").run(row.from_seq);
        setMeta(this.db, "acked_seq", String(row.from_seq));
        this.db.prepare("DELETE FROM claim WHERE id = 1").run();
        return { ok: true, kind: "message", advancedToSeq: row.from_seq };
      }

      // eviction：重新核验整段依据仍在、且正好接在连续进度/登记起点之后
      const from = row.from_seq;
      const to = row.to_seq;
      let intact = from === Math.max(this.startSeq, acked + 1);
      if (intact) {
        for (let seq = from; seq <= to; seq++) {
          const ev = this.db.prepare("SELECT 1 FROM evictions WHERE seq = ?").get(seq);
          const conflict = this.db.prepare("SELECT 1 FROM messages WHERE seq = ?").get(seq);
          if (!ev || conflict) {
            intact = false;
            break;
          }
        }
      }
      if (!intact) {
        this.db.prepare("DELETE FROM claim WHERE id = 1").run();
        return {
          ok: false,
          reason: "STALE_EVICTION_CHANGED",
          detail: `淘汰段 [${from}, ${to}] 状态已变化，确认拒绝，进度保留在 ${acked}`,
          contiguousAckedSeq: acked,
        };
      }
      for (let seq = from; seq <= to; seq++) {
        this.db.prepare("INSERT OR IGNORE INTO acks(seq) VALUES(?)").run(seq);
      }
      setMeta(this.db, "acked_seq", String(to));
      this.db.prepare("DELETE FROM claim WHERE id = 1").run();
      return { ok: true, kind: "eviction", advancedToSeq: to };
    });
  }

  /** 生成给中转机的回执文件（不传路径时仅返回回执对象） */
  async exportReceipt(filePath?: string): Promise<ReceiptFile> {
    this.requireInit();
    const ackedSeqs = (
      this.db.prepare("SELECT seq FROM acks ORDER BY seq ASC").all() as { seq: number }[]
    ).map((r) => r.seq);
    const receipt: ReceiptFile = {
      kind: "receipt",
      schemaVersion: 1,
      brokerId: this.brokerId,
      stationId: this.stationId,
      exportedAt: nowIso(),
      contiguousAckedSeq: this.contiguousAckedSeq,
      ackedSeqs,
    };
    if (filePath) {
      await atomicWriteJson(filePath, receipt);
    }
    return receipt;
  }

  status(): StationStatus {
    this.requireInit();
    const cachedMessages = (
      this.db.prepare("SELECT COUNT(*) AS c FROM messages").get() as { c: number }
    ).c;
    const evictionBasisCount = (
      this.db.prepare("SELECT COUNT(*) AS c FROM evictions").get() as { c: number }
    ).c;
    const row = this.getClaimRow();
    return {
      stationId: this.stationId,
      brokerId: this.brokerId,
      startSeq: this.startSeq,
      contiguousAckedSeq: this.contiguousAckedSeq,
      storeVersion: this.storeVersion,
      cachedMessages,
      evictionBasisCount,
      outstandingClaim: row ? this.tryRebuildClaim(row) : null,
    };
  }

  close(): void {
    this.db.close();
  }

  // ---------- 内部辅助 ----------

  private requireInit(): void {
    if (!this.initialized) throw new Error("站点尚未用登记文件初始化");
  }

  private getClaimRow(): ClaimRow | undefined {
    return this.db.prepare("SELECT * FROM claim WHERE id = 1").get() as
      | ClaimRow
      | undefined;
  }

  /** 重启后用库内 claim 行重建交付单元；若已失效返回 undefined 触发重算 */
  private tryRebuildClaim(row: ClaimRow): ClaimUnit | undefined {
    if (row.kind === "message") {
      const msg = this.db.prepare("SELECT * FROM messages WHERE seq = ?").get(row.from_seq) as
        | MessageRow
        | undefined;
      if (!msg) return undefined;
      return {
        type: "message",
        claimId: row.claim_uid,
        seq: row.from_seq,
        storeVersion: row.token_version,
        message: rowToMessage(msg),
      };
    }
    if (row.kind === "eviction") {
      const basis: EvictionBasis[] = [];
      for (let seq = row.from_seq; seq <= row.to_seq; seq++) {
        const ev = this.db.prepare("SELECT * FROM evictions WHERE seq = ?").get(seq) as
          | EvictionRow
          | undefined;
        if (!ev) return undefined;
        basis.push(stripImportedAt(ev));
      }
      return {
        type: "eviction",
        claimId: row.claim_uid,
        fromSeq: row.from_seq,
        toSeq: row.to_seq,
        storeVersion: row.token_version,
        basis,
      };
    }
    // gap：若内容已补入则原领取失效，交由上层重算
    const filled =
      this.db.prepare("SELECT 1 FROM messages WHERE seq = ?").get(row.from_seq) ??
      this.db.prepare("SELECT 1 FROM evictions WHERE seq = ?").get(row.from_seq);
    if (filled) return undefined;
    return {
      type: "gap",
      claimId: row.claim_uid,
      fromSeq: row.from_seq,
      storeVersion: row.token_version,
      reason: `序号 ${row.from_seq} 既无缓存消息也无淘汰依据，请回中转机补传该范围`,
    };
  }
}

function validateMessage(m: Message): void {
  assert(Number.isInteger(m.seq) && m.seq >= 1, "消息 seq 必须是 >=1 的整数");
  assert(typeof m.loggerId === "string" && m.loggerId, "消息 loggerId 非法");
  assert(typeof m.dedupKey === "string" && m.dedupKey, "消息 dedupKey 非法");
  assert(typeof m.publishedAt === "string" && m.publishedAt, "消息 publishedAt 非法");
}

function validateEviction(e: EvictionBasis): void {
  assert(Number.isInteger(e.seq) && e.seq >= 1, "淘汰依据 seq 必须是 >=1 的整数");
  assert(typeof e.payloadHash === "string", "淘汰依据 payloadHash 非法");
  assert(typeof e.prevHash === "string", "淘汰依据 prevHash 非法");
  assert(typeof e.loggerId === "string" && e.loggerId, "淘汰依据 loggerId 非法");
  assert(typeof e.dedupKey === "string" && e.dedupKey, "淘汰依据 dedupKey 非法");
}

function rowToMessage(row: MessageRow): Message {
  return {
    seq: row.seq,
    loggerId: row.logger_id,
    dedupKey: row.dedup_key,
    payload: JSON.parse(row.payload),
    publishedAt: row.published_at,
  };
}

function stripImportedAt(row: EvictionRow): EvictionBasis {
  return {
    seq: row.seq,
    loggerId: row.loggerId,
    dedupKey: row.dedupKey,
    payloadHash: row.payloadHash,
    prevHash: row.prevHash,
    evictedAt: row.evicted_at,
  };
}

/** 一条淘汰依据在哈希链中的后继链接值（与中转机算法保持一致） */
function linkHash(e: Pick<EvictionBasis, "seq" | "loggerId" | "dedupKey" | "payloadHash" | "prevHash">): string {
  return sha256(`${e.prevHash}|${e.seq}|${e.loggerId}|${e.dedupKey}|${e.payloadHash}`);
}
