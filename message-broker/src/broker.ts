import { Db, migrateBroker, getMeta, setMeta, getMetaInt, isConstraintError } from "./store/db.ts";
import type {
  BrokerStats,
  EvictionBasis,
  ExportFile,
  Message,
  ReceiptFile,
  RegistrationFile,
  StationProgress,
} from "./types.ts";
import { atomicWriteJson, canonicalJson, nowIso, sha256, uuid } from "./util.ts";

export interface BrokerOptions {
  /** 只保留最近多少条消息；超出后最旧的消息被淘汰，仅留淘汰依据 */
  retention: number;
}

export interface PublishResult {
  message: Message;
  /** 本次调用是否新建（false 表示命中记录器幂等键，返回旧消息） */
  created: boolean;
  /** 本次发布连带淘汰的消息数 */
  evicted: number;
}

interface MessageRow {
  seq: number;
  logger_id: string;
  dedup_key: string;
  payload: string;
  published_at: string;
}

interface EvictionRow {
  seq: number;
  logger_id: string;
  dedup_key: string;
  payload_hash: string;
  prev_hash: string;
  evicted_at: string;
}

/**
 * 中转机：为所有成功发布的消息确定全局统一顺序，按保留策略淘汰旧消息，
 * 向隔离站点导出消息/淘汰依据，并导入站点回执、跟踪连续处理进度。
 */
export class Broker {
  readonly db: Db;
  readonly brokerId: string;
  retention: number;

  constructor(dbPath: string, options: BrokerOptions) {
    if (!Number.isInteger(options.retention) || options.retention < 1) {
      throw new Error("retention 必须是 >= 1 的整数");
    }
    this.db = new Db(dbPath);
    migrateBroker(this.db);
    const existing = getMeta(this.db, "broker_id");
    if (existing) {
      this.brokerId = existing;
    } else {
      this.brokerId = `broker-${uuid()}`;
      setMeta(this.db, "broker_id", this.brokerId);
      setMeta(this.db, "next_seq", "1");
      setMeta(this.db, "eviction_prev_hash", this.genesisHash());
    }
    // 保留条数可在重启时调整（运维配置），始终以最新配置为准
    this.retention = options.retention;
    setMeta(this.db, "retention", String(this.retention));
  }

  private genesisHash(): string {
    return sha256(`eviction-genesis:${this.brokerId}`);
  }

  get nextSeq(): number {
    return getMetaInt(this.db, "next_seq", 1);
  }

  /**
   * 记录器发布事件（异步：内部对多进程锁竞争做指数退避重试）。
   * 同一 (loggerId, dedupKey) 重复发布返回原消息，不占用新序号；
   * 即使原消息已被保留策略淘汰，永久去重索引仍能识别重复发布。
   * 多记录器并发调用时，写事务 + 去重主键保证序号连续、不重不漏；
   * 若在唯一约束上输给并发事务，按幂等读取胜者结果返回。
   */
  async publish(loggerId: string, dedupKey: string, payload: unknown): Promise<PublishResult> {
    if (!loggerId || typeof loggerId !== "string") throw new Error("loggerId 不能为空");
    if (!dedupKey || typeof dedupKey !== "string") throw new Error("dedupKey 不能为空");

    try {
      return await this.db.withRetry(
        () => this.publishInTransaction(loggerId, dedupKey, payload),
        "publish",
      );
    } catch (err) {
      if (!isConstraintError(err)) throw err;
      // 并发下另一个事务先提交了同一 (logger, dedupKey)：读取胜者，幂等返回
      return this.db.transaction(() => this.readExistingPublish(loggerId, dedupKey, err));
    }
  }

  private readExistingPublish(
    loggerId: string,
    dedupKey: string,
    originalErr: unknown,
  ): PublishResult {
    const winner = this.db
      .prepare("SELECT * FROM dedup_index WHERE logger_id = ? AND dedup_key = ?")
      .get(loggerId, dedupKey) as
      | { seq: number; state: "retained" | "evicted" }
      | undefined;
    if (!winner) throw originalErr;
    if (winner.state === "retained") {
      const row = this.db.prepare("SELECT * FROM messages WHERE seq = ?").get(winner.seq) as
        | MessageRow
        | undefined;
      if (!row) throw new Error("去重索引与消息表不一致，内部错误");
      return { message: rowToMessage(row), created: false, evicted: 0 };
    }
    const evRow = this.db.prepare("SELECT * FROM evictions WHERE seq = ?").get(winner.seq) as
      | EvictionRow
      | undefined;
    if (!evRow) throw new Error("已淘汰消息缺少淘汰依据，内部错误");
    return {
      message: {
        seq: evRow.seq,
        loggerId: evRow.logger_id,
        dedupKey: evRow.dedup_key,
        payload: { __evicted: true, payloadHash: evRow.payload_hash },
        publishedAt: evRow.evicted_at,
      },
      created: false,
      evicted: 0,
    };
  }

  private publishInTransaction(
    loggerId: string,
    dedupKey: string,
    payload: unknown,
  ): PublishResult {
    const existing = this.db
      .prepare("SELECT * FROM dedup_index WHERE logger_id = ? AND dedup_key = ?")
      .get(loggerId, dedupKey) as
      | { seq: number; state: "retained" | "evicted" }
      | undefined;
    if (existing) {
      if (existing.state === "retained") {
        const row = this.db.prepare("SELECT * FROM messages WHERE seq = ?").get(existing.seq) as
          | MessageRow
          | undefined;
        if (row) return { message: rowToMessage(row), created: false, evicted: 0 };
        throw new Error("去重索引与消息表不一致，内部错误");
      }
      // 原消息已淘汰：永久幂等，返回精简占位消息（正文已不可恢复）
      const evRow = this.db
        .prepare("SELECT * FROM evictions WHERE seq = ?")
        .get(existing.seq) as EvictionRow | undefined;
      if (!evRow) throw new Error("已淘汰消息缺少淘汰依据，内部错误");
      return {
        message: {
          seq: evRow.seq,
          loggerId: evRow.logger_id,
          dedupKey: evRow.dedup_key,
          payload: { __evicted: true, payloadHash: evRow.payload_hash },
          publishedAt: evRow.evicted_at,
        },
        created: false,
        evicted: 0,
      };
    }

    const seq = this.nextSeq;
    const publishedAt = nowIso();
    this.db
      .prepare(
        `INSERT INTO messages(seq, logger_id, dedup_key, payload, published_at)
         VALUES(?, ?, ?, ?, ?)`,
      )
      .run(seq, loggerId, dedupKey, canonicalJson(payload), publishedAt);
    this.db
      .prepare(
        `INSERT INTO dedup_index(logger_id, dedup_key, seq, state)
         VALUES(?, ?, ?, 'retained')`,
      )
      .run(loggerId, dedupKey, seq);
    setMeta(this.db, "next_seq", String(seq + 1));

    const evicted = this.enforceRetention();
    const row = this.db.prepare("SELECT * FROM messages WHERE seq = ?").get(seq) as
      | MessageRow
      | undefined;
    if (!row) {
      // retention 至少为 1，新消息不可能立刻被淘汰
      throw new Error("发布后消息缺失，内部错误");
    }
    return { message: rowToMessage(row), created: true, evicted };
  }

  /**
   * 保留窗口：超出 retention 的最旧消息逐条淘汰，
   * 每条生成带哈希链的淘汰依据。慢站积压不影响发布与淘汰。
   */
  private enforceRetention(): number {
    const retained = (
      this.db.prepare("SELECT COUNT(*) AS c FROM messages").get() as { c: number }
    ).c;
    const overflow = retained - this.retention;
    if (overflow <= 0) return 0;

    const oldest = this.db
      .prepare("SELECT * FROM messages ORDER BY seq ASC LIMIT ?")
      .all(overflow) as MessageRow[];

    let tip = getMeta(this.db, "eviction_prev_hash") ?? this.genesisHash();
    const evictedAt = nowIso();
    const insertEv = this.db.prepare(
      `INSERT INTO evictions(seq, logger_id, dedup_key, payload_hash, prev_hash, evicted_at)
       VALUES(?, ?, ?, ?, ?, ?)`,
    );
    const delMsg = this.db.prepare("DELETE FROM messages WHERE seq = ?");
    const markEvicted = this.db.prepare(
      `UPDATE dedup_index SET state = 'evicted' WHERE logger_id = ? AND dedup_key = ?`,
    );

    for (const row of oldest) {
      const payloadHash = sha256(row.payload);
      const prevHash = tip;
      insertEv.run(
        row.seq,
        row.logger_id,
        row.dedup_key,
        payloadHash,
        prevHash,
        evictedAt,
      );
      markEvicted.run(row.logger_id, row.dedup_key);
      delMsg.run(row.seq);
      tip = sha256(
        `${prevHash}|${row.seq}|${row.logger_id}|${row.dedup_key}|${payloadHash}`,
      );
    }
    setMeta(this.db, "eviction_prev_hash", tip);
    return oldest.length;
  }

  /**
   * 站点登记：从登记时刻（当前 nextSeq）起独立按统一顺序处理。
   * 可选 startSeq 让站点从某个历史序号开始处理（例如运维约定的加入点），
   * 不能指向尚未发布的序号。重复登记幂等，返回同一登记信息。
   */
  registerStation(stationId: string, startSeq?: number): RegistrationFile {
    if (!stationId || typeof stationId !== "string") throw new Error("stationId 不能为空");
    return this.db.transaction(() => {
      const existing = this.db
        .prepare("SELECT * FROM stations WHERE station_id = ?")
        .get(stationId) as
        | { station_id: string; start_seq: number; registered_at: string }
        | undefined;
      if (existing) {
        return {
          kind: "registration",
          schemaVersion: 1,
          brokerId: this.brokerId,
          stationId,
          startSeq: existing.start_seq,
          registeredAt: existing.registered_at,
        };
      }
      const effectiveStart = startSeq ?? this.nextSeq;
      if (!Number.isInteger(effectiveStart) || effectiveStart < 1) {
        throw new Error("startSeq 必须是 >=1 的整数");
      }
      if (effectiveStart > this.nextSeq) {
        throw new Error(
          `startSeq=${effectiveStart} 超出已发布范围（当前 nextSeq=${this.nextSeq}）`,
        );
      }
      const startSeqValue = effectiveStart;
      const registeredAt = nowIso();
      this.db
        .prepare(
          `INSERT INTO stations(station_id, start_seq, acked_seq, registered_at)
           VALUES(?, ?, 0, ?)`,
        )
        .run(stationId, startSeqValue, registeredAt);
      return {
        kind: "registration",
        schemaVersion: 1,
        brokerId: this.brokerId,
        stationId,
        startSeq: startSeqValue,
        registeredAt,
      };
    });
  }

  async writeRegistrationFile(
    stationId: string,
    filePath: string,
    startSeq?: number,
  ): Promise<RegistrationFile> {
    const reg = this.registerStation(stationId, startSeq);
    await atomicWriteJson(filePath, reg);
    return reg;
  }

  /**
   * 按范围导出（含端点）。可先导出新批次、再补传旧范围；
   * 已淘汰的序号不出现在 messages，而在 evictions 中给出淘汰依据。
   */
  export(stationId: string, rangeFrom?: number, rangeTo?: number): ExportFile {
    const station = this.db
      .prepare("SELECT * FROM stations WHERE station_id = ?")
      .get(stationId) as
      | { station_id: string; start_seq: number }
      | undefined;
    if (!station) throw new Error(`站点 ${stationId} 尚未在中转机登记`);

    const latest = this.nextSeq - 1;
    const from = rangeFrom ?? station.start_seq;
    const to = rangeTo ?? latest;
    if (!Number.isInteger(from) || !Number.isInteger(to) || from < 1 || to < from) {
      throw new Error(`非法导出范围 [${rangeFrom}, ${rangeTo}]`);
    }

    const messages = (
      this.db
        .prepare("SELECT * FROM messages WHERE seq BETWEEN ? AND ? ORDER BY seq ASC")
        .all(from, to) as MessageRow[]
    ).map(rowToMessage);

    const evictions = (
      this.db
        .prepare("SELECT * FROM evictions WHERE seq BETWEEN ? AND ? ORDER BY seq ASC")
        .all(from, to) as EvictionRow[]
    ).map(rowToEviction);

    // 计算本批淘汰依据的哈希链锚点（范围内第一条依据的前驱链接值）
    const firstEvSeq = evictions.length > 0 ? evictions[0]!.seq : null;
    let evictionChainAnchor = this.genesisHash();
    let evictionAnchorSeq = 0;
    if (firstEvSeq !== null) {
      const prevRow = this.db
        .prepare("SELECT * FROM evictions WHERE seq = ?")
        .get(firstEvSeq - 1) as EvictionRow | undefined;
      if (prevRow) {
        evictionChainAnchor = evictionLinkHash(prevRow);
        evictionAnchorSeq = prevRow.seq;
      }
    }

    return {
      kind: "export",
      schemaVersion: 1,
      brokerId: this.brokerId,
      stationId,
      rangeFrom: from,
      rangeTo: to,
      exportedAt: nowIso(),
      messages,
      evictions,
      evictionChainAnchor,
      evictionAnchorSeq,
    };
  }

  async writeExportFile(
    stationId: string,
    filePath: string,
    rangeFrom?: number,
    rangeTo?: number,
  ): Promise<ExportFile> {
    const data = this.export(stationId, rangeFrom, rangeTo);
    await atomicWriteJson(filePath, data);
    return data;
  }

  /**
   * 导入站点回执：连续进度只增不减，重复/迟到回执不会让进度倒退。
   */
  importReceipt(receipt: ReceiptFile): {
    stationId: string;
    previousAcked: number;
    currentAcked: number;
    applied: boolean;
    duplicate: boolean;
  } {
    if (receipt.kind !== "receipt" || receipt.schemaVersion !== 1) {
      throw new Error("非法回执文件：kind/schemaVersion 不匹配");
    }
    if (receipt.brokerId !== this.brokerId) {
      throw new Error(`回执属于其他中转机 ${receipt.brokerId}`);
    }
    if (!Number.isInteger(receipt.contiguousAckedSeq) || receipt.contiguousAckedSeq < 0) {
      throw new Error("回执中的 contiguousAckedSeq 非法");
    }

    return this.db.transaction(() => {
      const station = this.db
        .prepare("SELECT * FROM stations WHERE station_id = ?")
        .get(receipt.stationId) as
        | { station_id: string; acked_seq: number }
        | undefined;
      if (!station) throw new Error(`未知站点 ${receipt.stationId}，请先在中转机登记`);

      const previous = station.acked_seq;
      const incoming = receipt.contiguousAckedSeq;

      if (incoming <= previous) {
        // 重复或迟到回执：进度保持原位，记录审计（去重）
        this.tryLogReceipt(receipt.stationId, incoming, false);
        return {
          stationId: receipt.stationId,
          previousAcked: previous,
          currentAcked: previous,
          applied: false,
          duplicate: true,
        };
      }

      this.db
        .prepare("UPDATE stations SET acked_seq = ? WHERE station_id = ?")
        .run(incoming, receipt.stationId);
      this.tryLogReceipt(receipt.stationId, incoming, true);
      return {
        stationId: receipt.stationId,
        previousAcked: previous,
        currentAcked: incoming,
        applied: true,
        duplicate: false,
      };
    });
  }

  private tryLogReceipt(stationId: string, ackedSeq: number, _isNew: boolean): void {
    this.db
      .prepare(
        `INSERT OR IGNORE INTO receipt_log(station_id, acked_seq, received_at)
         VALUES(?, ?, ?)`,
      )
      .run(stationId, ackedSeq, nowIso());
  }

  /** 各站连续处理进度（回执导入后可随时查看） */
  progress(): StationProgress[] {
    const stations = this.db
      .prepare("SELECT * FROM stations ORDER BY station_id ASC")
      .all() as { station_id: string; start_seq: number; acked_seq: number }[];
    return stations.map((s) => ({
      stationId: s.station_id,
      startSeq: s.start_seq,
      contiguousAckedSeq: s.acked_seq,
      pendingRetained: (
        this.db
          .prepare(
            `SELECT COUNT(*) AS c FROM messages
             WHERE seq > ? AND seq >= ?`,
          )
          .get(s.acked_seq, s.start_seq) as { c: number }
      ).c,
    }));
  }

  stats(): BrokerStats {
    const retainedMessages = (
      this.db.prepare("SELECT COUNT(*) AS c FROM messages").get() as { c: number }
    ).c;
    const evictedCount = (
      this.db.prepare("SELECT COUNT(*) AS c FROM evictions").get() as { c: number }
    ).c;
    return {
      brokerId: this.brokerId,
      retention: this.retention,
      nextSeq: this.nextSeq,
      retainedMessages,
      evictedCount,
      stations: this.progress(),
    };
  }

  close(): void {
    this.db.close();
  }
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

function rowToEviction(row: EvictionRow): EvictionBasis {
  return {
    seq: row.seq,
    loggerId: row.logger_id,
    dedupKey: row.dedup_key,
    payloadHash: row.payload_hash,
    prevHash: row.prev_hash,
    evictedAt: row.evicted_at,
  };
}

/** 一条淘汰依据在哈希链中的后继链接值（与站点侧算法保持一致） */
function evictionLinkHash(row: EvictionRow): string {
  return sha256(
    `${row.prev_hash}|${row.seq}|${row.logger_id}|${row.dedup_key}|${row.payload_hash}`,
  );
}
