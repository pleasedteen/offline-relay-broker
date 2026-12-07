/**
 * 全局共享的数据类型定义。
 * 所有落盘/导出文件均使用 JSON，schemaVersion 显式标注版本。
 */

/** 记录器发布的原始载荷（结构对代理透明） */
export type Payload = unknown;

/** 中转机成功发布后确定的一条消息，seq 在该中转机内全局单调递增且连续 */
export interface Message {
  seq: number;
  /** 发布时调用方给出的记录器标识 */
  loggerId: string;
  /** 同一记录器内的幂等键：重复发布返回同一条消息，不产生新序号 */
  dedupKey: string;
  payload: Payload;
  publishedAt: string;
}

/**
 * 淘汰依据：某条已被保留策略删除的消息的不可伪造摘要。
 * 站点无法再拿到正文，但可凭此安全地跳过该序号（整段确认）。
 * prevHash 形成哈希链，便于站点校验依据是否被篡改/缺漏。
 */
export interface EvictionBasis {
  seq: number;
  loggerId: string;
  dedupKey: string;
  payloadHash: string;
  prevHash: string;
  evictedAt: string;
}

/** 站点登记文件（值班员从中转机拷贝到站点） */
export interface RegistrationFile {
  kind: "registration";
  schemaVersion: 1;
  brokerId: string;
  stationId: string;
  /** 站点的处理起点：从该序号（含）开始按统一顺序处理 */
  startSeq: number;
  registeredAt: string;
}

/** 中转机导出的消息/淘汰依据文件 */
export interface ExportFile {
  kind: "export";
  schemaVersion: 1;
  brokerId: string;
  stationId: string;
  /** 请求导出的范围（含端点）；实际内容可因乱序补传、淘汰而部分缺失 */
  rangeFrom: number;
  rangeTo: number;
  exportedAt: string;
  messages: Message[];
  evictions: EvictionBasis[];
  /**
   * 淘汰哈希链锚点：范围起点前一条依据的“链接哈希”；
   * 若范围内第一条依据就是链头（或之前没有任何淘汰），则为 genesis 哈希。
   * 站点据此可在只拿到部分区间文件时校验本批依据的哈希链。
   */
  evictionChainAnchor: string;
  /** 锚点对应的前一序号；为 0 表示 genesis */
  evictionAnchorSeq: number;
}

/** 站点生成的处理回执文件（值班员从站点拷贝回中转机） */
export interface ReceiptFile {
  kind: "receipt";
  schemaVersion: 1;
  brokerId: string;
  stationId: string;
  exportedAt: string;
  /** 截至该序号（含）站点已连续确认处理完成；单调推进，迟到/重复回执不会令其倒退 */
  contiguousAckedSeq: number;
  /** 站点实际确认过的消息序号集合（便于中转机审计），已排序去重 */
  ackedSeqs: number[];
}

/** 站点当前待处理的一个工作单元 */
export type ClaimUnit =
  | {
      type: "message";
      claimId: string;
      seq: number;
      storeVersion: number;
      message: Message;
    }
  | {
      type: "eviction";
      claimId: string;
      /** 连续淘汰段的序号闭区间，值班员整段确认 */
      fromSeq: number;
      toSeq: number;
      storeVersion: number;
      basis: EvictionBasis[];
    }
  | {
      type: "gap";
      claimId: string;
      /** 缺失区间起点（含）；站点对该序号既无缓存也无淘汰依据 */
      fromSeq: number;
      storeVersion: number;
      reason: string;
    };

/** confirm 的结论 */
export type ConfirmOutcome =
  | { ok: true; kind: "message" | "eviction"; advancedToSeq: number }
  | {
      ok: false;
      reason:
        | "NO_OUTSTANDING_CLAIM"
        | "TOKEN_MISMATCH"
        | "GAP_NOT_CONFIRMABLE"
        | "STALE_GAP_FILLED"
        | "STALE_EVICTION_CHANGED";
      detail: string;
      /** 确认被拒后，连续进度停留的位置 */
      contiguousAckedSeq: number;
    };

export interface StationProgress {
  stationId: string;
  startSeq: number;
  contiguousAckedSeq: number;
  /** 中转机视角下，该站尚未确认的消息条数（仅统计仍保留在库的） */
  pendingRetained: number;
}

export interface BrokerStats {
  brokerId: string;
  retention: number;
  nextSeq: number;
  retainedMessages: number;
  evictedCount: number;
  stations: StationProgress[];
}

export interface StationStatus {
  stationId: string;
  brokerId: string;
  startSeq: number;
  contiguousAckedSeq: number;
  storeVersion: number;
  cachedMessages: number;
  evictionBasisCount: number;
  outstandingClaim: ClaimUnit | null;
}
