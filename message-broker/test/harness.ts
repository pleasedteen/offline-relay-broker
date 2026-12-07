/**
 * 本地消息代理全流程夹具（零依赖，node --experimental-strip-types 直接运行）。
 *
 * 覆盖：
 *  A. 多记录器并发发布、全局统一顺序、记录器幂等（含已淘汰事件的永久幂等）
 *  B. 保留条数淘汰 + 哈希链淘汰依据；慢站积压时照常发布
 *  C. 乱序/重复/重叠导入去重，导入成功后原文件移走
 *  D. 按序领取/确认、淘汰段整段确认、串行领取
 *  E. 回执交换、重复/迟到回执不让进度倒退、中转机查看各站连续进度
 *  F. 站点/中转机重启续接（未确认消息与缺失区间领取都能再次领取）
 *  G. 关键流程：领取缺失区间 -> 补入一条消息 -> 确认原区间被拒 ->
 *     重启后再次领取 -> 补到的消息仍被处理
 *  H. 缺失区间补入淘汰依据 -> 整段确认
 */
import { rm, mkdir, readdir, access } from "node:fs/promises";
import * as path from "node:path";
import { Worker } from "node:worker_threads";
import { Broker } from "../src/broker.ts";
import { Station, type ClaimToken } from "../src/station.ts";
import type {
  ClaimUnit,
  EvictionBasis,
  ExportFile,
  ReceiptFile,
} from "../src/types.ts";
import { atomicWriteJson, sha256 } from "../src/util.ts";

const ROOT = path.resolve("work/test-run");
let pass = 0;
let fail = 0;
const failures: string[] = [];

function check(name: string, cond: boolean, detail = ""): void {
  if (cond) {
    pass++;
    console.log(`  ✓ ${name}`);
  } else {
    fail++;
    failures.push(`${name} ${detail}`);
    console.log(`  ✗ ${name} ${detail}`);
  }
}

function eq(name: string, actual: unknown, expected: unknown): void {
  check(
    name,
    JSON.stringify(actual) === JSON.stringify(expected),
    `实际=${JSON.stringify(actual)} 期望=${JSON.stringify(expected)}`,
  );
}

async function exists(p: string): Promise<boolean> {
  try {
    await access(p);
    return true;
  } catch {
    return false;
  }
}

function delay(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/** 校验淘汰依据哈希链：从 genesis 起逐条链接 */
function expectIntactChain(broker: Broker, evictions: EvictionBasis[]): void {
  let prev = sha256(`eviction-genesis:${broker.brokerId}`);
  for (const e of evictions) {
    if (e.prevHash !== prev) throw new Error(`哈希链断裂于 seq=${e.seq}`);
    prev = sha256(`${e.prevHash}|${e.seq}|${e.loggerId}|${e.dedupKey}|${e.payloadHash}`);
  }
}

/** 站点循环领取并确认，直到遇到 gap 或达到目标序号，返回处理过的消息序号 */
function drainMessages(station: Station, untilSeq: number): number[] {
  const processed: number[] = [];
  for (let guard = 0; guard < 10_000; guard++) {
    const unit = station.claim();
    if (unit.type === "gap") break;
    const token: ClaimToken = { claimId: unit.claimId, storeVersion: unit.storeVersion };
    if (unit.type === "message") {
      if (unit.seq > untilSeq) throw new Error("意外越过目标序号");
      const r = station.confirm(token);
      if (!r.ok) throw new Error(`消息确认失败: ${JSON.stringify(r)}`);
      processed.push(unit.seq);
    } else {
      const r = station.confirm(token);
      if (!r.ok) throw new Error(`淘汰段确认失败: ${JSON.stringify(r)}`);
    }
    if (station.contiguousAckedSeq >= untilSeq) break;
  }
  return processed;
}

async function main(): Promise<void> {
  const startedAt = Date.now();
  await rm(ROOT, { recursive: true, force: true });
  await mkdir(ROOT, { recursive: true });

  const brokerDb = path.join(ROOT, "broker.sqlite");
  const inbox: Record<string, string> = {};
  const archive: Record<string, string> = {};
  for (const id of ["S1", "S2"]) {
    inbox[id] = path.join(ROOT, `inbox-${id}`);
    archive[id] = path.join(ROOT, `archive-${id}`);
    await mkdir(inbox[id], { recursive: true });
  }

  const RETENTION = 6;
  const broker = new Broker(brokerDb, { retention: RETENTION });

  // ================================================================
  console.log("\n[A] 多记录器并发发布 + 统一顺序 + 幂等");
  const LOGGER_COUNT = 4;
  const PER_LOGGER = 12; // 共 48 条
  const publishTimeline: { seq: number; loggerId: string; dedupKey: string }[] = [];
  const tasks: Promise<void>[] = [];
  for (let l = 0; l < LOGGER_COUNT; l++) {
    const loggerId = `logger-${l}`;
    tasks.push(
      (async () => {
        for (let i = 0; i < PER_LOGGER; i++) {
          await delay(Math.floor(Math.random() * 3)); // 交错制造真并发
          const r = await broker.publish(loggerId, `evt-${i}`, {
            logger: loggerId,
            index: i,
            temp: 20 + i,
          });
          if (r.created) {
            publishTimeline.push({
              seq: r.message.seq,
              loggerId,
              dedupKey: r.message.dedupKey,
            });
          }
        }
      })(),
    );
  }
  await Promise.all(tasks);

  const total = LOGGER_COUNT * PER_LOGGER;
  eq("并发发布 48 条后 nextSeq=49", broker.nextSeq, total + 1);
  const seqs = publishTimeline.map((e) => e.seq).sort((a, b) => a - b);
  eq("序号 1..48 连续不重不漏", seqs, Array.from({ length: total }, (_, i) => i + 1));

  // 仍在保留窗口内事件的幂等
  const recent = await broker.publish("logger-0", "evt-11", { changed: true });
  check("重复 (logger,dedup) 幂等不新建", recent.created === false);
  eq("幂等发布后 nextSeq 不变", broker.nextSeq, total + 1);
  // 已淘汰事件重发：永久去重索引拦截
  const oldEvt = await broker.publish("logger-1", "evt-0", { changed: true });
  check("已淘汰事件重发仍幂等", oldEvt.created === false);
  eq("重发已淘汰事件不占新序号", broker.nextSeq, total + 1);

  // ================================================================
  console.log("\n[B] 保留淘汰 + 哈希链 + 慢站积压照常发布");
  const stats1 = broker.stats();
  eq(`库内只保留最近 ${RETENTION} 条`, stats1.retainedMessages, RETENTION);
  eq(`已淘汰 ${total - RETENTION} 条并留下依据`, stats1.evictedCount, total - RETENTION);

  // 慢站 S1 完全不处理，继续发布 8 条 -> 积压且淘汰照常
  for (let i = 0; i < 8; i++) await broker.publish("logger-9", `late-${i}`, { i });
  const stats2 = broker.stats();
  eq("慢站积压期间发布继续，nextSeq=57", stats2.nextSeq, total + 9);
  eq("保留窗口恒定", stats2.retainedMessages, RETENTION);
  eq("淘汰依据增长到 50 条", stats2.evictedCount, total + 8 - RETENTION);

  // 站点登记（此刻共 56 条消息）：S1 从历史序号 51 起加入，S2 显式从 seq=1 全程处理
  const regS1 = broker.registerStation("S1", 51);
  const regS2 = broker.registerStation("S2", 1);
  eq("S1 登记起点为指定的 51", regS1.startSeq, 51);
  eq("S2 登记起点为指定的 1", regS2.startSeq, 1);
  eq("重复登记幂等且起点不变", broker.registerStation("S1").startSeq, 51);
  // 登记不能指向尚未发布的序号
  let regRejected = false;
  try {
    broker.registerStation("Sx", 999);
  } catch {
    regRejected = true;
  }
  check("登记起点超出已发布范围时被拒绝", regRejected);

  const allEvictions = broker.export("S2", 1, 48).evictions;
  eq("淘汰依据覆盖 1..48", allEvictions.map((e) => e.seq), Array.from({ length: 48 }, (_, i) => i + 1));
  expectIntactChain(broker, allEvictions);
  check("淘汰依据哈希链完整", true);
  const anchorInfo = broker.export("S2", 10, 20);
  check("部分区间导出携带链锚点", typeof anchorInfo.evictionChainAnchor === "string");
  eq("锚点序号为区间起点前驱", anchorInfo.evictionAnchorSeq, 9);

  // ================================================================
  console.log("\n[C] 站点初始化 + 乱序/重复/重叠导入，原文件移走");
  const s1Db = path.join(ROOT, "S1.sqlite");
  const s2Db = path.join(ROOT, "S2.sqlite");
  const station1 = new Station(s1Db);
  const station2 = new Station(s2Db);
  station1.initFromRegistration(regS1);
  station2.initFromRegistration(regS2);
  eq("S1 初始高水位为 0", station1.contiguousAckedSeq, 0);
  check("未初始化站点拒绝操作", (() => {
    const s = new Station(path.join(ROOT, "fresh.sqlite"));
    try {
      s.claim();
      return false;
    } catch {
      s.close();
      return true;
    }
  })());

  // S1：先带走新批次 53..56，再补传旧范围 51..52，再导入重叠批次 52..55
  // 注：保留窗口=6，当前在库消息为 51..56（共 6 条）；1..50 只有淘汰依据
  const batchNew = broker.export("S1", 53, 56);
  const batchOld = broker.export("S1", 51, 52);
  const batchOverlap = broker.export("S1", 52, 55);
  const fNew = path.join(inbox.S1, "batch-new.json");
  const fOld = path.join(inbox.S1, "batch-old.json");
  const fOverlap = path.join(inbox.S1, "batch-overlap.json");
  await atomicWriteJson(fNew, batchNew);
  await atomicWriteJson(fOld, batchOld);
  await atomicWriteJson(fOverlap, batchOverlap);
  eq("新批次含 4 条在库消息", batchNew.messages.length, 4);
  eq("旧批次含 2 条在库消息", batchOld.messages.length, 2);

  const imp1 = await station1.importExportFile(fNew, archive.S1);
  eq("首批导入 4 条新消息", imp1.messagesInserted, 4);
  check("导入成功后原文件已移走", !(await exists(fNew)));
  eq("归档目录出现 1 个文件", (await readdir(path.join(archive.S1))).length, 1);

  const imp2 = await station1.importExportFile(fOld, archive.S1);
  eq("旧范围补传导入 2 条", imp2.messagesInserted, 2);
  const imp3 = await station1.importExportFile(fOverlap, archive.S1);
  eq("重叠批次 0 新增", imp3.messagesInserted, 0);
  eq("重叠批次重复 4 条", imp3.messagesDuplicated, 4);
  check("三个原文件都已移走", !(await exists(fOld)) && !(await exists(fOverlap)));
  eq("S1 缓存只存 6 条（51-56 各一份）", station1.status().cachedMessages, 6);
  check("有新内容导入时 storeVersion 递增", station1.storeVersion >= 2);

  const vBefore = station1.storeVersion;
  const dupFile = path.join(inbox.S1, "dup.json");
  await atomicWriteJson(dupFile, batchOverlap);
  const imp4 = await station1.importExportFile(dupFile, archive.S1);
  eq("重复文件导入 0 新增", imp4.messagesInserted, 0);
  eq("无新内容时 storeVersion 不变", station1.storeVersion, vBefore);

  // S2：整范围导入 1..56，包含淘汰依据 1..50 与消息 51..56
  const full = broker.export("S2", 1, 56);
  eq("S2 导出含 50 条淘汰依据", full.evictions.length, 50);
  const fFull = path.join(inbox.S2, "full.json");
  await atomicWriteJson(fFull, full);
  await station2.importExportFile(fFull, archive.S2);
  const st2 = station2.status();
  check("S2 同时缓存消息与淘汰依据", st2.cachedMessages > 0 && st2.evictionBasisCount > 0);

  // 再用一个“乱序拆分”的文件覆盖 S2 的 10..20 段（全部重复，验证链锚点路径）
  const split = broker.export("S2", 10, 20);
  const fSplit = path.join(inbox.S2, "split.json");
  await atomicWriteJson(fSplit, split);
  const impSplit = await station2.importExportFile(fSplit, archive.S2);
  eq("拆分补传全部为重复淘汰依据", impSplit.evictionsDuplicated, 11);

  // ================================================================
  console.log("\n[D] 按序领取/确认 + 串行领取");
  const firstClaim = station1.claim();
  eq("首次领取 seq=51（S1 缓存从 51 起）", firstClaim.type === "message" && firstClaim.seq, 51);
  const again = station1.claim();
  eq("未确认前重复领取返回同一项（同一 claimId）", again.claimId, firstClaim.claimId);
  const processedS1 = drainMessages(station1, 56);
  eq("S1 按序处理 51..56 共 6 条", processedS1, [51, 52, 53, 54, 55, 56]);
  eq("S1 连续高水位推进到 56", station1.contiguousAckedSeq, 56);
  const gapAfterDrain = station1.claim();
  eq("处理完缓存后领取到 gap", gapAfterDrain.type, "gap");
  eq("gap 起点为下一个序号 57", gapAfterDrain.type === "gap" && gapAfterDrain.fromSeq, 57);

  // S2：1..50 淘汰依据整段确认一次，51..56 消息逐条处理
  const evClaim = station2.claim();
  check(
    "S2 先领取淘汰整段 [1,50]",
    evClaim.type === "eviction" && evClaim.fromSeq === 1 && evClaim.toSeq === 50,
  );
  eq("淘汰段携带 50 条依据", evClaim.type === "eviction" && evClaim.basis.length, 50);
  const evOk = station2.confirm({
    claimId: evClaim.claimId,
    storeVersion: evClaim.storeVersion,
  });
  check("淘汰段整段确认成功", evOk.ok && evOk.advancedToSeq === 50);
  const processedS2 = drainMessages(station2, 56);
  eq("S2 随后逐条处理 51..56", processedS2, [51, 52, 53, 54, 55, 56]);
  eq("S2 连续高水位 56", station2.contiguousAckedSeq, 56);

  const bad = station2.confirm({ claimId: "nonexistent", storeVersion: 0 });
  check("无领取项时确认报 NO_OUTSTANDING_CLAIM", !bad.ok && bad.reason === "NO_OUTSTANDING_CLAIM");

  // ================================================================
  console.log("\n[E] 回执交换 + 重复/迟到回执不倒退 + 进度查询");
  const receiptS1 = await station1.exportReceipt();
  const receiptS2 = await station2.exportReceipt();
  const r1 = broker.importReceipt(receiptS1);
  check("S1 回执应用成功", r1.applied && r1.currentAcked === 56);
  const r1Dup = broker.importReceipt(receiptS1);
  check("重复回执不重复应用", r1Dup.applied === false && r1Dup.duplicate === true);
  // 回执顺序：先到一个低水位回执(30)，再到真实高水位回执(56)，最后混入更旧/重复回执
  const staleReceipt: ReceiptFile = { ...receiptS2, contiguousAckedSeq: 30, ackedSeqs: [] };
  const r2Stale = broker.importReceipt(staleReceipt);
  check("首个回执(30)从初始水位 0 正常应用", r2Stale.applied === true && r2Stale.currentAcked === 30);
  const r2 = broker.importReceipt(receiptS2);
  check("S2 真实回执(56)推进进度", r2.applied && r2.currentAcked === 56);
  // 再送一次更旧的回执与重复回执，进度不能倒退
  const r2StaleAgain = broker.importReceipt(staleReceipt);
  check("更旧的迟到回执(30)不能让进度倒退", r2StaleAgain.applied === false && r2StaleAgain.currentAcked === 56);
  const r2Dup = broker.importReceipt(receiptS2);
  check("重复回执(56)不重复应用", r2Dup.applied === false && r2Dup.currentAcked === 56);

  // 独立站点 S3：手工构造先高后低的回执，验证低水位必拒、进度不倒退
  broker.registerStation("S3", 1);
  const highReceipt: ReceiptFile = {
    kind: "receipt",
    schemaVersion: 1,
    brokerId: broker.brokerId,
    stationId: "S3",
    exportedAt: new Date().toISOString(),
    contiguousAckedSeq: 40,
    ackedSeqs: Array.from({ length: 40 }, (_, i) => i + 1),
  };
  const r3High = broker.importReceipt(highReceipt);
  check("S3 高水位回执(40)应用", r3High.applied && r3High.currentAcked === 40);
  const lowReceipt = { ...highReceipt, contiguousAckedSeq: 10, ackedSeqs: [10] };
  const r3Low = broker.importReceipt(lowReceipt);
  check("S3 迟到低水位回执(10)被拒且进度停留 40", !r3Low.applied && r3Low.currentAcked === 40);
  const progress = broker.progress();
  const p1 = progress.find((p) => p.stationId === "S1")!;
  const p2 = progress.find((p) => p.stationId === "S2")!;
  eq("S1 连续进度 56", p1.contiguousAckedSeq, 56);
  eq("S2 连续进度 56", p2.contiguousAckedSeq, 56);

  // ================================================================
  console.log("\n[F] 重启续接：站点与中转机重开后状态完整");
  station1.close();
  station2.close();
  broker.close();
  const broker2 = new Broker(brokerDb, { retention: RETENTION });
  const s1b = new Station(s1Db);
  eq("中转机重启后 nextSeq 保持 57", broker2.nextSeq, 57);
  eq("S1 重启后高水位保持 56", s1b.contiguousAckedSeq, 56);
  const gapAgain = s1b.claim();
  eq("重启后仍能领取未决 gap(57)", gapAgain.type === "gap" && gapAgain.fromSeq, 57);

  await broker2.publish("logger-1", "evt-restart", { hello: "restart" }); // seq=57
  const afterRestart = broker2.export("S1", 57, 57);
  const f58 = path.join(inbox.S1, "b57.json");
  await atomicWriteJson(f58, afterRestart);
  await s1b.importExportFile(f58, archive.S1);
  const staleConfirm = s1b.confirm({
    claimId: gapAgain.claimId,
    storeVersion: gapAgain.storeVersion,
  });
  check(
    "补入后用原 gap 令牌确认被拒 STALE_GAP_FILLED",
    !staleConfirm.ok && staleConfirm.reason === "STALE_GAP_FILLED",
  );
  eq("拒绝后进度留在原位 56", staleConfirm.contiguousAckedSeq, 56);
  const claim57 = s1b.claim();
  eq("重新按序领取到补入的消息 57", claim57.type === "message" && claim57.seq, 57);
  const ok57 = s1b.confirm({ claimId: claim57.claimId, storeVersion: claim57.storeVersion });
  check("补到的消息仍被正常确认", ok57.ok && ok57.advancedToSeq === 57);

  // ================================================================
  console.log("\n[G] 关键流程：缺失区间领取 -> 补入一条 -> 拒确认 -> 重启 -> 再领取");
  const gRoot = path.join(ROOT, "gap-case");
  await mkdir(gRoot, { recursive: true });
  const gBroker = new Broker(path.join(gRoot, "b.sqlite"), { retention: 100 });
  for (let seq = 1; seq <= 6; seq++) await gBroker.publish("L", `e${seq}`, { seq });
  const regG = gBroker.registerStation("G");
  eq("G 登记起点为 7", regG.startSeq, 7);
  const gStation = new Station(path.join(gRoot, "g.sqlite"));
  gStation.initFromRegistration(regG);

  const gapClaim = gStation.claim();
  eq("G 首先领取缺失区间，起点 7", gapClaim.type === "gap" && gapClaim.fromSeq, 7);
  const gapToken: ClaimToken = {
    claimId: gapClaim.claimId,
    storeVersion: gapClaim.storeVersion,
  };

  await gBroker.publish("L", "e7", { seq: 7 });
  // 8..10 先在中转机发布，但暂不导出给站点（模拟尚未补传）
  for (let seq = 8; seq <= 10; seq++) await gBroker.publish("L", `e${seq}`, { seq });
  const fillExport = gBroker.export("G", 7, 7);
  eq("补传文件恰好 1 条消息", fillExport.messages.length, 1);
  const fillFile = path.join(gRoot, "fill7.json");
  await atomicWriteJson(fillFile, fillExport);
  const gArchive = path.join(gRoot, "archive");
  const impFill = await gStation.importExportFile(fillFile, gArchive);
  eq("补入 1 条消息", impFill.messagesInserted, 1);

  const rejected = gStation.confirm(gapToken);
  check(
    "提交原区间确认被拒绝 STALE_GAP_FILLED",
    !rejected.ok && rejected.reason === "STALE_GAP_FILLED",
  );
  eq("连续进度留在原位 0", rejected.contiguousAckedSeq, 0);

  // 重启站点后再次领取
  gStation.close();
  const gStation2 = new Station(path.join(gRoot, "g.sqlite"));
  const reClaim = gStation2.claim();
  eq("重启后再次领取，拿到补入的消息 seq=7", reClaim.type === "message" && reClaim.seq, 7);
  const confirmFill = gStation2.confirm({
    claimId: reClaim.claimId,
    storeVersion: reClaim.storeVersion,
  });
  check("补到的消息确认成功，进度=7", confirmFill.ok && confirmFill.advancedToSeq === 7);

  // 再补 8..10，乱序导入（10,8,9 三个文件），验证仍按 8,9,10 顺序交付
  const rest: ExportFile[] = [
    gBroker.export("G", 10, 10),
    gBroker.export("G", 8, 8),
    gBroker.export("G", 9, 9),
  ];
  for (let i = 0; i < rest.length; i++) {
    const fp = path.join(gRoot, `rest-${i}.json`);
    await atomicWriteJson(fp, rest[i]);
    await gStation2.importExportFile(fp, gArchive);
  }
  const order: number[] = [];
  for (;;) {
    const u: ClaimUnit = gStation2.claim();
    if (u.type !== "message") break;
    order.push(u.seq);
    const r = gStation2.confirm({ claimId: u.claimId, storeVersion: u.storeVersion });
    if (!r.ok) throw new Error(`确认失败: ${JSON.stringify(r)}`);
  }
  eq("乱序导入后仍按统一顺序 8,9,10 交付", order, [8, 9, 10]);
  eq("G 最终连续进度 10", gStation2.contiguousAckedSeq, 10);

  const gReceipt = await gStation2.exportReceipt();
  const gApplied = gBroker.importReceipt(gReceipt);
  check("G 回执在中转机生效", gApplied.applied && gApplied.currentAcked === 10);
  gStation2.close();
  gBroker.close();

  // ================================================================
  console.log("\n[H] 缺失区间补入淘汰依据 -> 整段确认");
  const hRoot = path.join(ROOT, "eviction-case");
  await mkdir(hRoot, { recursive: true });
  const hBroker = new Broker(path.join(hRoot, "b.sqlite"), { retention: 2 });
  const regH = hBroker.registerStation("H"); // 起点 1
  const hStation = new Station(path.join(hRoot, "h.sqlite"));
  hStation.initFromRegistration(regH);
  // 发布 5 条：保留 4,5；淘汰 1,2,3
  for (let i = 1; i <= 5; i++) await hBroker.publish("L", `e${i}`, { i });
  // 站点此刻对 1..5 无任何缓存 -> 先领取 gap(1)
  const hGap = hStation.claim();
  eq("H 先领取 gap 起点 1", hGap.type === "gap" && hGap.fromSeq, 1);
  const hGapToken = { claimId: hGap.claimId, storeVersion: hGap.storeVersion };
  // 值班员回中转机补传 1..5（含淘汰依据 1..3 与消息 4..5）
  const hFile = path.join(hRoot, "old.json");
  await atomicWriteJson(hFile, hBroker.export("H", 1, 5));
  await hStation.importExportFile(hFile, path.join(hRoot, "archive"));
  // 旧 gap 令牌确认被拒（依据也算“补入内容”）
  const hReject = hStation.confirm(hGapToken);
  check("gap 补入淘汰依据后原确认同样被拒", !hReject.ok && hReject.reason === "STALE_GAP_FILLED");
  const hClaim = hStation.claim();
  check(
    "重新领取得到淘汰整段 [1,3]",
    hClaim.type === "eviction" && hClaim.fromSeq === 1 && hClaim.toSeq === 3,
  );
  const hOk = hStation.confirm({ claimId: hClaim.claimId, storeVersion: hClaim.storeVersion });
  check("淘汰段确认后高水位=3", hOk.ok && hOk.advancedToSeq === 3);
  const hTail = drainMessages(hStation, 5);
  eq("H 随后按序处理消息 4,5", hTail, [4, 5]);
  hStation.close();
  hBroker.close();

  broker2.close();
  s1b.close();

  // ================================================================
  console.log("\n[I] 多 worker 线程真并发发布 + 并发重放幂等");
  const iRoot = path.join(ROOT, "concurrency");
  await mkdir(iRoot, { recursive: true });
  const iDb = path.join(iRoot, "b.sqlite");
  const iRetention = 10000;
  const iBroker = new Broker(iDb, { retention: iRetention });
  const WORKERS = 6;
  const PER_WORKER = 20; // 首轮共 120 条全新事件

  const runWorkers = (): Promise<void> =>
    new Promise((resolve, reject) => {
      let exited = 0;
      for (let p = 0; p < WORKERS; p++) {
        const w = new Worker(new URL("./worker-publisher.ts", import.meta.url), {
          workerData: {
            dbPath: iDb,
            loggerId: `W${p}`,
            count: PER_WORKER,
            retention: iRetention,
          },
        });
        w.on("error", reject);
        w.on("exit", (code) => {
          if (code !== 0) reject(new Error(`worker 退出码 ${code}`));
          else if (++exited === WORKERS) resolve();
        });
      }
    });

  await runWorkers();
  eq("6 worker 并发发布 120 条后 nextSeq=121", iBroker.nextSeq, WORKERS * PER_WORKER + 1);
  eq("120 条全部保留", iBroker.stats().retainedMessages, WORKERS * PER_WORKER);

  // 第二轮：同样的 (logger, dedupKey) 全部重放，必须全部命中永久去重索引
  await runWorkers();
  eq("并发重放后 nextSeq 不变", iBroker.nextSeq, WORKERS * PER_WORKER + 1);
  eq("并发重放不产生新消息", iBroker.stats().retainedMessages, WORKERS * PER_WORKER);
  iBroker.close();

  // ================================================================
  const elapsed = (Date.now() - startedAt) / 1000;
  console.log(`\n================ 结果 ================`);
  console.log(`通过 ${pass} 项，失败 ${fail} 项，耗时 ${elapsed.toFixed(2)}s（预算 80s）`);
  if (fail > 0) {
    console.log("失败项:\n - " + failures.join("\n - "));
    process.exit(1);
  }
  if (elapsed > 80) {
    console.log("超时：夹具运行超过 80 秒预算");
    process.exit(1);
  }
  console.log("全部通过 ✓");
  process.exit(0);
}

main().catch((err) => {
  console.error("夹具异常中断:", err);
  process.exit(1);
});
