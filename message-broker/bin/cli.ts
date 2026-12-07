#!/usr/bin/env node
/**
 * 本地消息代理命令行入口。
 *
 * 用法：
 *   node --experimental-strip-types bin/cli.ts broker  <子命令> ...
 *   node --experimental-strip-types bin/cli.ts station <子命令> ...
 *
 * 也可通过 npm run broker / npm run station 调用。
 */
import { Broker } from "../src/broker.ts";
import { Station, type ClaimToken } from "../src/station.ts";
import type { ReceiptFile } from "../src/types.ts";
import { readJsonFile } from "../src/util.ts";

interface ParsedArgs {
  positional: string[];
  flags: Map<string, string>;
}

function parseArgs(argv: string[]): ParsedArgs {
  const positional: string[] = [];
  const flags = new Map<string, string>();
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg.startsWith("--")) {
      const eq = arg.indexOf("=");
      if (eq >= 0) {
        flags.set(arg.slice(2, eq), arg.slice(eq + 1));
      } else {
        const key = arg.slice(2);
        const next = argv[i + 1];
        // 空格分隔形式：--key value，且下一个参数不是另一个 flag
        if (next !== undefined && !next.startsWith("--")) {
          flags.set(key, next);
          i++;
        } else {
          flags.set(key, "true");
        }
      }
    } else {
      positional.push(arg);
    }
  }
  return { positional, flags };
}

function need(flags: Map<string, string>, key: string): string {
  const v = flags.get(key);
  if (v === undefined || v === "") throw new Error(`缺少必填参数 --${key}`);
  return v;
}

function opt(flags: Map<string, string>, key: string): string | undefined {
  const v = flags.get(key);
  return v === undefined || v === "true" || v === "" ? undefined : v;
}

function intOpt(flags: Map<string, string>, key: string): number | undefined {
  const v = opt(flags, key);
  if (v === undefined) return undefined;
  const n = Number(v);
  if (!Number.isInteger(n)) throw new Error(`--${key} 必须是整数，收到 ${v}`);
  return n;
}

function out(data: unknown): void {
  process.stdout.write(JSON.stringify(data, null, 2) + "\n");
}

async function main(): Promise<void> {
  const [role, sub, ...rest] = process.argv.slice(2);
  const args = parseArgs(rest);

  if (!role || (role !== "broker" && role !== "station") || !sub || sub === "help") {
    printUsage();
    process.exit(role ? 0 : 1);
    return;
  }

  try {
    if (role === "broker") await runBroker(sub, args);
    else await runStation(sub, args);
  } catch (err) {
    process.stderr.write(`错误: ${(err as Error).message}\n`);
    process.exit(1);
  }
}

async function runBroker(sub: string, args: ParsedArgs): Promise<void> {
  switch (sub) {
    // 初始化（或打开）一个中转机库，输出其状态
    case "init": {
      const db = need(args.flags, "db");
      const retention = intOpt(args.flags, "retention") ?? 100;
      const broker = new Broker(db, { retention });
      out(broker.stats());
      broker.close();
      break;
    }

    // 1) 发布：记录器上报事件
    case "publish": {
      const db = need(args.flags, "db");
      const retention = intOpt(args.flags, "retention") ?? 100;
      const loggerId = need(args.flags, "logger");
      const dedupKey = need(args.flags, "dedup");
      const payloadFile = opt(args.flags, "payload-file");
      const payloadInline = opt(args.flags, "payload");
      const payload = payloadFile
        ? await readJsonFile(payloadFile)
        : payloadInline !== undefined
          ? JSON.parse(payloadInline)
          : null;
      const broker = new Broker(db, { retention });
      const result = await broker.publish(loggerId, dedupKey, payload);
      out(result);
      broker.close();
      break;
    }

    // 2) 登记：站点从登记时刻起按统一顺序处理（可用 --from 指定历史起点）
    case "register": {
      const db = need(args.flags, "db");
      const retention = intOpt(args.flags, "retention") ?? 100;
      const stationId = need(args.flags, "station");
      const file = need(args.flags, "file");
      const from = intOpt(args.flags, "from");
      const broker = new Broker(db, { retention });
      const reg = await broker.writeRegistrationFile(stationId, file, from);
      out(reg);
      broker.close();
      break;
    }

    // 3) 导出：按站点范围导出消息与淘汰依据
    case "export": {
      const db = need(args.flags, "db");
      const retention = intOpt(args.flags, "retention") ?? 100;
      const stationId = need(args.flags, "station");
      const file = need(args.flags, "file");
      const from = intOpt(args.flags, "from");
      const to = intOpt(args.flags, "to");
      const broker = new Broker(db, { retention });
      const data = await broker.writeExportFile(stationId, file, from, to);
      out({
        file,
        rangeFrom: data.rangeFrom,
        rangeTo: data.rangeTo,
        messageCount: data.messages.length,
        evictionCount: data.evictions.length,
      });
      broker.close();
      break;
    }

    // 4) 导入（回执）：交换回执，查看连续处理进度
    case "import-receipt": {
      const db = need(args.flags, "db");
      const retention = intOpt(args.flags, "retention") ?? 100;
      const file = need(args.flags, "file");
      const receipt = (await readJsonFile(file)) as ReceiptFile;
      const broker = new Broker(db, { retention });
      const result = broker.importReceipt(receipt);
      out(result);
      broker.close();
      break;
    }

    case "progress": {
      const db = need(args.flags, "db");
      const retention = intOpt(args.flags, "retention") ?? 100;
      const broker = new Broker(db, { retention });
      out(broker.progress());
      broker.close();
      break;
    }

    case "stats": {
      const db = need(args.flags, "db");
      const retention = intOpt(args.flags, "retention") ?? 100;
      const broker = new Broker(db, { retention });
      out(broker.stats());
      broker.close();
      break;
    }

    default:
      throw new Error(`未知 broker 子命令: ${sub}`);
  }
}

async function runStation(sub: string, args: ParsedArgs): Promise<void> {
  switch (sub) {
    // 用中转机登记文件初始化站点库
    case "init": {
      const db = need(args.flags, "db");
      const regFile = need(args.flags, "registration");
      const station = new Station(db);
      await station.initFromRegistrationFile(regFile);
      out(station.status());
      station.close();
      break;
    }

    // 4) 导入（导出文件）：乱序/重复/重叠均可，成功后原文件移走
    case "import": {
      const db = need(args.flags, "db");
      const file = need(args.flags, "file");
      const archive = need(args.flags, "archive");
      const station = new Station(db);
      const result = await station.importExportFile(file, archive);
      out(result);
      station.close();
      break;
    }

    // 5) 领取：当前项确认后才能领取下一项
    case "claim": {
      const db = need(args.flags, "db");
      const station = new Station(db);
      const unit = station.claim();
      out(unit);
      station.close();
      break;
    }

    // 6) 确认：携带领取时返回的 claimId/storeVersion
    case "confirm": {
      const db = need(args.flags, "db");
      const claimId = need(args.flags, "claim-id");
      const versionRaw = need(args.flags, "version");
      const version = Number(versionRaw);
      if (!Number.isInteger(version)) throw new Error(`--version 必须是整数，收到 ${versionRaw}`);
      const token: ClaimToken = { claimId, storeVersion: version };
      const station = new Station(db);
      const outcome = station.confirm(token);
      out(outcome);
      station.close();
      break;
    }

    // 7) 交换回执：生成回执文件供值班员拷回中转机
    case "export-receipt": {
      const db = need(args.flags, "db");
      const file = opt(args.flags, "file");
      const station = new Station(db);
      const receipt = await station.exportReceipt(file);
      out(file ? { file, receipt } : receipt);
      station.close();
      break;
    }

    case "status": {
      const db = need(args.flags, "db");
      const station = new Station(db);
      out(station.status());
      station.close();
      break;
    }

    default:
      throw new Error(`未知 station 子命令: ${sub}`);
  }
}

function printUsage(): void {
  process.stdout.write(`
本地消息代理（sneakernet message broker）— 零第三方依赖，Node >= 22.5

中转机:
  broker init           --db <broker.sqlite> [--retention N]
  broker publish        --db <broker.sqlite> --logger <id> --dedup <key>
                        [--payload-file f.json | --payload '<json>'] [--retention N]
  broker register       --db <broker.sqlite> --station <id> --file <registration.json> [--retention N]
  broker export         --db <broker.sqlite> --station <id> --file <export.json>
                        [--from S] [--to E] [--retention N]
  broker import-receipt --db <broker.sqlite> --file <receipt.json> [--retention N]
  broker progress       --db <broker.sqlite> [--retention N]
  broker stats          --db <broker.sqlite> [--retention N]

站点:
  station init           --db <station.sqlite> --registration <registration.json>
  station import         --db <station.sqlite> --file <export.json> --archive <dir>
  station claim          --db <station.sqlite>
  station confirm        --db <station.sqlite> --claim-id <id> --version <storeVersion>
  station export-receipt --db <station.sqlite> [--file <receipt.json>]
  station status         --db <station.sqlite>

测试:
  npm test   （多记录器/多站点全流程夹具，80 秒内完成）
`);
}

main();
