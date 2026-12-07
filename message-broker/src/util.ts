import { createHash, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import * as path from "node:path";

/** SHA-256 摘要，返回 hex */
export function sha256(input: string): string {
  return createHash("sha256").update(input, "utf8").digest("hex");
}

/** 稳定的 JSON 序列化：对象键按字典序排序，保证跨进程一致 */
export function canonicalJson(value: unknown): string {
  return JSON.stringify(sortKeys(value));
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(sortKeys);
  }
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort()) {
      out[key] = sortKeys((value as Record<string, unknown>)[key]);
    }
    return out;
  }
  return value;
}

export function uuid(): string {
  return randomUUID();
}

export function nowIso(): string {
  return new Date().toISOString();
}

/**
 * 原子写文件：先写同目录临时文件再 rename，保证值班员拷贝/站点导入时
 * 永远不会读到半个文件。
 */
export async function atomicWriteJson(filePath: string, data: unknown): Promise<void> {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const tmp = `${filePath}.tmp-${process.pid}-${uuid()}`;
  await fs.writeFile(tmp, JSON.stringify(data, null, 2), { encoding: "utf8" });
  await fs.rename(tmp, filePath);
}

export async function readJsonFile(filePath: string): Promise<unknown> {
  const raw = await fs.readFile(filePath, "utf8");
  try {
    return JSON.parse(raw);
  } catch (err) {
    throw new Error(`文件 ${filePath} 不是合法 JSON: ${(err as Error).message}`);
  }
}

/**
 * 导入成功后移走原文件：优先同盘 rename，跨设备则拷贝后删除。
 * 目标目录按日期分桶，文件名保留原名并加 uuid，避免多次导入同名文件冲突。
 */
export async function moveAfterImport(srcPath: string, archiveDir: string): Promise<string> {
  await fs.mkdir(archiveDir, { recursive: true });
  const base = path.basename(srcPath);
  const day = new Date().toISOString().slice(0, 10);
  const destDir = path.join(archiveDir, day);
  await fs.mkdir(destDir, { recursive: true });
  const dest = path.join(destDir, `${Date.now()}-${uuid()}-${base}`);
  try {
    await fs.rename(srcPath, dest);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== "EXDEV") throw err;
    await fs.copyFile(srcPath, dest);
    await fs.unlink(srcPath);
  }
  return dest;
}

export function assert(cond: boolean, msg: string): asserts cond {
  if (!cond) throw new Error(msg);
}
