/**
 * 夹具专用的记录器 worker：在独立线程中打开同一个 SQLite 文件并发发布，
 * 用于验证多记录器真并发下的序号连续性与幂等收敛。
 */
import { parentPort, workerData } from "node:worker_threads";
import { Broker } from "../src/broker.ts";

interface WorkerInput {
  dbPath: string;
  loggerId: string;
  count: number;
  retention: number;
}

const { dbPath, loggerId, count, retention } = workerData as WorkerInput;
const broker = new Broker(dbPath, { retention });
let created = 0;
for (let i = 0; i < count; i++) {
  const r = await broker.publish(loggerId, `evt-${i}`, { loggerId, index: i });
  if (r.created) created++;
}
broker.close();
parentPort?.postMessage({ loggerId, created });
