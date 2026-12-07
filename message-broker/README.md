# 本地消息代理（sneakernet message broker）

巡检设备的多个记录器**并发**上报事件；维修站之间网络隔离，值班员只能靠**拷贝文件**收消息、送回执。
本项目用 TypeScript + Node.js 从零实现一个本地消息代理：

- **中转机（Broker）**：为所有成功发布的消息确定全局统一顺序（连续序号 `seq`），按可配置的保留条数淘汰旧消息并留下不可伪造的“淘汰依据”，按站点范围导出文件、导入站点回执并跟踪各站连续处理进度。
- **站点（Station）**：从各自登记的起点起，按中转机的统一顺序独立处理；支持导入乱序、重复、重叠的导出文件；同一时刻只允许一个未确认领取，确认后才能领取下一项；重启后仍能领取未确认的消息。

**零第三方运行时依赖**：持久化使用 Node 22 内置的实验性 `node:sqlite`，TypeScript 由 Node 原生 `--experimental-strip-types` 直接执行，无需 `npm install`、无需编译步骤。

---

## 1. 目录结构

```
message-broker/
├── package.json            # 仅声明脚本与引擎要求，无 dependencies
├── tsconfig.json           # 严格类型配置（供编辑器/CI 类型检查参考）
├── bin/
│   └── cli.ts              # 七个操作的统一命令行入口
├── src/
│   ├── types.ts            # 全部落盘文件与领域类型
│   ├── util.ts             # 哈希、原子写、导入后移文件等工具
│   ├── broker.ts           # 中转机：发布/淘汰/登记/导出/回执
│   ├── station.ts          # 站点：导入/领取/确认/回执状态机
│   └── store/
│       ├── db.ts           # node:sqlite 封装、建表迁移、并发重试
│       └── sqlite-shim.d.ts
├── test/
│   ├── harness.ts          # 一条命令跑完的全流程夹具（86 项断言）
│   └── worker-publisher.ts # 夹具用的并发记录器 worker
└── work/                   # 运行产物（gitignore）：*.sqlite、测试与演示目录
```

---

## 2. 环境要求与启动

- Node.js **>= 22.5**（依赖内置 `node:sqlite` 与类型擦除；开发验证版本 v22.23.4）
- 无需安装任何依赖。建议在 shell 里定义别名：

```bash
alias mb='node --experimental-strip-types --no-warnings /路径/bin/cli.ts'
# 或使用 npm 脚本（在项目目录内）
npm run broker -- <子命令> ...
npm run station -- <子命令> ...
```

所有命令输出均为 JSON，便于脚本编排；错误输出到 stderr 并以非零码退出。

---

## 3. 七个操作入口

| # | 操作 | 角色 | 命令 |
|---|------|------|------|
| 1 | 发布 publish | 记录器 → 中转机 | `broker publish` |
| 2 | 登记 register | 中转机 → 登记文件 | `broker register` |
| 3 | 导出 export | 中转机 → 导出文件 | `broker export` |
| 4 | 导入 import | 导出文件 → 站点 | `station import` |
| 5 | 领取 claim | 值班员 ← 站点 | `station claim` |
| 6 | 确认 confirm | 值班员 → 站点 | `station confirm` |
| 7 | 交换回执 | 站点 → 回执文件 → 中转机 | `station export-receipt` + `broker import-receipt` |

辅助查询：`broker init|stats|progress`、`station init|status`。

### 3.1 中转机命令

```bash
# 初始化（或打开）中转机库，retention=只保留最近 N 条消息
mb broker init --db work/broker.sqlite --retention 100

# 发布：同一 (--logger, --dedup) 是幂等键，重复发布不产生新序号（即使原消息已淘汰）
mb broker publish --db work/broker.sqlite --retention 100 \
  --logger logger-1 --dedup evt-42 --payload '{"temp":36.6}'
mb broker publish ... --payload-file event.json      # 载荷也可来自文件

# 站点登记：默认起点为当前最新序号之后；--from 可指定历史起点（不能超过已发布范围）
mb broker register --db work/broker.sqlite --retention 100 \
  --station S1 --file work/xfer/S1.registration.json [--from 1]

# 按范围导出（含端点）；可先导新批次，再补传旧范围，范围允许任意重叠
mb broker export --db work/broker.sqlite --retention 100 \
  --station S1 --file work/xfer/S1.53-57.json --from 53 --to 57

# 导入站点回执；重复/迟到（水位更低）的回执不会让进度倒退
mb broker import-receipt --db work/broker.sqlite --retention 100 \
  --file work/xfer/S1.receipt.json

mb broker progress --db work/broker.sqlite --retention 100   # 各站连续处理进度
mb broker stats    --db work/broker.sqlite --retention 100   # 库总体状态
```

### 3.2 站点命令

```bash
# 用值班员拷来的登记文件初始化站点库（重复初始化幂等并校验一致性）
mb station init --db work/S1.sqlite --registration work/inbox/S1.registration.json

# 导入导出文件：乱序/重复/重叠均可；导入成功后原文件被移动到 --archive 目录
mb station import --db work/S1.sqlite \
  --file work/inbox/S1.53-57.json --archive work/archive/S1

# 领取当前一项（message / eviction / gap 三类，见第 5 节）
mb station claim --db work/S1.sqlite

# 确认：必须原样带回领取时返回的 claimId 与 storeVersion
mb station confirm --db work/S1.sqlite \
  --claim-id <claimId> --version <storeVersion>

# 生成回执文件交给值班员拷回中转机
mb station export-receipt --db work/S1.sqlite --file work/xfer/S1.receipt.json
mb station status --db work/S1.sqlite
```

### 3.3 典型摆渡流程

```
记录器 --publish--> 中转机库
中转机 --register--> 登记文件 ----拷贝----> 站点 --init
中转机 --export--> 导出文件 ----拷贝----> 站点 --import（原文件移入 archive）
站点循环 claim / confirm（gap 时值班员回中转机按缺口范围再 export 补传）
站点 --export-receipt--> 回执文件 ----拷贝----> 中转机 --import-receipt
中转机 --progress 查看各站连续处理进度
```

---

## 4. 数据格式（全部为 JSON，`schemaVersion: 1`）

### 4.1 登记文件 `registration`

```json
{
  "kind": "registration",
  "schemaVersion": 1,
  "brokerId": "broker-uuid",
  "stationId": "S1",
  "startSeq": 1,
  "registeredAt": "2026-12-07T10:00:00.000Z"
}
```

### 4.2 导出文件 `export`

```json
{
  "kind": "export",
  "schemaVersion": 1,
  "brokerId": "broker-uuid",
  "stationId": "S1",
  "rangeFrom": 10,
  "rangeTo": 20,
  "exportedAt": "2026-12-07T10:05:00.000Z",
  "messages": [
    {
      "seq": 15,
      "loggerId": "logger-1",
      "dedupKey": "evt-42",
      "payload": { "temp": 36.6 },
      "publishedAt": "2026-12-07T10:01:00.000Z"
    }
  ],
  "evictions": [
    {
      "seq": 10,
      "loggerId": "logger-2",
      "dedupKey": "evt-7",
      "payloadHash": "sha256-hex",
      "prevHash": "sha256-hex",
      "evictedAt": "2026-12-07T10:04:00.000Z"
    }
  ],
  "evictionChainAnchor": "sha256-hex",
  "evictionAnchorSeq": 9
}
```

- 请求范围内**仍在保留窗口**的序号出现在 `messages`；**已淘汰**的序号只在 `evictions` 中给出摘要依据，正文不可恢复。
- `evictionChainAnchor` 是范围起点前一条依据的链链接哈希（无前驱时为 genesis 哈希，`evictionAnchorSeq=0`），站点据此即使只拿到部分区间文件也能校验哈希链。
- 所有文件先写同目录临时文件再 `rename`，值班员不会拷到半个文件。

### 4.3 回执文件 `receipt`

```json
{
  "kind": "receipt",
  "schemaVersion": 1,
  "brokerId": "broker-uuid",
  "stationId": "S1",
  "exportedAt": "2026-12-07T10:10:00.000Z",
  "contiguousAckedSeq": 57,
  "ackedSeqs": [1, 2, 3]
}
```

`contiguousAckedSeq` 是连续确认高水位；中转机只接受比当前水位更高的值，重复或迟到回执原样忽略且不倒退。

### 4.4 SQLite 表（摘要）

- 中转机：`messages`（保留窗口内正文）、`evictions`（淘汰依据+哈希链）、`dedup_index`（**永久**幂等索引，消息淘汰后仍拦截重复发布）、`stations`、`receipt_log`、`meta`。
- 站点：`messages` / `evictions`（按 `seq` 主键 `INSERT OR IGNORE` 去重，同一条待处理消息只存一份）、`acks`、`claim`（单行表，保证至多一个未确认领取）、`meta`。

---

## 5. 关键语义与状态机

### 5.1 统一顺序与保留淘汰

- 每条成功发布的消息获得中转机内全局单调、连续的 `seq`；写事务 + 去重主键保证多记录器/多进程并发下不重不漏。
- 库内消息数超过 `retention` 时，最旧的消息逐条淘汰：正文删除，写入带哈希链（`prevHash` → 链接哈希）的淘汰依据。**慢站积压不影响发布与淘汰。**
- 保留条数可在重启时调整（每次打开库以最新 `--retention` 为准）。

### 5.2 站点领取的三类工作单元（从 `max(startSeq, 高水位+1)` 起算）

1. `message`：下一个序号有缓存正文 → 交付单条消息，确认后高水位推进一格。
2. `eviction`：下一个序号起连续的“只有淘汰依据”区段 → 整段交付、值班员**整段确认**，高水位一次推进到段尾。
3. `gap`：下一个序号既无缓存也无依据 → 交付缺失区间，**不可确认**，值班员需回中转机按缺口补传。

当前项确认后才能领取下一项；未确认时重复 `claim` 返回同一项（同一 `claimId`）。领取状态持久化在 `claim` 表，**重启进程后再次 `claim` 仍返回未确认的那一项**。

### 5.3 缺失区间补入后的确认失效（题目核心流程）

每个领取令牌包含 `claimId` + `storeVersion`；站点每导入一批**新内容**，`storeVersion` 自增。

1. 站点对缺口领取 `gap`（例如 seq=7），尚未确认；
2. 值班员补来包含 seq=7 的导出文件并导入成功，`storeVersion` 变化；
3. 用**原区间令牌**确认 → 返回 `ok:false, reason:"STALE_GAP_FILLED"`，连续进度留在原位；
4. 重新 `claim` → 按统一顺序交付补到的消息（或淘汰段），补到的内容仍会被正常处理。

确认失败的原因码：`NO_OUTSTANDING_CLAIM` / `TOKEN_MISMATCH` / `GAP_NOT_CONFIRMABLE` / `STALE_GAP_FILLED` / `STALE_EVICTION_CHANGED`，响应中始终带当前 `contiguousAckedSeq`。

### 5.4 导入规则

- 按 `seq` 去重：乱序、重复、重叠文件都可导入，同一条消息/依据只存一份；无新内容的导入不推进 `storeVersion`。
- 消息与淘汰依据不能对同一序号冲突，冲突文件整批拒收。
- 淘汰依据导入时按哈希链 + 文件锚点校验，篡改或缺漏会被拒绝。
- **导入事务成功后原文件才移动**到 `archive/YYYY-MM-DD/` 目录（跨设备自动回退为复制后删除）。

### 5.5 并发策略

- 所有写操作在 `BEGIN IMMEDIATE` 事务内执行；`busy_timeout=10s` + 应用层指数退避（最多 12 次）消化锁竞争。
- 唯一约束竞争时，输家事务不报错给调用方，而是读取赢家结果按幂等返回。
- 使用 DELETE 回滚日志模式，规避实验性 `node:sqlite` 在部分文件系统上多进程共享 WAL 共享内存的原生崩溃问题。

---

## 6. 测试

一条命令运行全部夹具（多记录器、多站点、多 worker 真并发）：

```bash
npm test
# 等价于：node --experimental-strip-types --no-warnings test/harness.ts
```

夹具 86 项断言、约 1 秒完成（预算 80 秒），分区覆盖：

| 分区 | 覆盖内容 |
|------|----------|
| A | 4 记录器并发发布 48 条、序号连续不重不漏、窗口内/已淘汰事件的幂等 |
| B | 保留淘汰、哈希链完整性、部分区间锚点、慢站积压下照常发布 |
| C | 乱序/重复/重叠导入去重、导入成功后原文件移走、`storeVersion` 行为 |
| D | 串行领取、按序交付、淘汰段整段确认、非法确认被拒 |
| E | 回执应用、重复/迟到/低水位回执不让进度倒退、各站进度视图 |
| F | 中转机与站点**重启续接**、未决 gap 重启后仍可领取、补入后旧令牌失效 |
| G | 题目点名流程：**领取缺失区间 → 补入一条 → 确认原区间被拒 → 重启 → 再次领取 → 补到的消息仍处理**，外加乱序导入后按序交付 |
| H | 缺失区间补入的是淘汰依据时，整段确认路径 |
| I | 6 个 worker 线程对同一 SQLite 文件真并发发布 120 条 + 全量并发重放幂等 |

另外可用 CLI 做端到端手工演练（见 `work/demo` 生成过的完整样例），以及用多进程 shell 循环验证跨进程并发（8 进程 × 25 条发布零失败）。

---

## 7. 设计取舍与边界

- **单文件 SQLite 库**适合单机/摆渡场景；CLI 每次调用短开短关连接，并发由文件锁与重试保证，不引入网络服务。
- 淘汰依据只含哈希摘要而非正文：站点可以安全跳过并确认被淘汰序号，但无法还原消息内容——这是“只保留最近 N 条”的必然结果。
- 回执中的 `ackedSeqs` 用于审计，中转机进度只以单调高水位 `contiguousAckedSeq` 为准。
- `node:sqlite` 在当前 Node 版本仍带实验性警告，已用 `--no-warnings` 静默；API 面收敛在 `src/store/db.ts` 一处，未来若升级可整体替换。
