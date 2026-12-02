# 归档区间恢复服务（Archive Range Recovery）

只按 **偏移 + 长度** 读取归档对象的一段字节；底层条带采用
**两份等长数据片 `a`/`b` + 一份 XOR 校验片 `p`**（`p = a XOR b`），
每个整片的 SHA-256 记录在清单（manifest）中。所需数据片超时或摘要校验
失败时，用同条带另外两片 XOR 还原并再次核对摘要；只有整段涉及的所有条带
都通过校验才返回原始字节，否则返回 `502 stripe_blocked` 并列出受阻条带及
每片的诊断信息。

`docker compose` 同时启动：

* `api`：FastAPI 区间取数服务（默认 `http://localhost:8000`，交互文档 `/docs`）；
* `shard-source`：本地 HTTP 分片源，内置可编程的**超时 / 损坏 / 500 / 延迟**
  故障注入（默认 `http://localhost:8081`），首次启动自动生成确定性演示数据。

## 1. 数据布局与清单

演示对象 `demo-archive-001`：`object_size = 180000` 字节，
`stripe_data_bytes = 65536`（每条带承载 64 KiB 原文），
`slice_bytes = 32768`（`a`/`b`/`p` 各 32 KiB），共 **3 条带**。
最后一条带原文不足 64 KiB 时用 `0x00` 补齐到等长三片，清单中的
`object_size` 保证 API 不会返回填充字节。

磁盘布局（由 `shard_source/seed.py` 确定性生成，固定随机种子，可重复）：

```
data/objects/demo-archive-001/
├── object.bin                     # 原始对象（仅用于比对/演示，不由分片源提供）
├── manifest.json                   # 几何参数 + 每片 SHA-256 + 整对象 SHA-256
└── stripes/
    ├── 0/{a,b,p}.bin
    ├── 1/{a,b,p}.bin
    └── 2/{a,b,p}.bin
```

清单关键字段：

```json
{
  "version": 1,
  "encoding": "xor-2data+1parity",
  "object_id": "demo-archive-001",
  "object_size": 180000,
  "object_sha256": "e53a8e5e…",
  "stripe_data_bytes": 65536,
  "slice_bytes": 32768,
  "stripe_count": 3,
  "stripes": [
    {"stripe": 0, "slices": {"a": {"sha256": "…"}, "b": {"sha256": "…"}, "p": {"sha256": "…"}}}
  ]
}
```

条带 `s` 覆盖对象区间 `[s*65536, min((s+1)*65536, object_size))`；
片 `a` 对应该条带前 32768 字节，片 `b` 对应后 32768 字节。

## 2. API

### `GET /api/v1/objects/{object_id}/range?offset=<n>&length=<n>`

返回 `application/octet-stream`，内容为对象的原始字节
（`[offset, min(offset+length, object_size))`）。

响应头：

| 头 | 含义 |
| --- | --- |
| `Content-Length` / `X-Length` | 实际返回字节数（请求超出对象末尾时会截断，并加 `X-Range-Clamped: true`） |
| `X-Stripes-Accessed` | 本次区间实际访问的条带号，如 `0,1` |
| `X-Recovered-Stripes` | 发生过 XOR 还原的条带号；无则 `none` |
| `X-Verification` | `sha256-slice-manifest`，每片均按清单核对 |
| `X-Object-Id` / `X-Offset` / `X-Object-Size` | 回显定位信息 |

其他端点：

* `GET /range?offset=&length=` —— 针对清单中唯一对象的便捷别名；
* `GET /api/v1/objects/{object_id}/meta` —— 几何参数与全部片摘要；
* `GET /healthz` —— 健康检查（含 `manifest_loaded`）；
* `GET /docs` —— FastAPI Swagger UI。

错误约定：

| 状态码 | 错误码 | 场景 |
| --- | --- | --- |
| 404 | `unknown_object` | 对象 ID 与清单不符 |
| 413 | `range_too_large` | `length` 超过 `MAX_RANGE_BYTES`（默认 64 MiB） |
| 416 | `range_not_satisfiable` | `offset >= object_size` |
| 422 | （FastAPI 校验） | 缺 `length`、`offset<0` 等 |
| 503 | `manifest_unavailable` | 启动后仍拿不到清单 |
| **502** | **`stripe_blocked`** | 有覆盖条带无法恢复；响应体给出 `blocked_stripes[].slices[]` 每片状态与原因，**不返回任何对象字节** |

受阻响应示例（两条片同时损坏时的真实输出，见下文自测）：

```json
{
  "error": "stripe_blocked",
  "stripes_accessed": [0, 1],
  "blocked_stripes": [
    {
      "stripe": 1,
      "reason": "needed slice a not trustworthy (sha256 mismatch: …); slices received: a,b; …",
      "slices": [
        {"slice": "a", "state": "failed", "via": "direct", "error": "sha256 mismatch: …"},
        {"slice": "b", "state": "verified", "via": "direct", "sha256": "5404…"},
        {"slice": "p", "state": "failed", "via": "direct", "error": "timeout: GET …/1/p timed out after 2s: "}
      ]
    }
  ]
}
```

### 恢复决策（`api/app/recovery.py`）

1. 由 `offset/length` 精确计算覆盖条带 `[first, last]`，**只对这些条带发请求**；
2. 每条带先并发取区间实际需要的数据片（跨 `a/b` 边界才取两片），逐片做
   长度与 SHA-256 校验； parity 片在正常路径上**根本不访问**；
3. 任一所需数据片超时 / 网络错误 / HTTP 非 200 / 长度不符 / 摘要不符：
   补取该条带其余片，用另两片 XOR 出目标片，并要求还原结果的 SHA-256
   等于清单摘要，才标记 `recovered`；
4. 所有覆盖条带的所需数据片均可信（直接验证或还原后核对）才拼接返回；
   否则聚合为 `stripe_blocked`。由于摘要门控，即使被取用的另两片本身被
   污染，错误还原也无法通过核对，条带会被正确判为受阻。

### 取片并发模型（`api/app/fetch_scheduler.py` + `api/app/source_client.py`）

大范围读会一次产生成百上千个取片请求。全部取片——**直接取片与 XOR 补片
发出的请求**——共用同一个可配置的并发上限 `SHARD_MAX_CONCURRENCY`
（默认 16）：

* **等待名额的时间不算取片超时**：请求先向调度器申请名额，获得名额后才
  真正发出 HTTP 请求，每片超时预算从发出时才起算；排队等名额的时间
  不设上限、也绝不会被报成 `timeout`。HTTP 连接池按并发上限配平
  （`max_connections = SHARD_MAX_CONCURRENCY`）并关闭池等待超时
  （`pool=None`），因此连接池内不会再出现"没发出去却超时"的请求。
* **会话间轮询公平**：每个区间读请求是一个调度会话，会话内 FIFO、会话间
  round-robin。大范围读还有多批分片在排队时，随后到达的一次单条带读
  最多等一两个名额释放就能开始取片，不必排在大范围读的全部积压之后。
* 实际超时或校验失败仍按上一节的规则补片；所需字节全部校验通过才返回
  正文，否则整段 `502 stripe_blocked`。
* `GET /healthz` 的 `shard_fetch` 字段实时暴露调度器状态
  （`max_concurrency` / `in_flight` / `queued`），可用于观察并发上限与
  排队情况。

## 3. 分片源与故障注入

`shard_source/server.py`（FastAPI + 标准库 seed）：

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /manifest/{object_id}` | 清单 JSON |
| `GET /shards/{object_id}/{stripe}/{a\|b\|p}` | 原始片字节；响应头 `X-Fault-Injected` 标注故障 |
| `POST /faults` | 设置故障，body 见下 |
| `POST /faults/reset` | 清除全部故障 |
| `GET /faults` / `DELETE /faults/{oid}/{stripe}/{slice}` | 查看 / 删除 |

故障规格：

```bash
# 损坏：把响应中该片的第 0 字节 XOR 0xFF（磁盘文件不动，可重复演示）
curl -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":1,"slice":"a","mode":"corrupt"}'

# 超时：服务端睡眠 8s（API 端默认 4s 超时，本地自测用 2s）
curl -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":0,"slice":"b","mode":"timeout","sleep_ms":8000}'

# 其他模式：delay（延迟后正常返回）、error（HTTP 500）、ok（清除该目标故障）
curl -X POST http://localhost:8081/faults/reset
```

故障只存在于分片源内存中，重启即清空；注入 `corrupt` 只篡改 HTTP 响应，
不修改 `data/` 下的片文件。

## 4. Docker Compose 启动（推荐）

```bash
cd /workspace
docker compose up --build          # 前台启动；或：
docker compose up -d --build       # 后台启动
docker compose ps
```

镜像内分片源启动时会先执行 `seed.py`（清单已存在则跳过；`./data` 已随仓库
附带生成好的演示数据），两个服务都带 healthcheck，API 等分片源健康后才启动，
且启动时会重试拉取清单（默认 60 次）。

端口可用环境变量覆盖：`API_PORT`、`SHARD_SOURCE_PORT`、`OBJECT_ID`、
`OBJECT_SIZE`、`STRIPE_DATA_BYTES`、`SHARD_TIMEOUT_SECONDS`、
`SHARD_MAX_CONCURRENCY`（取片并发上限，默认 16）。

跨条带演示请求（区间 `[65480, 65640)` 跨过 65536 条带边界，落在条带 0 的
`b` 尾 56 字节 + 条带 1 的 `a` 头 104 字节，且包含预埋标记
`<<<CROSS-STRIPE-MARKER@65536>>>`）：

```bash
# 一条跨条带读取
curl -sS -D - -o /tmp/cross.bin \
  'http://localhost:8000/api/v1/objects/demo-archive-001/range?offset=65480&length=160' \
  | grep -iE 'HTTP/|x-stripes-accessed|x-recovered'
cmp /tmp/cross.bin <(dd if=data/objects/demo-archive-001/object.bin bs=1 skip=65480 count=160 2>/dev/null) \
  && echo 'byte-identical'
```

完整演示脚本（基线 → 损坏单片恢复 → 超时单片恢复 → 两片致命故障整段拒绝
→ 清故障恢复，自动逐字节比对）：

```bash
bash scripts/demo.sh
# 或指定地址：
API_URL=http://localhost:8000 SOURCE_URL=http://localhost:8081 bash scripts/demo.sh
```

### 并发读取演示

把取片并发上限调低（可选：换一个更多条带的对象），就能直接观察到
"排队不算超时 + 小读不被大读积压卡住"：

```bash
# 3 条带演示对象 + 并发上限 2（每次只有 2 片在飞，其余排队）
SHARD_MAX_CONCURRENCY=2 docker compose up -d --build

# 或者更大的 24 条带对象（需要重新 seed，先清空旧数据）
rm -rf data/objects
OBJECT_SIZE=1572864 SHARD_MAX_CONCURRENCY=4 docker compose up -d --build
```

随后到达的单条带读与大范围读并发（两个请求同时发出）：

```bash
# 终端 A：大范围读（整个对象，多批分片排队）
curl -sS -o /tmp/big.bin \
  'http://localhost:8000/api/v1/objects/demo-archive-001/range?offset=0&length=1572864' &

# 终端 B（紧接着）：单条带小读 —— 会在大范围读的取片请求全部发出前就开始取片
curl -sS -w 'small read: %{time_total}s\n' -o /tmp/small.bin \
  'http://localhost:8000/api/v1/objects/demo-archive-001/range?offset=1507338&length=100'

# 大读运行期间观察调度器：in_flight 不超过上限，queued 为排队中的取片数
curl -sS http://localhost:8000/healthz | python3 -m json.tool | grep -A4 shard_fetch
```

一键演示脚本（自动注入 500ms 延迟制造排队、后台发起大读、轮询
`/healthz`、发起小读并对比两边字节与耗时）：

```bash
bash scripts/demo_concurrency.sh
```

并发断言自测（26 项：排队不计超时、并发上限、小读插队公平性、真实超时 /
损坏恢复、双片故障整段 502）：

```bash
python3 scripts/concurrency_check.py \
  --api http://localhost:8000 --source http://localhost:8081 \
  --original data/objects/demo-archive-001/object.bin \
  --concurrency 4 --timeout 4
```

一键自测（59 项断言，覆盖单片恢复、条带内 a/b 边界双片、整段拒绝等）：

```bash
python3 scripts/selftest.py \
  --api http://localhost:8000 --source http://localhost:8081 \
  --original data/objects/demo-archive-001/object.bin
```

## 5. 无 Docker 环境的本地运行方式

本交付环境没有 Docker 守护进程，因此验证是用同一套 uvicorn 应用直接跑的
（依赖 `fastapi==0.165.0 uvicorn==0.55.0 httpx==0.29.0`，见各
`requirements.txt`）：

```bash
python3 shard_source/seed.py --data-dir data            # 已生成可跳过

# 终端 A：分片源
DATA_DIR=$PWD/data OBJECT_ID=demo-archive-001 \
  PYTHONPATH=shard_source python3 -m uvicorn server:app --host 127.0.0.1 --port 8081

# 终端 B：API（超时设 2s 便于快速演示超时恢复）
MANIFEST_URL=http://127.0.0.1:8081/manifest/demo-archive-001 \
SHARD_SOURCE_BASE_URL=http://127.0.0.1:8081 \
SHARD_TIMEOUT_SECONDS=2 PYTHONPATH=api \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 终端 C：测试与演示
PYTHONPATH=api python3 -m unittest discover -s tests -v
python3 scripts/selftest.py
bash scripts/demo.sh
```

或一键脚本 `bash scripts/local_check.sh`（自动 seed、跑单测、起两个服务、
跑 selftest 与 demo 并清理进程），或用 `make seed / make unit / make local-check`
（另有 `make local-source` / `make local-api` 分别前台启动）。

并发修复的本地一键验证（无需 Docker：seed 一个 24 条带对象到临时目录，
以 `SHARD_MAX_CONCURRENCY=4` 启动服务，跑 26 项并发断言后清理）：

```bash
bash scripts/local_concurrency_check.sh
# 或
make local-concurrency-check
```

## 6. 目录结构

```
api/                     FastAPI 恢复服务
  Dockerfile  requirements.txt
  app/
    config.py            环境变量配置（含 SHARD_MAX_CONCURRENCY）
    stripe.py            XOR/哈希/区间-条带映射/切片（纯函数，可单测）
    manifest.py          清单模型、解析与结构校验
    fetch_scheduler.py   取片并发调度：全局上限 + 会话间轮询公平
    source_client.py     带超时的 HTTP 分片客户端与错误分类
    recovery.py          取片→校验→XOR 还原→受阻判定
    main.py              路由、生命周期、响应头与 502 错误体
shard_source/            本地故障注入分片源
  Dockerfile  requirements.txt
  seed.py                确定性生成对象/三片/清单（仅标准库）
  server.py              FastAPI 分片源 + /faults 控制面
scripts/
  selftest.py            59 项端到端断言（恢复/拒绝/作用域/参数）
  concurrency_check.py   26 项并发断言（排队不计超时/上限/公平/真实故障）
  demo.sh                跨条带演示脚本（含自动比对）
  demo_concurrency.sh    并发读取演示（大读后台 + 小读插队 + 调度器观测）
  local_check.sh         无 Docker 一键全量验证（单测+selftest+demo）
  local_concurrency_check.sh  无 Docker 一键并发验证（大对象+低并发）
tests/test_core.py       15 个纯逻辑单元测试
tests/test_fetch_scheduler.py  10 个调度器单元测试（上限/公平/取消）
data/objects/demo-archive-001/  已生成的演示数据（可由 seed 重建）
docker-compose.yml       两服务 + 健康检查 + 卷 + 环境变量
Makefile
```

## 7. 验证记录（2026-12-02，本环境实跑）

* `python3 -m unittest discover -s tests`：**25/25 通过**（15 个条带编解码/
  区间映射测试 + 10 个调度器测试：并发上限不被突破、会话内 FIFO、小会话
  不被大会话积压阻塞、容量 2 时的交错、取消的名额不泄漏）。
* **缺陷复现（修复前代码）**：225 条带对象（14.7 MB），给全部 675 片注入
  1.5s 延迟（< 2s 取片超时，分片源按时答复），整对象一次读：连接池默认
  上限 100，450 个取片中大多数在池内排队被计为超时（`PoolTimeout`），
  分片源实际只收到 **184** 个请求，接口返回 **502 `stripe_blocked`**，
  225 个条带全部受阻。
* **修复后同场景**：`SHARD_MAX_CONCURRENCY=64`，同一对象同一故障注入：
  **200，14,745,600 字节逐字节一致，`X-Recovered-Stripes: none`，
  耗时 12.2s**（排队总时长远超 2s 超时，但无一取片被误判超时；分片源
  确认收到全部 450 个取片请求）。
* `bash scripts/local_concurrency_check.sh`（24 条带对象，
  `SHARD_MAX_CONCURRENCY=4`，片超时 2s）：**26/26 断言通过**：
  * 全部数据片注入 500ms 延迟（< 超时）后整对象读：200、逐字节一致、
    无误判恢复，总耗时 6.1s > 2s 超时（排队不计超时）；
  * 大读运行期间 `/healthz` 观测到 `in_flight=4`（不超上限）且
    `queued>0`（确有排队）；
  * 公平性：大读还有多批排队时发起的单条带小读 **0.5s 完成**，而整对象
    大读总耗时 6.6s（小读未排在全部积压之后）；
  * 真实超时（注入睡眠 8s）→ XOR 还原、字节一致、标记 recovered；
  * 真实损坏 → XOR 还原、字节一致；
  * 单片损坏 + 校验片超时 → 整段 **502 `stripe_blocked`**，受阻条带正确。
* 本地以 uvicorn 同时启动 `shard-source:8081` 与 `api:8000`（API 片超时 2s，
  故障超时睡眠 8s），运行 `scripts/selftest.py`：**59/59 断言通过，退出码 0**，
  覆盖：
  * 无故障跨条带读 `[65480,160)` 与 `object.bin` 逐字节一致，
    `X-Stripes-Accessed: 0,1`，预埋标记可见；
  * 注入 `(stripe=1,slice=a)=corrupt`（恰为区间所需片）→ API 经
    `b XOR p` 还原 `a`、摘要核对通过，返回字节与原文一致，
    `X-Recovered-Stripes: 1`；
  * 注入 `(0,b)=timeout` → 超时被分类并触发还原，字节一致，
    `X-Recovered-Stripes: 0`，整请求耗时有界；
  * 条带内部跨越 `a/b` 分界的区间 `[32700,128)`（同时需要两片）：分别在
    `(0,a)=corrupt` 与 `(0,b)=timeout` 下均还原成功且字节一致；
  * 同时注入 `(1,a)=corrupt` 与 `(1,p)=timeout` → 条带 1 只剩可信 `b`，
    无法还原所需 `a`：接口返回 **502 `stripe_blocked`**，受阻条带=1，
    报告含 `a` 摘要不符与 `p` 超时明细，响应为 JSON 而非对象字节；
  * 同场景下只读条带 0 的小区间仍 200 且字节正确（条带隔离 / 只访问覆盖条带）；
  * 对未覆盖的条带 2 注入损坏不影响条带 0 读取；
  * 清除故障后恢复基线；416/422/404 参数与对象校验正确。
* `bash scripts/demo.sh`：5 个步骤全部成功，所有读取段与原对象
  `object[65480:65640]` 比对 `IDENTICAL`，第 4 步如预期打印 502 受阻 JSON。
* `bash scripts/demo_concurrency.sh`（24 条带对象、并发上限 4）：
  大读期间 `/healthz` 显示 `in_flight=4 queued=44/40/36`，小读 0.87s
  完成，大读 6.6s 完成，两者字节均与原文一致。
* 服务日志无 traceback；超时断开后分片源与 API 均干净关闭；
  `docker-compose.yml` 通过 YAML 解析与服务/端口/依赖结构检查。

## 8. 已知限制与未完成事项

* **本构建环境没有 Docker / Docker Compose 守护进程**（也无 root 安装），
  因此未能实际执行 `docker compose build/up`；Dockerfile 与 compose 文件按
  标准写法交付，且两个应用已用完全相同的入口（`uvicorn app.main:app` /
  `uvicorn server:app`）和依赖在本地实跑验证（含上述并发场景）。在带
  Docker 的机器上 `docker compose up --build` 应可直接复现上述全部结果
  （容器内 API 默认片超时 4s，故障超时睡眠 30s/演示脚本显式 8s，仍会先
  超时并还原；`SHARD_MAX_CONCURRENCY` 以环境变量透传）。
* 清单通过 HTTP 明文获取，未做签名/固定摘要；生产化时应给 manifest 加
  签名或通过 `MANIFEST_SHA256` 之类的固定值校验清单本身。
* 当前为单对象演示配置（`OBJECT_ID`/`MANIFEST_URL` 指向一个对象）；
  多对象需要把清单加载改为按对象缓存与路由。
* 故障注入控制面无鉴权，仅用于本地演示；不要直接暴露到公网。
* 并发上限是进程级静态配置（`SHARD_MAX_CONCURRENCY`），不支持运行时
  调整；公平性在"区间读请求"粒度（会话间轮询），会话内仍 FIFO；未做
  片级缓存，每个区间请求仍会实时取片。
