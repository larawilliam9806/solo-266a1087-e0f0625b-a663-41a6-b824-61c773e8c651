# 客服回复流式网关

aiohttp 实现的流式回复网关：本地逐 token 生成客服回复，通过 SSE 推送到网页；
支持**跨片段停词截断**、**一次只生成一条回复**、**暂停接收但不暂停生成**、**恢复后按序补齐且每段只出现一次**，
并内置 **SSE 代理缓冲对照**：同一路探针同时走直连和本地 HTTP 代理两路，判断代理是否在攒批缓冲。

```
.
├── app/
│   ├── server.py          # aiohttp 应用、任务队列、单 worker、SSE、探针路由
│   ├── probe.py           # SSE 探针轮次管理（独立于模型队列）
│   ├── proxy.py           # 本地 HTTP 代理：逐条转发 / 整轮缓冲两种模式
│   ├── stopword.py        # 跨片段停词过滤器（有状态）
│   ├── generator.py       # 本地逐 token 生成器（离线、确定性）
│   └── static/index.html  # 网页：停词生成、暂停/恢复、SSE 对照
├── tests/                 # pytest 单元 + 集成测试
├── scripts/
│   ├── live_check.py      # 对运行中的网关做回复链路端到端检查
│   ├── probe_check.py     # 对运行中的网关+代理做探针端到端检查
│   └── ui_check.mjs       # 无浏览器跑网页脚本的逻辑检查（Node）
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## 启动（Docker Compose）

```bash
docker compose up --build
# 网页（网关）   http://localhost:8080
# 本地 HTTP 代理 http://localhost:8081
```

Compose 起两个服务：`gateway`（网页 + 网关）和 `proxy`（本地 HTTP 代理，回源到 `gateway`）。
代理按请求的 `mode` 参数工作，因此两个网页可以同时用不同模式测试，互不影响。

可用环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `GATEWAY_PORT` | `8080` | 网关宿主机端口 |
| `PROXY_PORT` | `8081` | 代理宿主机端口 |
| `TOKEN_DELAY_MS` | `35` | 本地生成器每个 token 的间隔，便于观察流式效果 |
| `PROBE_COUNT` | `5` | 每轮探针个数 |
| `PROBE_INTERVAL_MS` | `200` | 同一路探针的发送间隔（毫秒） |
| `PROBE_WAIT_TIMEOUT_S` | `30` | 等待直连、代理两路都接入的超时，超时本轮作废 |
| `PROXY_PUBLIC_URL` | `http://localhost:8081` | 网页里默认填入的代理地址 |

不用 Docker 时：

```bash
pip install -r requirements.txt
python -m app.server                      # 网关：PORT=8080
PROXY_PORT=8081 UPSTREAM_URL=http://127.0.0.1:8080 python -m app.proxy   # 代理
```

## SSE 代理缓冲对照

当客服回复经代理后**成段出现**时，值班员可在网页发起 SSE 对照，查看直连和代理两路探针的实际到达间隔。

流程与约定：

1. 网页创建一轮探测，分别用 `role=direct`（直连网关）和 `role=proxy`（经本地代理）建立两条 SSE。
2. **两路都接入网关后**才开始：先发 `ready`，再按 **200 毫秒间隔发出同一组 5 个带序号（seq 0–4）的探针**，
   最后发 `round_end`。代理传输变慢时，网关仍照常向直连发送——每个订阅者有独立队列和写任务，慢连接不会拖垮另一路。
3. **探测绕开模型队列**：探针由独立任务调度，回复 worker 正忙时探测照常进行。
4. **两页可同时测**：每轮有独立 `round_id`，网页只配对本轮事件。
5. 判定（网页按到达时间戳计算，相邻探针间隔 < 100ms 视为“集中”）：
   - 直连**逐条到达**、代理**集中到达** → **提示代理缓冲**；
   - 两路都**逐条到达** → **未见缓冲**；
   - 其余情况（含超时没收齐、序号缺失/乱序）→ **无法判定**。
6. 代理两种转发方式（网页下拉选择，作为 `mode` 参数逐请求生效）：
   - `stream` 逐条转发：读到上游字节立即下发；
   - `buffer` 攒到整轮结束：SSE 响应先整体扣住，上游结束后一次性下发，用来复现缓冲代理。

### 探针 HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/probe/config` | 当前探针参数与默认代理地址 |
| `POST` | `/api/probe/rounds` | 创建一轮，返回 `round_id` 与两路 SSE 地址 |
| `GET` | `/api/probe/rounds/{id}` | 轮次状态：`waiting` / `running` / `done` / `aborted` |
| `GET` | `/api/probe/rounds/{id}/events?role=direct\|proxy` | 探针 SSE：`ready` / `probe` / `round_end` / `round_abort` |
| 代理 | `/{path}?mode=stream\|buffer` | 本地代理转发，剥掉 `mode` 后回源网关并带上 `X-Probe-Role: proxy` |

## 行为约定

1. **单条生成**：所有请求进入 FIFO 队列，由唯一 worker 串行处理，页面上其余任务显示“排队中”。
2. **跨片段停词**：每个 token 都经过有状态的过滤器。只有当一段后缀**确定不可能**再组成停词时才立即送出；
   可能是停词前缀的后缀被暂时扣住，自然结束时补发。
3. **命中停词**：从停词第一个字符起的文字一律不发送；服务端**立即停止向生成器取新 token**，
   与自然结束一样释放 worker，下一条排队任务马上开跑。
4. **暂停接收**：暂停只作用于 SSE 投递。生成继续跑完并写入任务缓冲区；
   恢复后从断开处按序补齐，事件带递增 `seq` 与片段 `index`，网页据此去重，保证每段只显示一次。
5. **断线/刷新**：`EventSource` 自动带 `Last-Event-ID` 重连；也可用 `?after=<seq>` 手动续传。

### HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/jobs` | `{"prompt": "...", "stop_words": ["..."]}`；`stop_words` 也接受换行/逗号分隔的字符串 |
| `GET` | `/api/jobs/{id}` | 状态：`state`、`paused`、`reason`、`matched`、`chunk_count` 等 |
| `GET` | `/api/jobs/{id}/events` | SSE：`start` / `chunk` / `done`，每事件带 `id: <seq>` |
| `POST` | `/api/jobs/{id}/pause` | 暂停投递（生成继续） |
| `POST` | `/api/jobs/{id}/resume` | 恢复投递并补齐 |
| `GET` | `/healthz` | 健康检查 |

停词按**字面、区分大小写**匹配；空字符串停词会在生成第一个 token 前命中，整条回复都不发送。

## 测试

```bash
python -m pytest                                  # 单元 + 集成（aiohttp test server）

# 端到端（先 docker compose up，或本地起 server + proxy）
python scripts/live_check.py http://127.0.0.1:8080                       # 回复链路
python scripts/probe_check.py http://127.0.0.1:8080 http://127.0.0.1:8081  # 探针对照
node scripts/ui_check.mjs http://127.0.0.1:8080                          # 网页逻辑（含探针判定）
```

`probe_check.py` 覆盖三种关键情形：逐条转发（未见缓冲）、整轮缓冲（提示代理缓冲）、
代理端少收探针（无法判定），并验证回复 worker 忙时探针仍能完成。
