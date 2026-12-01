# 单坐席 SIP 拨号台

FastAPI 单坐席拨号、挂断、查询 API，通过 SIP/UDP 与网关 / 模拟话机交换信令。
挂断后坐席立即释放，可以马上拨下一通，即使前几通还在等话机回包或 Contact
主机名还在解析。

## 拓扑（无 Record-Route 的 IPv4 SIP/UDP）

```
                    ┌──────────────────────────────┐
                    │  sipconsole（拨号台, :8000） │
                    └──────────────┬───────────────┘
        INVITE / CANCEL / ACK(非2xx) │  UDP 5060
                                     ▼
                    ┌──────────────────────────────┐
                    │ phone = 模拟网关 (:8080 HTTP) │  宿主机 UDP 5061
                    │ 200 的 Contact 指向 extension │
                    └──────────────┬───────────────┘
                                     │ 200 Contact: sip:100x@extension:5060
                                     ▼ （拨号台直接解析 Contact 主机名）
                    ┌──────────────────────────────┐
                    │ extension = 模拟分机 (:8081)  │  宿主机 UDP 5062
                    │ 实收 2xx ACK 与 BYE          │
                    └──────────────────────────────┘
```

- **网关（`phone` 服务）**：原 INVITE 接收端。收 INVITE/CANCEL，回 100/180/200，
  200 带 `Contact: <sip:100x@extension:5060>`（由 `PHONE_CONTACT_HOST/PORT` 配置）。
- **接听端（`extension` 服务）**：模拟分机，只接收 Contact 路由来的 ACK/BYE，
  并对 BYE 回 200；其 HTTP 日志在 `http://127.0.0.1:8081`。
- 修复前拨号台把 ACK/BYE 的 UDP 包仍发给原 INVITE 接收端（网关）；修复后
  2xx ACK 与 BYE 逐份发往 200 `Contact` 解析出的 IPv4 地址。

## 启动

```bash
docker compose up --build -d
python3 scripts/demo.py          # 三阶段完整演示（见下）
```

- 拨号台 API：`http://127.0.0.1:8000`
- 模拟网关 API：`http://127.0.0.1:8080`（SIP 映射到宿主机 UDP 5061）
- 模拟分机 API：`http://127.0.0.1:8081`（SIP 映射到宿主机 UDP 5062）
- 容器内 console/phone/extension 的 SIP 均为 UDP 5060，各自独立网络端点。

`SIP_ADVERTISE_HOST` 默认为 `console`（容器名，供 Via 宣告）。
本地不用 Compose 试跑时可设 `SIP_ADVERTISE_HOST=127.0.0.1`，并用
`scripts/demo.py --console ... --gateway ... --extension ...
--good-contact-host 127.0.0.1 --good-contact-port <分机SIP端口>` 指到本机进程。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/calls` | body `{"number":"1001"}`，拨号；占用坐席时返回 409 |
| POST | `/calls/{call_no}/hangup` | 挂断；返回当前呼叫状态 |
| GET | `/calls` | 全部呼叫（含已挂断但仍在收尾的旧呼叫） |
| GET | `/calls/{call_no}` | 单通呼叫状态与事件时间线（含路由目标与解析错误） |
| GET | `/seat` | 当前坐席与全部呼叫 |
| GET | `/calls/{call_no}/phone-signals` | **网关**实收的信令（代理 phone 服务日志） |
| GET | `/calls/{call_no}/extension-signals` | **Contact 接听端**实收的信令（代理 extension 服务日志） |
| GET | `/health` | 健康检查 |

呼叫状态：`dialing` → `ringing` → `answered` / `cancelling` /
`hangup_pending` → `bye_pending` → `ended`，或 `failed`。
`GET /calls/{n}` 中除原有 `ack_count`、`bye_count`、`cancel_sent`、
`cancel_confirmed`、`final_received`、`events` 外，还包含路由核对字段：

- `gateway_addr`：原 INVITE 接收端（CANCEL / 非 2xx ACK 的目的地）；
- `contact_uri` / `contact_host` / `contact_port`：首份 200（及后续重传）
  Contact 解析出的目标；
- `contact_addr`：Contact 主机名解析后的 IPv4 `ip:port`（每通呼叫独立缓存，
  只用于本呼叫）；
- `contact_resolve_error`：最近一次 Contact 解析失败信息（成功后清空）；
- `ack_pending`：已收到 200 但 ACK 尚未发出的份数（解析失败时保留待发）。

事件时间线中每条外发信令带 `to`（实际 UDP 目的地址），状态事件记录
Contact 解析成功/失败与补发过程。

## SIP 行为（本次修复要点）

- 每通呼叫独立对象，按 **Call-ID + CSeq 方法** 路由回包，不按“最近一通”。
  旧呼叫的回包只会落到旧呼叫，不会改变当前呼叫。
- 挂断即释放坐席；旧呼叫继续在自己的事务状态里收尾；Contact 主机名解析在
  事件循环的默认执行器中异步进行，**解析期间值班员仍可挂断并立刻重拨**；
  解析结果只保存在该 `Call` 上，不共享给后续呼叫。
- **收到 INVITE 的 200（含每一次重传）→ 逐份向该 200 的 Contact 地址发 ACK**：
  ACK 是新事务（新 Via branch），Request-URI 取 Contact URI，
  `CSeq` 沿用 INVITE 序号、方法写 `ACK`（即 `CSeq: 1 ACK`，不是 `1 INVITE`）。
- 200 的 Contact 是 IP 字面量时直接使用；是主机名时用 `getaddrinfo(AF_INET)`
  解析为 IPv4。解析失败：`contact_resolve_error` 与事件时间线显示原因，
  对应 ACK 留在 `pending_ack_responses` 队列、`ack_count` 不增加；
  **同一对话的下一份 200 再次到达时重新触发投递泵**，重试解析并按序补发
  队列中全部待发 ACK。
- 已挂断的对话（200 与挂断/CANCEL 竞态）：投递泵保证**首份 ACK 真正发出后**，
  才向**同一 Contact 地址**发起且仅发起一次 BYE（`CSeq: n+1 BYE`）；
  之后到达的 200 重传仍逐份 ACK，但不会产生第二个 BYE。
- 已有临时应答（1xx）且无最终应答 → 发 **CANCEL**（发往原 INVITE 接收端）。
  CANCEL 的 200 只标记 `cancel_confirmed`，仍继续等 INVITE 最终应答。
- 挂断尚早、还没收到任何 1xx → 记 `hangup_pending`；首个 1xx 到达时再发 CANCEL。
- **CANCEL 与非 2xx 最终应答（如 487/486）的 ACK 仍发给原 INVITE 接收端**
  （网关地址），不使用 Contact；非 2xx ACK 沿用原 INVITE 事务 Via branch，
  CSeq 序号同 INVITE、方法为 ACK，不启动 BYE。
- `expire_stale_calls()`：挂断后 15 秒仍无最终应答的呼叫标记结束，防止历史无限增长。

## 演示脚本

`scripts/demo.py` 用三个 HTTP API 核对两端实收信令，分三阶段：

1. **正常路由 + 竞态挂断 + 立即重拨**：call 1001 收到 180 后挂断（CANCEL 到
   网关），随后立刻拨 1002；call 1 的 200 + 2 次重传到达后，网关日志只有
   `INVITE, CANCEL`，分机日志为每份 200 一个 ACK（首份 ACK 先于 BYE）+
   恰好一个 BYE；call 1002 同样在分机侧完成 ACK/BYE。
2. **解析失败 → 保留 → 重试补发**：网关把 call 1003 的 200 Contact 设为不可
   解析主机名（`ext-missing.invalid`）；`GET /calls/3` 显示
   `contact_resolve_error` 与 `ack_pending=1`，分机侧无任何信令；随后把网关
   Contact 改回可达的 `extension:5060`，下一份 200 重传触发重试，控制台按
   6 份 200（首份 + 5 次重传）补发 6 个 ACK 并发出唯一 BYE，网关侧始终没有
   ACK/BYE。
3. **失败后的重拨**：call 1004 在解析插曲结束后正常接通、挂断。

脚本任何断言失败都会以 `FAIL:` 非零退出。Compose 默认参数直接可用；
本地三进程手跑时用 `--console/--gateway/--extension/--good-contact-host/
--good-contact-port` 覆盖。

## 模拟话机

配置项（环境变量或 `POST /scenario`）：

| 字段 | 含义 |
| --- | --- |
| `provisional_delay` | 180 Ringing 延迟 |
| `final_delay` | 180 之后最终应答延迟 |
| `final_status` | 最终应答码（200 / 486 / 603 …） |
| `retransmit_200` / `retransmit_interval` | 200 重发次数与间隔 |
| `answer_after_cancel` | 收到 CANCEL 后仍回 200（竞态场景） |
| `final_after_cancel_delay` (`PHONE_CANCEL_FINAL_DELAY`) | CANCEL 后 487/200 延迟 |
| `cancel_response_status` / `bye_response_status` | CANCEL / BYE 的应答码 |
| `contact_host` / `contact_port` (`PHONE_CONTACT_HOST/PORT`) | 200 Contact 指向的接听端 |

`POST /reset` 清空记录；`GET /received?call_no=N` 返回该模拟端点实收/实发信令。
分机端对没有见过 INVITE 的对话也会记录 Contact 路由来的 ACK/BYE（按
`X-Seat-Call` 归集），并对 BYE 回 200。

## 测试

```bash
python3 -m pytest -q
```

17 个用例走真实 UDP（asyncio 事件循环 + 真实套接字），覆盖原有 12 个场景
（正常接通挂断、振铃挂断 CANCEL、CANCEL 200 不等同 INVITE 终态、旧 200 竞态
ACK+单次 BYE、重发 200、旧回包不影响当前呼叫、多通旧呼叫并行收尾、临时应答前
挂断、486 拒绝、坐席占用 409、HTTP 契约），以及本次新增的 5 个 Contact 路由
用例：

- 2xx ACK（`CSeq: 1 ACK`、Request-URI=Contact）与 BYE 到达独立分机，
  网关只收到 INVITE；
- Contact 解析前两次失败、第三次成功：错误进呼叫查询、ACK 队列保留 3 份，
  恢复后补发 3 个 ACK + 首个 ACK 后的唯一 BYE；
- 真实不可解析 `.invalid` 主机名：`contact_resolve_error` 可见、信令保留；
- Contact 为真实主机名（`localhost`，AF_INET 解析）时 ACK/BYE 正确投递；
- Contact 解析阻塞期间挂断并立即重拨：新呼叫独立完成，解析结果仅用于原呼叫，
  释放后原呼叫补发 ACK+BYE。

## 本地无 Docker 时的三进程跑法

```bash
python3 -m uvicorn mockphone.app:app --host 127.0.0.1 --port 18080 \
  # 环境: PHONE_SIP_PORT=15061 PHONE_CONTACT_HOST=127.0.0.1 PHONE_CONTACT_PORT=15062 ...
python3 -m uvicorn mockphone.app:app --host 127.0.0.1 --port 18081 \
  # 环境: PHONE_SIP_PORT=15062
python3 -m uvicorn sipconsole.app:app --host 127.0.0.1 --port 18000 \
  # 环境: SIP_BIND_PORT=15060 SIP_ADVERTISE_HOST=127.0.0.1
  #       PHONE_SIP_HOST=127.0.0.1 PHONE_SIP_PORT=15061
  #       PHONE_HTTP_URL=http://127.0.0.1:18080 EXTENSION_HTTP_URL=http://127.0.0.1:18081
python3 scripts/demo.py --console http://127.0.0.1:18000 \
  --gateway http://127.0.0.1:18080 --extension http://127.0.0.1:18081 \
  --good-contact-host 127.0.0.1 --good-contact-port 15062
```

## 已知限制

- UDP 不可靠传输，无 SIP 事务层定时器（B/C/D 重传、超时 408）。
- 2xx ACK 的补发由“同一对话 200 重传到达”驱动；若首份 ACK 与后续所有 200
  重传都丢失，没有独立的 ACK 超时重传。BYE 发出后若无 200 应答，不做 BYE 重传。
- 只支持 IPv4 Contact（`AF_INET`）；IPv6/`sips:` 未处理。
- 单进程内存状态，重启后呼叫历史丢失；只支持单个坐席。
- 无 SIP Digest 认证、无 SDP/媒体协商（本任务只要求信令路由）。
