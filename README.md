# 双路 RTP 回放调度器（FastAPI）

网管在回放双路 RTP 抓包、排查**声画错位**时，需要先回答一个问题：**哪些帧还能赶在播放时刻到达并播出，哪些帧要丢弃、为什么丢**。本服务按这一业务场景实现离线调度：

* 输入两路 RTP 流的抓包摘要（每帧一包）、各路的 RTCP 接收报告，以及统一的播放延迟和缓冲上限；
* 输出**每一帧**的播放时刻，或丢弃原因（含回放结束仍未播放的帧）；
* 全部时间运算使用有理数（`fractions.Fraction`），不会产生浮点漂移；HTTP 层只做定点小数展示，同时给出精确分数。

---

## 1. 启动

```bash
docker compose up --build
```

启动后：

| 地址 | 用途 |
| --- | --- |
| <http://localhost:8000/docs> | Swagger UI（可直接粘贴示例、执行 `POST /api/schedule`） |
| <http://localhost:8000/api/example> | 一键示例：完整请求 + 参考输出 |
| <http://localhost:8000/policies> | 可选的缓冲淘汰策略说明 |
| <http://localhost:8000/healthz> | 健康检查（compose healthcheck 使用） |

端口可用环境变量覆盖：`PORT=9000 docker compose up --build`。

本机不装 Docker 时也可直接运行：

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

---

## 2. 输入模型

所有时刻（帧到达、RTCP 报告到达、报告里的参考时刻、回放结束时刻）共用**同一时基**，单位为秒。

```json
{
  "playback_delay": "0.25",
  "buffer_limit": 16,
  "buffer_policy": "drop_farthest_future",
  "playback_end_time": "1.5",
  "streams": [
    {
      "id": 1,
      "clock_rate_hz": 90000,
      "rtcp_reports": [
        {"arrival_time": "0.10", "reference_rtp_time": 4294965496, "reference_time": "0.10"}
      ],
      "frames": [
        {"rtp_timestamp": 4294965496, "arrival_time": "0.08"}
      ]
    },
    {
      "id": 2,
      "clock_rate_hz": 48000,
      "rtcp_reports": [
        {"arrival_time": "0.10", "reference_rtp_time": 4800, "reference_time": "0.10"}
      ],
      "frames": [
        {"rtp_timestamp": 4800, "arrival_time": "0.07"}
      ]
    }
  ]
}
```

* `playback_end_time` 与 `playback_duration` 二选一（都给出时前者生效并给 warning）；`playback_duration` 表示“最晚到达时刻 + 该时长”。
* 时间字段可写 JSON 小数、字符串或整数；字符串/小数按十进制精确转换（`0.1` 就是 `1/10`）。
* 每路时间戳跨度必须小于半圈（`2**31` 个 tick），否则返回 422 —— 这是“只用已到报告 + 就近展开”能唯一对时的前提。

## 3. 语义（逐条对应需求）

1. **采样时刻**：`sampling = reference_time + (unwrap(ts) - reference) / clock_rate`。
   只用**本路当前已到达的最新报告**（事件时刻 <= 当前时刻）；未到报告之前到达的帧进入“未对时”状态，仍占缓冲，等报告到达后再对时。
2. **32 位回绕**：把 32 位时间戳展开到距参考值最近的代表值（参考值本身可已越过 `2**32` 或为负），距离必须 `< 2**31`。
3. **播放时刻** = 采样时刻 + 统一延迟 `playback_delay`。
4. **事件顺序**：到达事件与播放时刻在同一事件时钟上排序；**同一时刻先处理到达事件**（其中同一时刻的 RTCP 报告先于帧到达生效），再触发该时刻到点的播放。播放/丢弃一旦发生即**终态**。
5. **迟到报告**：新报告对本路所有“待播”帧重新计算采样时刻并重排（堆中旧条目失效），若新播放时刻已过则丢弃（`overdue`）。已播放/已丢弃的帧结果不变。
6. **共享缓冲**：两路共用一个 `buffer_limit`，未对时帧也计数；每次事件后若超限，按 `buffer_policy` 淘汰（默认 `drop_farthest_future`：优先淘汰未对时帧/最远未来帧）。可选 `drop_oldest_arrival`、`drop_newest_arrival`、`drop_earliest_sampling`。
7. **收尾**：到达 `playback_end_time` 后，所有未播放帧（含回放结束后才到达的帧）都标记为 `drop_reason = "end_of_replay"` 并给出说明；响应逐帧交代。

### 丢弃原因

| `drop_reason` | 含义 |
| --- | --- |
| `buffer_full` | 共享缓冲超限，被策略淘汰；`drop_detail` 写明持有数、上限、策略与触发时刻 |
| `overdue` | 到达或新报告使播放时刻已过（迟到帧 / 迟到报告把帧排到过去） |
| `end_of_replay` | 回放结束时仍未播放；区分“仍在缓冲”“从未对时”“回放结束后才到达”三种情形 |
| `invalid_timestamp` | 时间戳距报告参考值 ≥ 半圈，无法唯一展开（正常输入会被入参校验提前拦截） |

## 4. 输出

```json
{
  "status": "played",
  "playback_time": "0.35",
  "playback_time_exact": "7/20",
  "synced_by_report": 0,
  "last_sampling_time": "0.1",
  "last_playback_time": "0.35",
  "drop_reason": null,
  "drop_detail": null
}
```

* 每帧同时返回 `last_sampling_time` / `last_playback_time`（帧被丢弃时最后一次算出的值），便于核对“新报告重排后过点”的过程。
* `summary`：帧数、播放数、丢弃数、按原因汇总、峰值占用、缓冲超限事件次数。
* `warnings`：参考时刻晚于报告到达（前向外推）、缺报告、回放结束后到达的帧/报告、`buffer_limit=0` 等需要人工关注的情况。

## 5. 实现结构

```
app/engine.py    纯逻辑调度引擎（无 I/O，便于单测）：展开、对时、事件循环、淘汰、收尾
app/main.py      FastAPI 路由、Pydantic 入参校验、OpenAPI 文档
app/example.py   /docs 与 /api/example 使用的带 32 位回绕示例
tests/           38 个单测/接口测试
scripts/self_check.py  三项自测（回绕、报告迟到、缓冲满载）+ 回放结束用例
docs/self-check.json   自测实际输出（可复现）
```

关键实现点：

* 事件表 = (时刻, 类型, 序号)，类型 `0` 报告 < `1` 帧 < `2` 回放结束；同一时刻的播放延后到该时刻全部到达事件处理完之后触发（等价于“到达优先”）。
* 待播帧用 `(播放时刻, 到达序号)` 最小堆排序；报告重排后旧堆条目惰性失效（校验 `state` 与 `playback_time` 一致）。所有时刻本身用 `Fraction`，相同播放时刻再按到达先后定序，结果确定。
* 未对时帧不入堆、只占缓冲；报告到达时对“本路全部待播帧”重算并入堆。
* 合法输入下不会抛异常退出；非法输入（非 2 路、策略名错误、时间戳越界、跨度 ≥ 半圈、缺结束时刻等）在 Pydantic/引擎层给出明确错误，接口返回 422 和可读 `detail`。

## 6. 自测与实测结果

```bash
PYTHONPATH=. python3 -m pytest tests -q     # 38 passed
PYTHONPATH=. python3 scripts/self_check.py  # 生成 docs/self-check.json
```

`docs/self-check.json` 由脚本实际生成（`all_passed: true`），要点：

| 场景 | 构造 | 实测结果 |
| --- | --- | --- |
| **32 位回绕** | 90 kHz 一路参考时间戳 `2**32-40`，帧横跨 `2**32-1 → 0 → 40 → 400` | 5 帧全部播放，播放时刻 `0.35 / 0.350433333333 / 0.350888888889 / 0.354888888889`，严格单调、无回绕错序 |
| **报告迟到（重排待播帧）** | 第一份报告 0.10 对时；第二份 0.50 才到，参考时刻改为 0.15，两帧仍缓存（播放 ≥ 0.6） | 两帧被新报告重排为 `0.56 / 0.57`，`synced_by_report=1`，全部播放 |
| **缓冲满载** | 上限 2；流 1 无报告（未对时帧也计数），流 2 帧陆续到达 | `buffer_full_events=2`、峰值占用 3；按 `drop_farthest_future` 先淘汰流 1 未对时帧，流 2 帧正常播放；warning 提示“no RTCP report arrived” |
| 回放结束仍有未播放帧 | 延迟 2 s、结束 1.0 s；一帧在缓冲中、一帧 1.5 s 才到 | 两种情形都 `end_of_replay`，`drop_detail` 分别写明“仍在缓冲（播放时刻 2.1）”“回放结束后才到达” |

`tests/` 另覆盖：精确展开边界（半圈拒绝）、同刻到达优先、报告与帧同刻时报告先生效、终态不可变（报告晚于播放不得改结果）、`playback_duration` 推算、`90000 Hz` 非有限小数、422 校验、`/docs` 与 OpenAPI、各淘汰策略。

> 说明：本次开发环境没有 Docker 守护进程，**未能实际执行 `docker compose up`**。Dockerfile/compose 已按可运行方式编写（`python:3.11-slim` + 固定依赖 + 非 root + healthcheck），FastAPI 应用与依赖已在本地 3.11 环境实测通过；compose 实起需在装有 Docker 的机器验证。

## 7. 对注意事项的核对

* **改动核对**：`git status` 仅新增本服务文件（`app/`、`tests/`、`scripts/`、`docs/`、Docker/依赖/README），未改动仓库原有内容；`pytest` 全绿，`self_check.py` 全部通过。
* **需求逐条落位**：双路/每帧一包、双时钟、统一时基、最新已到报告、回绕与半圈限制、采样+统一延迟、同刻到达优先、新报告重排/过点丢弃/终态不变、共享缓冲含未对时帧、满载可选淘汰、逐帧播放时刻或丢弃原因、回放结束交代 —— 均有实现与对应测试。
* **余项 / 已知限制**：
  1. 未在真实 Docker 环境实起 compose（见上）。
  2. 携带帧的 RTP 解码顺序（例如视频 B 帧的 marker/seq）未建模：任务要求“每帧一包、按时间戳对时”，输出按播放时刻排序而非按到达解码顺序重排；真实播放器的解码重排需另加 seq 扩展。
  3. RTCP 报告仅用 `(arrival, reference_rtp, reference_time)` 三个字段；未使用源标识（SSRC）与“报告发送时刻”推导 RTT。
  4. 报告重排是 O(本路待播帧) 全量重算，缓冲上限内可接受；超大缓冲时可改为只重算受影响的区段。
  5. 输入校验按“每路跨度 < 2**31”；跨路绝对时间差不受限（两路本就独立对时）。
