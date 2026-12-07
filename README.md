# UPS 低电量停机演练台

值班员演练：UPS 发出低电量告警后，停掉采样入库服务，并查清哪些读数需要补传。
Flask 操作页 + 两路采集器 + 单个 SQLite 入库进程，Docker Compose 启动。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8080
```

本地直接运行（Python 3.11+）：

```bash
python3 -m pip install -r requirements.txt
python3 app.py          # 默认 8080，可用 PORT / DATA_DIR 覆盖
```

## 演练流程

1. 告警前设置**断电倒计时**、**关库预留时长**、**各路写入延时**（毫秒）。
   关库预留必须小于倒计时；参数只能在告警前修改。
2. 点「触发低电量告警」：两路开始采集，倒计时开始。
3. 告警后仍可对任意一路「试送读数」。
4. 每路可单独「停收」。停收后该路进入排空（DRAINING）并**拒收新读数**。
5. 排空期间可「取消在途写入」：取消的写入即使随后继续执行也**不会落库**。
6. 两路都停收、排空确认、在途写入全部提交或取消后，「确认关库」才可执行。
   若距断电不足关库预留时长，关库被拒；到点仍未关库则报**停机失败**。
7. 页面列出每路：停收时刻、排空确认时刻、已落库读数编号、需补传读数编号、
   在途与已取消读数，以及 SQLite 实际落库条数。

## 关键规则与实现

- `IngestWorker`（`drill.py`）是唯一写 SQLite 的进程（单写线程）。每条采集路
  一个有序车道（lane）：读数受理时盖上 `due_at = 受理时刻 + 本路延时`，写入线程
  总是提交各车道队头中到期最早的一笔。因此长延时的一路不会堵住另一路，同一路
  未取消的读数仍按受理顺序落库，且每笔都完整经过本路设定的延时。
- 取消成功的读数立即从车道中移除：迟到的写入不会落库，也不再阻挡本路后续写入；
  提交前在同一把锁内还有最后一次取消检查兜底。已提交后再取消会返回失败，读数
  保留在"已落库"列表，不会伪造补传清单。
- 需补传 = 已受理但未提交的读数（含已取消的写入）。
- 关库条件：两路 STOPPED + 无在途写入 + 剩余时间 ≥ 关库预留。
  超时未关库 → 状态 `failed`（停机失败）。
- 每路读数编号如 `R-A-0001` / `R-B-0001`。

## API（页面同源调用）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 全量状态快照 |
| POST | `/api/configure` | `{countdown_s, close_reserve_s, delays:{collector_a,collector_b}}` |
| POST | `/api/alarm` | 触发告警 |
| POST | `/api/stop/<collector>` | 停收某一路 |
| POST | `/api/push/<collector>` | `{value}` 试送读数（停收后返回 rejected） |
| POST | `/api/cancel/<collector>` | 取消该路在途写入 |
| POST | `/api/close` | 确认关库（条件不满足时拒绝） |
| POST | `/api/reset` | 换新数据库并重置演练 |
| GET | `/api/readings` | SQLite 已落库明细 + 状态 |

## 测试

```bash
python3 -m unittest discover -s tests -v   # 引擎单测，无需浏览器
# 另有三个联调脚本，需要先启动服务：
python3 tests/e2e_api.py                   # DRILL_BASE 默认 http://127.0.0.1:8099
python3 tests/e2e_lanes.py                 # 快慢两路交错 / 取消后继续入库 / 停收排空
python3 tests/browser_check.py             # 需 pip install playwright && playwright install chromium
```

`tests/browser_check.py` 覆盖：参数应用、告警、A 停收后试送被拒、B 仍可试送、
取消在途、排空确认、关库成功/失败横幅、已落库与需补传不重叠、无前端 JS 异常。
`tests/e2e_lanes.py` 覆盖入库等待优化：短延时一路在长延时未结束时先落库、
被取消读数留在补传清单且不再阻挡本路后续写入、停收后排空等到延时结束的提交。

## 未完成 / 已知限制

- SQLite 单文件 + 单写入进程，未做多实例/主备切换。
- 采集器是内置模拟器（定时产生读数），未对接真实仪表协议。
- 倒计时与写入延时均为进程内模拟，不模拟操作系统级断电。
- 关库后服务不再接受新的试送/停收，需 `/api/reset` 开始下一轮演练。

## Docker

`Dockerfile` 基于 `python:3.11-slim`，非 root 运行；`docker-compose.yml` 暴露 8080，
数据卷 `drill-data` 持久化 SQLite，健康检查打 `/api/state`。
