# 双连接发送器（Dual-Connection Sender）

本地数据采集客户端的双链路传输原型：**快链路**吞吐高但间歇停顿/断链，**慢链路**
稳定但吞吐很小。同一次采集里混合了三类语义不同的读数，发送器必须让传输队列、
链路估计和接收端重排协同工作，在受控的延迟、重排、黑洞和断链样本下，区分
"已不值得补发的读数"与"不能跳过的控制消息"。

纯 Python 标准库实现，事件驱动仿真，固定随机种子可复现。

## 消息语义

| 类型 | 例子 | 顺序要求 | 新鲜度 | 丢了怎么办 |
|---|---|---|---|---|
| `CONTROL` | 布防/撤防、配置、批次结束标记 | 全局保序 | 永不过期 | 无限重传，必须到达 |
| `SEQ` | 有因果依赖的顺序读数 | 流内保序 | 永不过期 | 重传到到达为止 |
| `POINT` | 温度/振动等点值采样 | 最新值优先 | 带 TTL | 被新值取代或过期后不再补发 |

`POINT` 是"可被下一值替代"的读数：同一条点值流上，新值进入队列时旧值立即标记
为 superseded；在途的旧值允许当前传输走完（不浪费已花掉的带宽），但 RTO 后
绝不重传。TTL 到期的点值同理。

## 架构

```
应用采集
   │ send(Message)
   ▼
TransportQueue（dualconn/queue.py）
   ├─ 三优先级车道 CONTROL > SEQ > POINT
   ├─ POINT 同流取代（supersede）与 TTL 过期淘汰
   └─ 在途表 + 每链路窗口字节
   │
   ▼
Policy.choose / Policy.on_rto（dualconn/policies.py）
   │  依据每链路 LinkEstimator 的状态/RTT/RTO/投递速率选路
   ▼
Link（fast / slow，dualconn/links.py）
   │  受控的带宽、延迟、抖动、重排、黑洞、显式断链
   ▼
Receiver（dualconn/receiver.py）
   ├─ CONTROL/SEQ：重排缓冲，按序号顺序上送，缺口靠重传补齐
   ├─ POINT：乱序也接收，旧值标记 stale_on_arrival
   └─ 每个数据包回 cumulative ack + SACK
   │
   ▼
Sender.on_ack：SACK 抑制跨链路重复重传，更新估计器
```

### 三个组件如何协作

1. **传输队列**决定"哪些读数还值得发"——取代和过期在入队/在途两个阶段都生效，
   控制和顺序消息不受影响。
2. **链路估计器**（`estimator.py`）独立维护每条链路的 SRTT/RTTVAR（RFC 6298 风格）、
   RTO、滑动窗口投递速率，以及 `UP / STALLED / DOWN` 三态。快链路静默丢包时
   RTO 退避并转入 STALLED；显式断链由链路层立即标记 DOWN。
3. **接收端重排**用每流重排缓冲保证顺序流不乱序上送，SACK 把"已收到但有缺口"
   的序号反馈给发送端；发送端据此抑制已经在另一条链路上送达的重传。
4. **RTO 处理按消息优先级排序**：超时的控制包不会排在大批超时点值后面。黑洞
   丢包立即释放窗口字节（重传仍由 RTO 计时驱动），避免排队的控制消息被已知
   浪费的字节堵死。

## 三种选路策略对照

| 策略 | 新包选路 | RTO 行为 | 价值感知 |
|---|---|---|---|
| `adaptive-dual`（本方案） | 点值优先快链路；停顿且慢链路能在 TTL 内送达才切慢链路；控制/SEQ 按最小预计完成时间 | 控制消息激进切换；点值过期/被取代即放弃 | 是 |
| `fixed-primary-backup`（基线 1） | 全部走快链路，仅链路层显式 DOWN 才用慢链路 | 默认只在主链路重传，连续 2 次 RTO 才不情愿地切换 | 否，过期点值照常重传 |
| `remaining-time`（基线 2） | 每个包都选预计 time-to-ack 最小的链路 | 同上规则，但对所有消息一视同仁 | 否，能识别停顿但不区分消息价值 |

## 受控实验场景（`experiments/scenarios.py`）

流量（10 s 采集）：控制 128 B/1 s；顺序读数 256 B/0.25 s；两条点值流各
128 B/0.05 s，TTL 分别 0.8 s、0.5 s。快链路 32 KB/s、30 ms 单向延迟；
慢链路 4 KB/s、80 ms。

- **S1-clean**：干净信道，基线行为
- **S2-fast-stalls**：快链路 3 段静默黑洞（0.8–1.5 s），只能靠 RTO 发现
- **S3-fast-outage**：快链路显式断链 3 s，链路层报 DOWN
- **S4-reorder**：35% 概率附加延迟造成乱序，考验重排缓冲与 SACK
- **S5-mixed**：断链 + 黑洞 + 重排叠加的最坏组合

## 运行

```bash
python3 -m unittest discover -s tests -v   # 27 个单元/端到端测试
python3 -m experiments.run                 # 文本对照报告
python3 -m experiments.run --csv           # 机器可读指标（results.csv 为留存样本）
```

## 关键结果（完整数据见 `experiments/results.txt` / `results.csv`）

所有场景、所有策略下 **控制消息 9/9 全部送达，顺序流零缺口**——这是硬不变量，
测试中强制校验。策略差异体现在代价上：

| 场景 | 策略 | 总投递率 | 重传 | RTO | 控制延迟中位数 | 慢链路字节 |
|---|---|---|---|---|---|---|
| S2 快链路反复停顿 | adaptive | 93.5% | 6 | 14 | 123 ms | 46 848 |
| S2 | fixed-primary-backup | 66.3% | 71 | 71 | 4 433 ms | 0 |
| S2 | remaining-time | 94.2% | 14 | 14 | 124 ms | 47 104 |
| S5 混合故障 | adaptive | 90.8% | 6 | 21 | 125 ms | 48 640 |
| S5 | fixed-primary-backup | 79.7% | 63 | 63 | 1 060 ms | 10 624 |
| S5 | remaining-time | 93.5% | 21 | 21 | 124 ms | 50 048 |

读数：

- **固定主备在静默黑洞下几乎失效**：它看不见停顿，持续在主链路上超时退避
  （S2 中 71 次 RTO、控制延迟中位数 4.4 s），而两个估计器驱动的策略在 ~120 ms
  内就把流量移到慢链路。
- **本方案相对 remaining-time 的优势在价值感知**：两者选路能力接近，但本方案
  会主动放弃已被取代/过期的点值（S5 中 3.4% 的传输被识别为不值得补发），
  remaining-time 与固定主备对这些读数一视同仁地重传。
- **显式断链（S3）下三者都能保住控制消息**：固定主备靠链路层 DOWN 通知切换，
  但只用了 18.8 KB 慢链路容量（更谨慎），自适应与 remaining-time 充分利用慢链路。
- **重排场景（S4）**接收端重排缓冲吸收了数百个乱序包，顺序流零缺口；跨链路
  重复包由 SACK 在发送端抑制（去重路径有专门单元测试覆盖）。

## 代码地图

```
dualconn/
  model.py      消息类型与优先级
  queue.py      值感知传输队列：取代、TTL、在途表、窗口
  estimator.py  每链路 SRTT/RTO、投递速率、UP/STALLED/DOWN
  links.py      受控信道：带宽/抖动/重排/黑洞/断链
  receiver.py   重排缓冲、POINT 乱序接收、cumulative ack + SACK
  policies.py   三种选路策略
  sender.py     发送器主循环：RTO、SACK 抑制、窗口管理
  sim.py        事件驱动仿真引擎与指标
experiments/
  scenarios.py  五个受控场景与流量模型
  run.py        对照实验入口
tests/          27 个测试（队列/估计器/接收器/发送器/端到端不变量）
```
