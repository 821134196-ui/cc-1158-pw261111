# mqsim — 内存限额 + 磁盘落盘 + 租户预留的消息队列模拟器

一个确定性的离散事件模拟器,实现带以下特性的单队列 broker:

- **内存限额**:全局内存预算,所有租户共享,任何时刻 `Σ used ≤ limit`(台账逐操作校验)。
- **租户预留**:每租户保留字节数;共享池 = 预算 − Σ预留;大消息不得动用共享池中的
  小消息保护区(`SMALL_RESERVE`),因此大消息洪水无法把小消息挤到无法确认。
- **磁盘落盘**:内存压力触发溢写(spill)。批次在写盘完成前处于 *in-flight* 状态——
  仍占内存、**绝不计入可释放**;写盘采用 temp+rename,崩溃后未提交的 temp 段由恢复流程清理。
- **持久化**:WAL 先记日志再确认入队(fsync);确认过的消息在崩溃重启后按原顺序交付,
  不重不漏。WAL 卷与溢写卷分离,故障注入只写满溢写卷。
- **点对点投递**:逐条投递、逐条确认,严格按入队顺序;消费者断开时未确认消息回队。

## 两种准入策略

- `reactive`(**入口限流**):不做后台溢写。入队发现内存/共享池不足时,同步溢写恰好
  需要的字节,生产者等待写盘完成;无法回收则限流,生产者退避重试直至截止时间。
- `proactive`(**主动溢写**):后台溢写器在物理内存超过高水位(70%)或共享池占用超过
  60% 时提前把最老批次刷到磁盘,维持准入余量;入队路径与 reactive 相同作为兜底。

## 运行

```bash
python3 tests/run_tests.py     # 不变量测试(7 项)
python3 -m mqsim.experiment    # 固定负载下的策略对比实验(确定性,约 1 分钟)
python3 -m mqsim.crash_demo write /tmp/mq && python3 -m mqsim.crash_demo verify /tmp/mq
                               # 跨进程崩溃-恢复演示
```

实验时间线(虚拟毫秒):10–2600 固定报价负载 → 1400 **磁盘写满 + 消费者断开同时注入**
→ 2400 broker 崩溃 → 2500 从 WAL+溢写段恢复 → 消费重连,排空并校验顺序。
结果见 [REPORT.md](REPORT.md),图表见
[docs/strategy-comparison.html](docs/strategy-comparison.html)
(`tools/render_chart.py` 重新生成)。

## 代码结构

| 文件 | 职责 |
| --- | --- |
| `mqsim/ledger.py` | 内存台账:预留、大小消息分类、in-flight 不计可释放、回收账 |
| `mqsim/wal.py` | 预写日志(enqueue/ack/spill 记录,fsync 后确认) |
| `mqsim/diskstore.py` | 溢写段存储:容量预算、temp+rename、崩溃清理、DiskFull |
| `mqsim/broker.py` | 准入、溢写调度(两种策略)、顺序投递、崩溃与恢复 |
| `mqsim/workload.py` | 固定负载脚本(确定性种子,两策略逐字节一致) |
| `mqsim/experiment.py` | 离散事件驱动、故障注入、指标采集与校验 |
| `mqsim/crash_demo.py` | 跨进程崩溃-恢复演示(供测试子进程调用) |
