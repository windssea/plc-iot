# A3 独立复核问题复测 · Python 双驱动

2026-12-29，主目录 `D:\work\code\PLCnext-iot`，main 基准 `33e48ed070c3f6755103a0ce128b2bc08f844b85` 加本地 X1、A3 在途成果。保留 [X1 原始基线](2026-12-29-gateway-v1-x1.md) 和 [A3 首轮报告](2026-12-29-gateway-a3.md)。本记录仅为开发自测，待独立复审。

## 反例和实测结果

[新增复测](../../tests/test_gateway_a3_review.py) 使用生产 DeviceRuntime.prepare、activate、publish、rollback，真实运行轮询和健康任务。注入只读响应、时钟和 MQTT 提交与确认，不手动激活 PointEvents。首轮六个反例在修改前全部失败，随后扩展了跨 PUBACK 和跨槽暂停检查，也先复现了失败。最终九项通过。

| 问题 | 修改前 | 修正后 |
| --- | --- | --- |
| ① P1、P2 版本复用，T03/T07/T10 | 10 成功后发布 11，原执行器未切换采样上下文时均返回 ONLINE、good=1、100125。旧请求结束后 P1 仍有 BAD_PROTOCOL。旧心跳挂起，切换后又提交 10 的设备状态。 | 发布后立即及 11 首读阻塞时，均为 CONNECTING、good=0、lastError 和 lastGoodTimestamp 为空。旧心跳确认后下一条设备状态为 11、CONNECTING。新 GOOD 后 ONLINE、good=1、200250。另测旧请求在发布前已失败，P1 BAD_PROTOCOL、P2 BAD_TIMEOUT 都未继承。 |
| ② P1 拆分超时和预算耗尽，T03/T07/T12 | 0–2 合读非法，单读 0 成功、1 超时。第 2 点没有单读，仍记入 last_result。六点合读耗尽四次预算时 4、5 也错误记入。 | 请求 (0,3)、(0,1)、(1,1)，只有 0、1 有真实结果，2 保持 UNKNOWN，漏轮 1。六点场景仅 0–3 有结果，4、5 保持 UNKNOWN，漏轮 2。两例都在单读 1 时失去可信时间，后续真实结果时间为空，不影响 0 的最后有时成功记录。 |
| ③ P1 部分完成后重启或回滚，T01/T05/T12 | 首点返回 0.2、次点阻塞，停止重启或换设备参数后回滚，首点再读 0.5 时名义槽间隔为 0。暂停 700 ms 后仍取 300 ms 的过时槽。 | 300 ms 周期，直接重启和真实回滚均在下一槽再读，间隔 300 ms，仅次点漏轮 1。暂停约 700 ms 后恢复到 600 ms 槽，全块另错过一个两点槽，共计 3 次点漏轮。change 的 0.2、0.5 分属两个合法新读，均按原规则组批。 |

- 诊断在两个驱动的共同入口对照当前 SampleContext，隔离旧状态、错误和成功时间。保留真实任务失败、旧 STALE 和设备错误。健康任务在异步等待后复核配置与活动身份，已经提交的旧心跳不能撤销，尚未提交的旧状态不再补发。
- ModbusReader.read_block 的结果字典只含实际完成的点。直接调用者需检查键是否存在。原先八点预算测试已按四个实际请求核对键，仍检查合读加拆分共五次请求、四个 BAD_PROTOCOL。未单读点不产生额外 BAD，不刷新先前结果，仍由原阈值检测 STALE。
- 轮询在退出本槽时统一结算已完成数、未完成数和整槽跳过数，取消也执行。恢复沿用原网格，只跳过已完整错过的周期。此处重启指同一进程相同上下文，不提供跨进程或掉电恢复承诺。

## X2 和回归

[固定时钟样例](../../tests/fixtures/gateway-a3-v1.jsonl) SHA-256 为 `8D565FBFE3310FEF158A8022DDC5A883E6FC01AAB6368E25C1A0C753ABA98A3C`，修改前后相同。原测试重新生成 8 批 DATA，归一随机 messageId 后逐字节相同。该样例覆盖正常双点事件，未模拟本次拆分中断。新反例里未尝试的尾点不再增加伪造失败批，状态切换不会沿用旧值。v1 Schema、报告策略、原批重传和定时发布周期未改。

主目录既有 Python 3.12，SQLite 连接守卫下 81 项通过（12.415 秒），补充白名单 76 项通过（23.319 秒）。两组共 157 项，包含回环套接字、注入式逻辑测试、时钟、队列策略和 22500 事件容量检查。补充用例直接取 X1 报告中的明确白名单。未执行全量 discover、真实数据库、持久化 Outbox、外部服务或 PLC 测试。

```powershell
.\.venv\Scripts\python.exe -B -c "import tools.run_startup_regression as r; r.MODULES += ('test_gateway_a3','test_gateway_a3_review'); raise SystemExit(r.main())"
$cases = (Get-Content doc/verification/2026-12-29-gateway-v1-x1.md | Where-Object { $_ -match "^    'test_" } | ForEach-Object {$_.Trim().Trim("'")})
if ($cases.Count -ne 22) {throw 'case count'}
$cases += 'test_phase1_outbox.MemoryOwnershipTests','test_phase1_accounting.AccountingTests.test_source_repeat_only_adjacent_physical_original_utc_and_survives_buffer_reload','test_phase1_accounting.AccountingTests.test_filter_time_invalid_and_capacity_are_different_facts','test_phase1_events.SelectionVectors.test_no_new_result_means_no_synthetic_cyclic_repeat','test_phase1_events.SelectionVectors.test_same_process_reload_preserves_committed_baseline_and_grid'
.\.venv\Scripts\python.exe -B -c "import sys, tools.run_startup_regression as r; r.MODULES = tuple(sys.argv[1:]); raise SystemExit(r.main())" @cases
```

仅修正本仓 A3 兼容路径，未增加协议、依赖、开关或持久化。R01/R06 的四格、现场时钟、积压、允许损失及恢复时间仍待核验。未换包、未启用独立改位。
