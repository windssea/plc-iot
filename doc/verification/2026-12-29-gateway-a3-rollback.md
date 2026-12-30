# A3 双驱动回滚丢失真实错误复测 · R06/T03

2026-12-29，主目录 `D:\work\code\PLCnext-iot`，main 基准 `33e48ed070c3f6755103a0ce128b2bc08f844b85` 加本地在途源码。沿用 [X1](2026-12-29-gateway-v1-x1.md)、[A3 首轮](2026-12-29-gateway-a3.md)、[前次复测](2026-12-29-gateway-a3-retest.md) 的原始证据。本次为开发自测，待独立复审。

**修后候选 SHA-256** 为 `b96a43f171701da5a0dde52d32257d4e27d2edf87088b445d9469c095366ba5e`。下方命令按相对路径排序，对 94 个文件逐个归一 CRLF 后计算 SHA-256，再对含文件名和散列的清单取摘要。范围为 Python 运行源码、顶层 Python 测试、无库入口、v1 Schema 和 X2 样例。该摘要标识工作区候选，不代表安装包或已签发版本。

## 复现和修正

[新增六例](../../tests/test_gateway_a3_rollback.py) 对 P1 Modbus 和 P2 OPC UA 分别运行生产采集任务、DeviceRuntime 事务和 HealthPublisher.snapshot。协议读和 UTC 时钟由测试注入。P=80 ms，旧阈值 170 ms，版本 10 先产生 UNKNOWN、GOOD(100125)、BAD_TIMEOUT、STALE。候选 11 只换端口，执行 prepare、activate，再分别走 rollback 或 publish。用端点准入和 OPC UA 建连等待阻止新读取。

| 检查点 | P1、P2 修改前 | P1、P2 修改后 |
| --- | --- | --- |
| 回滚到原 10，立即及 130 ms 后 | OFFLINE，lastError 被替换成 STALE，lastGoodTimestamp=100125 | OFFLINE，lastError=BAD_TIMEOUT，lastGoodTimestamp=100125。点质量仍为 STALE |
| 原 10 同进程重载，重新创建执行器，采集上下文相同 | 同样丢失 BAD_TIMEOUT | 原错误保留，采集调用仍为 2，事件仍为 4，last_result 未变 |
| 原执行器恢复实际 GOOD 或同上下文重载后恢复 | 回滚断言已失败 | ONLINE，lastError 为空，lastGoodTimestamp=211111 |
| 对照，实际发布 11 | CONNECTING，旧错误与旧成功时间为空 | 继续隔离，首读前 CONNECTING，收到新 GOOD 后 ONLINE/211111 |

原先 start 会清除执行器错误，Modbus 重启轮询还会再次清除。未发生新读取时，诊断退回使用 STALE 作为错误原因。现将最近错误放入 PointEvents 的现有采集上下文，与点质量和最近有时间的成功记录分开。只有当前上下文已发布的实际结果会更新读取错误，连接及配置诊断仍可报告。状态检测、未读和任务重启不清错。重新激活相同上下文复用原记录，真正发布新配置时沿用已有身份隔离。未新增数据库、协议字段或开关。

## 无库命令与结果

既有 Python 3.12，无库入口在加载测试前禁止 SQLite 连接。主回归 87 项通过（14.791 秒），补充白名单 76 项通过（21.891 秒），共 163 项。覆盖跨 PUBACK、拆分未读尾点、预算、失时、重启与回滚中断槽、原批重试及七天边界。X2 固定时钟 8 批归一随机 messageId 后字节一致，原始 JSONL 的 SHA-256 仍为 `8D565FBFE3310FEF158A8022DDC5A883E6FC01AAB6368E25C1A0C753ABA98A3C`。

```powershell
.\.venv\Scripts\python.exe -B -c "import tools.run_startup_regression as r; r.MODULES += ('test_gateway_a3','test_gateway_a3_review','test_gateway_a3_rollback'); raise SystemExit(r.main())"
$cases = (Get-Content doc/verification/2026-12-29-gateway-v1-x1.md | Where-Object { $_ -match "^    'test_" } | ForEach-Object {$_.Trim().Trim("'")})
if ($cases.Count -ne 22) {throw 'case count'}
$cases += 'test_phase1_outbox.MemoryOwnershipTests','test_phase1_accounting.AccountingTests.test_source_repeat_only_adjacent_physical_original_utc_and_survives_buffer_reload','test_phase1_accounting.AccountingTests.test_filter_time_invalid_and_capacity_are_different_facts','test_phase1_events.SelectionVectors.test_no_new_result_means_no_synthetic_cyclic_repeat','test_phase1_events.SelectionVectors.test_same_process_reload_preserves_committed_baseline_and_grid'
.\.venv\Scripts\python.exe -B -c "import sys, tools.run_startup_regression as r; r.MODULES = tuple(sys.argv[1:]); raise SystemExit(r.main())" @cases
.\.venv\Scripts\python.exe -B -c "from pathlib import Path; from hashlib import sha256; files=sorted([*Path('src/plcnext_iot').rglob('*.py'), *Path('tests').glob('test_*.py'), Path('tools/run_startup_regression.py'), Path('contracts/v1/protocol.schema.json'), Path('tests/fixtures/gateway-a3-v1.jsonl')],key=lambda p:p.as_posix()); manifest=''.join(sha256(p.read_bytes().replace(b'\r\n',b'\n')).hexdigest()+'  '+p.as_posix()+'\n' for p in files); print(len(files),sha256(manifest.encode()).hexdigest())"
```

本轮没有接入外部 Broker、Hub、现场、运行队列或数据库。保留 v1 STALE 和本地诊断。未验证跨进程或掉电恢复，不能据此关闭 R01/R06 双向接管门槛。
