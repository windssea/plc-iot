# B3 复测 · 合并读取、判龄与浮点死区

2026-12-29，`D:\work\code\PLCnext-iot`，main 基准 `33e48ed070c3f6755103a0ce128b2bc08f844b85`。续接前复算 [前次候选](2026-12-29-gateway-b3-d3.md) 173 文件摘要一致。本次只修改设备详情文字、三份中文手册及离线测试。**修后 174 文件 SHA-256 为 `17adf0cafed04c3b74bd122366a640b2fd8d3cde98bf11d039b260021dfd9351`**，计入新增 Python 测试，复算范围与前次相同。

## 观察和修正

[离线向量](../../tests/test_gateway_b3_limits.py) 走 v1 配置解析、ModbusRunner、plan_reads、ModbusReader，在 PyModbus 客户端替身的 read_holding_registers 处核对地址和数量。每组在首轮完成后停止。地址 0 和 4 为同区域同周期的 16 位点，中间有 3 个空寄存器，跨度为 5。

| 点位 | maxReadRegisters | maxRegisterGap | SDK 请求（起始地址，count） |
| --- | ---: | ---: | --- |
| 地址 0，uint32 ABCD | 1 | 未配置 | (0, 2)，返回两个字 1、2，解码为 65538 |
| 地址 0、4 | 未配置 | 未配置 | (0, 1)、(4, 1) |
| 地址 0、4 | 16 | 2 | (0, 1)、(4, 1) |
| 地址 0、4 | 16 | 3 | (0, 5) |
| 地址 0、4 | 4 | 2 或 3 | 两组均为 (0, 1)、(4, 1) |

- 原界面的“单次读取寄存器上限”未通过两项新断言。现改为“合并读取寄存器上限”，注明单点超过上限仍一次读全。旧配置未指定的限制继续不显示。按运行时、主机小写和端口复用连接，覆盖同端点不同 Unit ID 串行及运行时隔离。
- 旧端单点 GOOD，现场阈值 5000 ms，向诊断函数传入年龄 4999、5000、5001 ms，分别为 ONLINE、OFFLINE、OFFLINE。Hub 按服务端年龄严格大于 T 才因年龄过期，保留来源 STALE。Hub 口径仅核对约定，未联调。
- 两驱动实际解码及 ReportEngine 纯变化筛选。比例 1、偏移 0、死区 1 的 7→8→7 仅选 [7]。比例 0.1、偏移 0、死区 0.1 的 2→3 选 [0.2, 0.30000000000000004]，浮点差为 0.10000000000000003。模拟 DOM 显示 0.2 和 0.3，悬停保留未格式化值。未改比较算法或精度。

## 回归命令

Python SQLite 连接守卫主组 104 项、补充白名单 76 项、Node 模拟 DOM 27 项均通过，共 207 项。保留原 A3、D3 和 X2 八批样例。未运行自动建库入口、真实数据库、运行队列、外部服务、浏览器或实体 PLC。SDK 替身仅证明传入参数，不能证明实际设备接受跨空洞或两寄存器请求。

```powershell
.\.venv\Scripts\python.exe -B -c "import tools.run_startup_regression as r; r.MODULES += ('test_gateway_a3','test_gateway_a3_review','test_gateway_a3_rollback','test_gateway_b3_d3','test_boot_reload_identity','test_gateway_b3_limits'); raise SystemExit(r.main())"
$cases = (Get-Content doc/verification/2026-12-29-gateway-v1-x1.md | Where-Object { $_ -match "^    'test_" } | ForEach-Object {$_.Trim().Trim("'")})
if ($cases.Count -ne 22) {throw 'case count'}
$cases += 'test_phase1_outbox.MemoryOwnershipTests','test_phase1_accounting.AccountingTests.test_source_repeat_only_adjacent_physical_original_utc_and_survives_buffer_reload','test_phase1_accounting.AccountingTests.test_filter_time_invalid_and_capacity_are_different_facts','test_phase1_events.SelectionVectors.test_no_new_result_means_no_synthetic_cyclic_repeat','test_phase1_events.SelectionVectors.test_same_process_reload_preserves_committed_baseline_and_grid'
.\.venv\Scripts\python.exe -B -c "import sys, tools.run_startup_regression as r; r.MODULES = tuple(sys.argv[1:]); raise SystemExit(r.main())" @cases
node --test tests/web_devices.test.cjs tests/web_live_samples.test.cjs
.\.venv\Scripts\python.exe -B -c "from pathlib import Path;from hashlib import sha256;from subprocess import check_output;paths=sorted(check_output(['git','ls-files','-z','-co','--exclude-standard','--','src','tests','tools','contracts','requirements*','doc/Python-Agent接入操作手册.md','doc/批量采集与运行诊断说明.md','doc/本地初始化与PLCnextApp部署.md']).decode().rstrip('\0').split('\0'));manifest=''.join(sha256(Path(p).read_bytes().replace(b'\r\n',b'\n')).hexdigest()+'  '+p+'\n' for p in paths);print(len(paths),sha256(manifest.encode()).hexdigest())"
```
