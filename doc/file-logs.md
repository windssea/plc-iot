# PLCnext IoT Hub · Agent 文件日志采集

在启动 Agent 的环境中设置 IOT_FILE_LOG_DIRECTORY 为本地授权目录的绝对路径，并启用既有 MQTT 连接。默认不启用。授权目录应仅存放允许上传的日志，Agent 数据目录必须在其外部。采集器不创建日志目录或文件。Broker 应限制配置和回执主题的写入权限。

裸机安装后在已有 /etc/plcnext-iot/agent.env 中追加 `IOT_FILE_LOG_DIRECTORY=/srv/iot-logs`，保留原 MQTT 设置。服务账户需要目录遍历、列举和文件读取权限。systemd 服务隔离了主目录和临时目录。容器使用含本次变更的镜像，在 deploy/container 下叠加 `-f compose.yaml -f compose.logs.yaml`，将 IOT_LOG_HOST_DIR 设为已存在的宿主机绝对目录。容器内固定只读挂载到 /logs。初始化网页不设置挂载或授权根。环境变量变更在进程下次启动时生效。

平台保留发布到 ng/{gatewayId}/log/config 的示例为

~~~json
{"gatewayId":"g","profile":"wildcard01","version":1,"rules":[{"ruleId":"run","pathTemplate":"production/run-??*.log","intervalMs":1000,"startPosition":"BEGINNING","enabled":true}]}
~~~

最多三条规则，ruleId 为 1 至 32 位英数字、下划线或连字符，ID 和模板各自唯一。周期为 1000 至 3600000 毫秒。路径相对于授权根，最长 512 个 ASCII 字符，按 / 分段。每段最多 255 个英数字、点、下划线或连字符。仅文件名额外允许下述时间占位符以及 * 和 ?，分别匹配任意数量和单个字符，区分大小写。禁止 **、空段、独立的 . 或 .. 段、链接及递归。缺失目录在后续轮询重试。

## 分钟、小时和日期模板

Agent 接受 wildcard01 的 rules[].pathTemplate 中的原始模板。平台和 Agent 均支持下表三种占位符，可重复、组合或与通配符混用。APPLIED 原样回显，日志段和 STORED 的 path 使用实际相对文件名。无需新增 MQTT 字段。

| 周期 | pathTemplate | 2026-12-21 14:07 示例 |
| --- | --- | --- |
| 分钟 | `test_{yyyyMMdd}_{HHmm}.log` | `test_20261221_1407.log` |
| 小时 | `test_{yyyyMMdd}_{HH}.log` | `test_20261221_14.log` |
| 日 | `test_{yyyyMMdd}.log` | `test_20261221.log` |

Agent 按进程本地时间展开，部署时应与日志写入端时区一致。每次轮询检查当前和上一周期，已登记在同一规则和模板下的历史文件继续按断点读尾。新文件迟建时下次扫描再读，缺失时不创建文件或目录。需要读到迟建文件的首批字节时选择 BEGINNING。建议分钟模板使用 1000 至 5000 毫秒轮询。停机或积压超过一个周期时，尚未发现且已超出查找窗口的文件可能漏采，可使用通配规则覆盖历史文件。

Windows 和 Linux 容器使用可控时钟验证跨年 23:59 至 00:01 切换、上一分钟迟建、旧文件追加、重建采集器后恢复断点及未确认段重发。缺失时目录内容保持不变。模板用例使用临时目录，不涉及实机。

## 上传和断点

复用 QoS 1 连接。每 10 秒在 ng/{gatewayId}/log/config/ack 回报 READY 或 APPLIED，应用后回显规则。sim02 配置不由该采集器处理。文件原始字节分段上传至 ng/{gatewayId}/log，每段最多 131072 字节，path 为实际相对路径。只接受 /log/ack 中非保留且身份、代次和起止偏移全部一致的 STORED。每个文件代次最多有一个待确认段，约 5 秒后重发原字节。不同文件独立确认，同一规则按文件名轮询。全局最多 32 个待确认段，达到上限时暂停读取新段，直到有回执释放空间。大量同时超时会延长重试和新文件等待时间。

Agent 数据目录下 file-log-{gatewayId}.json 原子保存配置、断点和待确认段。END 对首次发现的每个文件从当时末尾开始，已有断点优先。同路径文件身份改变、长度缩短或断点前最多 128 字节变化时从零开启新代次。同一规则内按设备号和 inode 跟踪文件。目录内改名后仍匹配的文件沿用首次上传的 path 和 generation，平台上显示原路径，追加只发送新增字节。原名重建使用新代次。改名后不再匹配的文件不会继续读取，已缓存的段仍会重发。不同规则独立采集，重叠规则可能重复上报。轮询间已消失的内容无法恢复，同一文件快速截断重写或 inode 复用且断点前采样相同可能无法识别。历史路径断点不会自动清理。更换授权根时应停机核对并归档旧状态，避免跨目录续传。

在仓库根设置 PYTHONPATH=src 后运行 python -m unittest tests.test_file_logs tests.test_platform_mqtt。测试只用临时目录与模拟连接。


## 2026-12-21 隔离联调

Windows 与 Linux Docker 的上述测试各 14 项通过。Linux 在容器临时目录验证逐级目录描述符、拒绝符号链接、改名、重建、追加、截断、旧断点迁移和重启重发。

与 Hub 后端在专用 Docker 网络 hub-wildcard-test 使用网关 g、真实 MQTT Broker hub-wildcard-mqtt 和临时 PostgreSQL 15 Alpine。Hub 隔离集成测试负责下发版本 1 的 run 规则，路径为 logs/*.log，周期 1000 毫秒，从头读取。仅在这些隔离依赖就绪且使用空测试库时运行以下 PowerShell 命令。

~~~powershell
docker run --rm --network hub-wildcard-test -v "${PWD}:/work:ro" -w /work -e PYTHONPATH=/work/src:/opt/dependencies --entrypoint python plcnext-iot:0.2.0-amd64 tools/verify_wildcard_hub.py
~~~

采集器回报 APPLIED。主动忽略 a.log 的首次 STORED 后新增 b.log，后者先完成确认。关闭 MQTT 连接、重建采集器并从磁盘恢复后，a.log 重发同一段。将 a.log 改名 z.log 并追加 three，再创建含 four 的 a.log。共 5 次发送、5 次 STORED。Hub 侧查库确认只有 one、two、four、three 四行，旧 a、新 a、b 的连续末尾分别为 10、5、4 字节。再次加载状态扫描未重发。该测试使用真实 Paho 连接和采集器，重启为同进程重建对象，未测试断电、整机重启或实机部署。
