# Basic Memory 双机试点

中央机运行 Basic Memory 1.1.0。Windows 任务计划程序中的 `RPA-Basic-Memory-Pilot` 在派单账户登录后启动服务，服务监听 `127.0.0.1:8781`。试点项目、SQLite 索引与 AI Link 回执保存在项目的 `config/local/basic-memory/` 下。

## 验收

在项目根目录运行以下 PowerShell 命令。

~~~powershell
$pilotPython = '.\config\local\basic-memory\.venv-uv\Scripts\python.exe'
& $pilotPython .\tools\basic-memory-pilot\pilot.py health
& $pilotPython .\tools\basic-memory-pilot\pilot.py both
~~~

`both` 先通过现有 AI Link 让 C 机 Codex 复现并解决 UTF-8 BOM 引起的日期列缺失。中央核对错误表头、修复编码、订单与金额后发布案例。工具随后分别按错误码和中文现象查询 Basic Memory，读取同一条案例，再把正文和不同的 CSV 样本发给 H 机 DeepSeek。H 机应得到订单 `H709` 和合计 `71`，并判定字段名变更为 `order_date` 的样本不适用。

中断后再次运行 `both` 会沿用记录中的 AI Link 请求与会话。C、H 的回执分别在 `config/local/basic-memory/c-solve.json` 和 `h-reuse.json`。如需单独验收某一步，`c` 负责验证与收录，`h` 负责检索和 H 机验收。

试点使用合成 CSV、独立 Basic Memory 项目和独立入口。生产回补的日常派单、原表和台账写入由现有看板流程处理。

## 2026-12-09 实机结果

- C 机 Codex 用 Python 在内存中复现了带 BOM 的 CSV 首列表头问题，验证 `utf-8-sig` 修复后得到订单 `C418` 和合计 `93`。AI Link 会话为 `7968fac5-fc97-4d79-af44-a00cd3059bf5`。
- 中央以错误码 `PILOT_CSV_HEADER_MISSING` 和中文现象“日期列丢失”分别检索，两种查询都唯一命中 `cases/pilot-csv-001.md`。
- H 机 DeepSeek 实际用 PowerShell/.NET 对另一份样本运行了等价的 BOM 修复，得到订单 `H709` 和合计 `71`。它确认缺少 `date` 字段的无 BOM 样本适用条件不同。AI Link 会话为 `184e480b-a839-4162-8742-ec8e140349fa`。
- 复跑通过，沿用原来的两个会话，案例目录只有一条试点笔记。

## 运行检查

若服务停止，先查看任务计划程序状态和 `config/local/basic-memory/service.err.log`。已注册任务可用以下命令启动。

~~~powershell
Start-ScheduledTask -TaskName 'RPA-Basic-Memory-Pilot'
~~~

若中央通过 Tailscale 查询不到 C 机，检查 C 机已有任务 `RPA-Tailscale-C` 是否运行。恢复后用 AI Link 确认 `rpa_C` 在线，再继续使用原试点回执。
