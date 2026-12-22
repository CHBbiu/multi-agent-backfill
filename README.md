# 多 agent 自动回补

数据采集看板、AI Link 源码、Tailscale 接入配置和来源机部署脚本维护在本项目。看板沿用任务库中的回补队列。会话状态保存在 dashboard/runtime/agent-checks.sqlite3。

## 本机运行

现有看板地址为 http://127.0.0.1:8765/ 和 http://127.0.0.1:8766/。8766 由 Windows 任务计划程序中的 RPA-Data-Availability-Dashboard-8766 启动。需要手动启动 8765 时，从项目根目录运行：

~~~powershell
.\dashboard\start.ps1 -Port 8765
~~~

重建 Python 环境时使用 Python 3.13 和原看板的依赖版本：

~~~powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r .\dashboard\requirements-local.txt
~~~

## 代码与配置

- dashboard 保存看板、回补队列、执行状态与原表验收逻辑。dashboard/deploy 保存来源机接单部署脚本，包括 I 机与 H 机 DeepSeek Harness。
- ai-link/source 是现有 AI Link 版本 0.1.0 的源码快照，原提交 9e3c372。ai-link/host 保存本机已安装的中继、HTTPS、用户态 Tailscale 和 win-b 配对启动脚本的副本。这些脚本随原安装目录和运行目录使用。
- .codex/config.toml 保存 AI Link MCP 配置。项目内的看板优先读此文件。MCP 客户端使用项目 Python 和项目内 AI Link 源码。复制项目到其他目录时，更新文件中的 command 和 PYTHONPATH。
- config/local 保存本机 Task DB 环境、AI Link 执行器与配对配置、Caddy 配置、用户态 Tailscale 参数以及计划任务快照。目录权限限于当前 Windows 账户和 SYSTEM，并由 Git 忽略。MCP 配置沿用本机原有 token 文件与证书路径。Tailscale 沿用本机已登录的设备身份与私钥目录。
- tools/rpa-c-setup 保存已有的 C 机安装脚本及部署包。其他来源机的看板接单部署包在 dashboard/runtime。曾用于批量部署的 AI Link 安装包和 K 机安装包位于 config/local/deployment-archives。来源机部署与验证说明见 dashboard/README.md。

本机验证可通过项目配置读取 AI Link 节点列表。已接入 Tailscale AI Link 的来源机包括 C、D、H、I 和 K，H 机同时提供 DeepSeek 节点。UU 回落地址与用户态代理参数记录在项目配置中，已有 Windows 安装和登录状态供现有连接共同使用。
