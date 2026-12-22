# C 机模型切换

2026 年 12 月 17 日 22:13 起至北京时间 12 月 18 日 00:00，C 机回补、修复和只读核查只走官方 OpenAI。接口异常不转 GLM。跨午夜仍在执行的这批请求也不会在原轮内改用 GLM。临时切换前的版本在同一备份目录的 `c_route.pre-midnight.py`。

此后 C 机的回补、修复和只读核查默认使用 OpenAI 的 `gpt-6.3-astra`。由 C 机接单程序选择模型，主控不再指定某一批的模型。其他电脑和全局 CC Switch 设置不变。

只有 OpenAI 首次推理明确因接口或容量错误退出，完整事件能排除工具调用和业务启动时，才会在同一请求、同一轮内用 `jindong/GLM-5.3-Flash-B` 接手一次。GLM 使用 C 机原 F-codex 配置，只向本次子进程传入接口参数。未取得有效配置时不切换。已有工具调用、业务消息、接单程序重启丢失进程信息、记录损坏、收到停止要求或结果不明时保留原单。等待本身不触发切换。当只读核查使用过工具后发生接口故障，需确认原核查已结束、未启动回补且无生产变更，才可为该次核查单独标记失败会话，交由下一次只读核查使用 GLM。该标记不适用于执行、修复或后续其他核查。AI Link 使用短名称 `GLM-5.3-Flash-B`，在 C 机本地还原为完整模型名。此时接单记录为 `glm_explicit`。

在 C 机 `%USERPROFILE%\.agent-peer-bridge\rpa_C\executor-state\sessions.json` 查看会话的 `c_route`。新顺序的值为 `openai` 或 `glm_after_openai`。切换前的同轮记录在原日志旁，后缀为 `.openai`。旧记录保留原值。

## 验证和回退

- `test_route.py` 离线验证切换条件。`verify_handover.py` 在 C 机的临时目录重放历史首次接口失败记录，只向 GLM 请求测试短句，不执行采集。
- 本次只更新 `%USERPROFILE%\.agent-peer-bridge\rpa_C\source\apb\c_route.py`，新文件 SHA256 为 `7768ed28beea0dac685a575ad79b64d1d0430f0fd058e8b83c3025eb4e115b90`。原文件在同项目的 `backups\oa-first-1217-1917\c_route.before.py`，SHA256 为 `875193cd5b00fd510440ba6a156ebfaf855da789af36ab8b591c8d481bc5ccef`。回退前核实文件匹配、无运行和排队中的会话，停用本次接单进程后只恢复该文件，再启动原计划任务 `RPA-C-AI-Link-Executor`。
