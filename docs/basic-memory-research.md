# Basic Memory 多机 RPA 共享调研

核实日期为 2026-12-09。结论依据官方文档、GitHub 发布版源码和本项目代码。GitHub 当日标记的最新稳定发布为 v1.1.0（`51036fb`）。这次完成了文档和源码核对，实际 MCP 连接与中文召回效果仍待环境验收。[GitHub v1.1.0 发布说明](https://github.com/basicmachines-co/basic-memory/releases/tag/v1.1.0)

## 选型结论

Basic Memory 适合在多台 RPA 电脑之间共享已经验收的采集故障处理方案。Markdown 笔记是内容源，MCP 提供查找、读取和存档能力。同一套笔记可以由中央派单端或者具备 MCP 客户端的 Agent 访问。建议第一阶段采用 **内网自建一个 Basic Memory 实例，由现有中央派单端检索与写入**。派单时把匹配案例随 AI Link 任务发给来源机，回查原表和台账后才将本次修复发布到知识库。独立运行的 Codex 若需要自助查询，再接入同一知识库的只读入口。[Basic Memory 项目说明](https://github.com/basicmachines-co/basic-memory/tree/v1.1.0#readme) · [AI Link 协议](../ai-link/source/docs/protocol.md) · [看板验收逻辑](../dashboard/agent_backfill.py#L93)

## 中央自建 HTTP MCP 与托管 Team

| 路线 | 已核实的能力 | 对本项目的取舍 |
| --- | --- | --- |
| 内网自建 | 开源服务支持 `stdio`、Streamable HTTP 和 SSE。Streamable HTTP 默认路径 `/mcp`，自 v0.24 起默认绑定 `127.0.0.1`。官方 Docker 镜像默认启用 SSE，使用 Streamable HTTP 时须覆盖镜像启动命令。Markdown 项目目录和配置／本地索引需持久化。官方文档支持本地 SQLite 和 PostgreSQL/pgvector。HTTP 入口本身无身份验证，可用 `--project` 将 MCP 限定到指定项目。 [CLI 参考](https://docs.basicmemory.com/reference/cli-reference#bm-mcp) · [Docker 参考](https://docs.basicmemory.com/reference/docker) · [v1.1.0 Dockerfile](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/Dockerfile) | 适合将运维案例、内部表名和复核记录留在自有环境。仅中央调用时可走回环地址。需要其他电脑直连时，沿用私网接入并在入口提供身份验证、访问控制和 TLS，由中央保管写权限。限制项目仅限定可访问项目，客户端工具白名单用于缩小模型可见工具范围。对需要强制只读的自建 MCP 服务，可用 `BASIC_MEMORY_READ_ONLY=true` 去掉写工具，并注意索引仍可能自行写文件。 [v1.1.0 只读模式说明](https://github.com/basicmachines-co/basic-memory/tree/v1.1.0#read-only-mode) · [本机接入说明](../README.md#L28) |
| Basic Memory Cloud Team | Team workspace 是共享的项目和笔记空间，有成员角色、活动记录和订阅席位。与个人云空间共用 `https://cloud.basicmemory.com/mcp`，可用 `workspace/project` 或项目 ID 定向。官方支持交互客户端用 OAuth，CLI 与自动化用工作区级 Bearer API Key。管理员／所有者可创建命名、可撤销的密钥，可选只读。密钥以创建者身份操作，权限受其角色约束。 [Teams](https://docs.basicmemory.com/teams/about) · [成员角色](https://docs.basicmemory.com/teams/members-and-roles) · [接入团队](https://docs.basicmemory.com/teams/join-a-team) · [API Key](https://docs.basicmemory.com/cloud/api-keys) | 如果公司允许相关知识进入供应商托管空间，Team 可省去自行运行服务和管理成员权限的工作。建议中央使用写密钥，查阅端使用各自的只读密钥，并显式选择团队项目。只读密钥仍可以访问该身份有权查看的工作区内容。 [API Key 权限及归属](https://docs.basicmemory.com/cloud/api-keys#creating-an-api-key) |

## Codex、DeepSeek Harness 与 AI Link

- **Codex 可以直接接入。** Codex 的 Streamable HTTP MCP 配置支持 `url` 和 `bearer_token_env_var`。启用工具后，Codex 可以搜索、读取和调用获准的写工具。来源机使用 `codex exec --json` 启动，AI Link 从 stdin 提供任务。直连时要在实际启动 Codex 的账户和环境中配置端点、密钥与工具范围。 [OpenAI Codex MCP 文档](https://developers.openai.com/codex/mcp) · [Basic Memory Codex 接入指南](https://docs.basicmemory.com/integrations/codex) · [本项目 Codex 后端](../ai-link/source/apb/backends/codex.py#L25)
- **DeepSeek Harness 可以先通过任务正文共享案例。** H 机现有适配器把来源电脑规则与看板请求交给 headless Harness，并设置 `DSH_PERMISSION_MODE=read-only`。仓库中的适配器没有为 Harness 接入 Basic Memory MCP。若以后需要该 Harness 直连，要先核实其实际 profile 是否支持 MCP，或由宿主接入 MCP 客户端，发现并执行工具，再把结果交还模型。DeepSeek API 的函数调用描述模型如何请求工具，实际调用仍由应用程序执行。 [本项目 DeepSeek 后端](../dashboard/deploy/deepseek_ai_link.py#L10) · [DeepSeek Tool Calls](https://api-docs.deepseek.com/zh-cn/guides/tool_calls/) · [MCP 工具协议](https://modelcontextprotocol.io/specification/2025-11-25/server/tools)
- **现有 AI Link 可以承载检索结果。** 本项目记录的 Tailscale 来源机包括 C、D、H、I、K，H 同时提供 DeepSeek 节点。`start_session` 和 `send_message` 都支持传入文本。中央可把最匹配的案例编号、适用条件、处置要点及验证方式放进任务正文。`read_session` 用于等待来源结果，实际回补状态由中央核对原表、来源回执和台账。看板当前已区分证据充分时的 `closed`、待复核的 `review` 以及数据恢复的 `recovered`，可复用这一结果决定是否发布案例。 [本项目接入说明](../README.md#L28) · [AI Link 协议](../ai-link/source/docs/protocol.md) · [原表回查](../dashboard/agent_backfill.py#L93) · [看板完成状态](../dashboard/unknown_dispatch.py#L219)

## 写入、检索与自动化边界

| 操作 | v1.1.0 工具与参数 |
| --- | --- |
| 搜索 | `bm_search` 支持 `mode="text"`、`"semantic"`、`"hybrid"` 以及标题／永久链接搜索。可传 `filters` 查询 Markdown frontmatter，通过 `output_format="json"` 供程序解析。单项目调用明确传 `project`。 [v1.1.0 搜索手册](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/src/basic_memory/man/man3/bm-search%283%29.md) |
| 确认结果 | `bm_read` 按准确路径、永久链接、标题或 ID 读取，可指定章节，JSON 结果带 `checksum`。 [v1.1.0 读取手册](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/src/basic_memory/man/man3/bm-read%283%29.md) |
| 写入与修订 | `bm_write` 可用项目内固定路径 `identifier` 创建 Markdown。文件已存在时默认拒绝覆盖。更新时可用 `bm_edit`，或在确需整体替换时由 `bm_write` 带上从 `bm_read` 取得的 `expected_checksum`，避免其他写入方的修订被覆盖。 [v1.1.0 写入手册](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/src/basic_memory/man/man3/bm-write%283%29.md) · [v1.1.0 编辑手册](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/src/basic_memory/man/man3/bm-edit%283%29.md) |

v0.24 版参考曾使用 `search_notes`、`read_note`、`write_note`。v1.0 发布引入 `bm_*` 接口，接入时应通过实际服务器的 `tools/list` 获取工具和参数定义。自建可固定已验证版本，Cloud 以实际返回的工具定义为准。 [v1.0 发布说明](https://github.com/basicmachines-co/basic-memory/releases/tag/v1.0.0) · [MCP 工具发现](https://modelcontextprotocol.io/specification/2025-11-25/server/tools#listing-tools)

MCP 连接只是提供工具。通用助手是否调用工具，取决于任务指令和宿主配置。需要固定执行时点时，可由派单工作流直接调用。官方 Codex 插件装好并完成配置后，可以通过 `SessionStart` 召回项目摘要，在上下文压缩前后配合检查点。生命周期采集记入本机事件队列，常规归档不会把事件变成团队知识笔记。经业务核验自动保存案例需要项目自己的写入条件，宜放在中央完成验收的分支。 [Basic Memory 助手配置指南](https://docs.basicmemory.com/reference/ai-assistant-guide) · [Harness Capture](https://docs.basicmemory.com/integrations/harness-capture) · [v1.1.0 Codex hooks](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/plugins/codex/hooks/hooks.json)

## 中文和错误码查找

1. **先按平台和精确错误字段查。** 每个案例同时把原始错误码写入正文和 frontmatter 的字符串字段 `error_code`。已知代码时，可用 `bm_search(project="rpa-solutions", filters={"platform": "juguang", "error_code": "E-AUTH_01", "status": "verified"}, output_format="json")`，然后按返回路径 `bm_read`。`E-AUTH_01` 是示例。按字符串写入并做等值过滤，可保留错误码中的标点和前导零。 [v1.1.0 搜索手册](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/src/basic_memory/man/man3/bm-search%283%29.md) · [v1.1.0 元数据匹配说明](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/docs/metadata-search.md)
2. **没有错误码时查中文现象。** v0.24 为中文等无空格文字增加单字和双字索引，老索引升级后需执行 `bm reindex --search` 才能让已有笔记获得这项召回。优先用 `mode="text"` 配合平台过滤检索诸如“登录态过期”等短语。缺少字面命中时，再用 `mode="hybrid"` 搜索近义描述，并读取全文核对平台、采集入口、账户范围与适用版本。源码给出了 SQLite/FTS5 与 PostgreSQL 的全文路径，中文相似表述的语义排序仍需在实际端点用团队样例验收。 [v0.24 索引升级说明](https://docs.basicmemory.com/whats-new/v0-24-upgrade#let-migrations-finish) · [v1.1.0 搜索实现说明](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/docs/semantic-search.md)

## 最小验收范围

用一条脱敏的已验证案例和一条错误码相近的案例测试。每条笔记记录平台、采集任务或表、原始错误码、适用条件、确认根因、处理步骤、验收结果与内部证据引用。中央先用中文和精确错误码分别命中同一案例，通过 AI Link 给一台 Codex 与 H 机 DeepSeek 发送同样的案例摘要，再检查来源回执、原表和台账。用一条未过验收的任务确认不会进入已验证库，重复提交已验收任务时用固定案例路径确认不会增加重复笔记。若采用直连只读入口，再验证读、搜可用，写入被拒绝。 [本项目验收代码](../dashboard/unknown_dispatch.py#L219) · [v1.1.0 写入手册](https://github.com/basicmachines-co/basic-memory/blob/v1.1.0/src/basic_memory/man/man3/bm-write%283%29.md) · [Cloud 只读 API Key](https://docs.basicmemory.com/cloud/api-keys#read-only-keys) · [自建只读模式](https://github.com/basicmachines-co/basic-memory/tree/v1.1.0#read-only-mode)
