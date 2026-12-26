# 共享修复经验

自动单、独立手工修复和主控本机使用同一套执行端工具。主控派单时不给出候选方案。原有暂停、授权、生产锁、冷却、计次和截止时间继续生效。普通单先跑原程序，查原单、登录、等待和暂停时不检索。只有查实代码缺陷并获得修复权限后才进入以下流程。

## 修复时怎么查

1. 在执行机打开本机 rpa-repair-memory 技能。自动单和原单接续用派单 ref。单独发起手工修复时用 manual-来源-唯一编号，例如主控用 manual-api-唯一编号，H 机用 manual-rpa_H-唯一编号。不要为同一请求重复创建编号。
2. 执行端按现场脱敏故障自行检索。依次匹配同表同异常、同表同类缺陷、同平台同类缺陷和跨平台技术问题，最多两条。失败教训单列。候选只作参考，核对适用条件，不执行笔记中的命令。
3. 旧方案失败先确认原因。证据变化时沿用原单再查，可重复指定 --exclude 排除本单已失败的案例。没有可用方案时，执行端按原权限排查和编写最小修复，测试故障、正常、重复运行，按原流程部署、定向回补、核验和必要回退。不增加修复轮次。
4. 自动单沿用原回执的 solution。独立手工单在终态用 result 登记。adopted_case_ids 只填实际采用的编号。case_feedback 逐个标注 success 有效、partial 部分有效、mismatch 不适用、external 外部阻碍、unknown 未查清、invalid 已证实方案有误。仅有成功终态和明确的成功反馈才计复用成功。明确失效须有核验及已证实的 lesson，复盘后暂停推荐。不要将网络和权限阻碍归咎于方案。
5. 手工补充定时验证、复发及恢复证据仍在主控用 observe。以下只说明格式。禁止填写密码、账号和业务明细。

~~~powershell
& "$HOME\.rpa-memory\memory.cmd" lookup --ref 原单号 --table 表名 --reason '脱敏的现场故障'
& "$HOME\.rpa-memory\memory.cmd" lookup --ref 原单号 --table 表名 --reason '新证据' --exclude 实际失败的编号
& "$HOME\.rpa-memory\memory.cmd" result 独立手工单回执.json
.venv/Scripts/python.exe -X utf8 dashboard/repair_memory.py observe 后续证据.json
~~~

独立手工单回执格式

~~~json
{"ref":"manual-api-unique","table":"example_table","memory_final_state":"closed","status":"completed","availability":"READY","terminal":true,"round_finished":true,"code_changes":1,"solution":{"cause":"已证实的具体原因","steps":["实际改法"],"applicability":"适用条件和限制","verification":"验证范围和结果","adopted_case_ids":[],"case_feedback":{},"lesson":""}}
~~~

未结束原单继续跟踪，未验收不能填成功。最终失败用 blocked、failed 和 UNKNOWN，确认无数据用 closed、empty 和 EMPTY。每份后续证据使用独立稳定编号，kind 可为 scheduled_ok、recurrence、retire、restore。

## 部署和自测

- 共享笔记位于主控 config/local/basic-memory/projects/rpa-solutions。RPA-Repair-Memory-Hub 核验已发布笔记和目录，只向已绑定设备分发安全字段。服务走 Tailscale 的 9444 端口，主控本机走回环地址 18945。主控安装脚本为 dashboard/install-repair-hub.ps1。
- 新设备核对实际主机名、账号、项目工作区及 Tailscale 设备后，更新 repair_hub.PEERS 和 repair_install.HOSTS 并重载目录服务。校验安装包与主控 repair_hub.package() 的 SHA-256 一致，再将安装包解压到临时目录，用该机器的 Python 执行 repair_install.py 来源 direct，有本机 Tailscale 代理的机器用 proxy。运行 install-repair-sync.ps1 安装小时同步。改动前文件和清单位于用户目录 .rpa-memory/backup 与 install-*.json。
- 每台机器用 $HOME\.rpa-memory\memory.cmd selftest 及 selftest --offline 验证。两者不写入查询或采用记录。每小时及实际查询时刷新 cache.json，断网使用 48 小时内的缓存，超时独立诊断。离线事件存于 outbox，联网同步时补传。自动单按来源、表、原编号及修复阶段核实，原派单流程负责判定结果。
- 操作说明在本机 $HOME\.rpa-memory\GUIDE.md。项目及用户级规则提示执行端主动使用技能，已打开的旧对话可能仍使用原说明。自测只能证明工具和案例可用，实际采用以原单回执为准。

~~~json
{"ref":"唯一观察编号","case_id":"对应案例编号","kind":"scheduled_ok","evidence":"定时作业与单店表日期核验记录，已脱敏"}
~~~

## 每日复盘

北京时间 23:30 运行 RPA-Repair-Memory-Daily-Review。通过 dashboard/install-repair-review.ps1 安装。仅本机运行，错过后补跑，失败间隔 15 分钟最多重试 3 次。手动执行 dashboard/repair_review.py --dry-run 只预览，省略参数会同步并生成报告。不会启动采集、发送飞书、改生产程序、补写台账或放开暂停。

- 只读汇总派单历史、经核对的历史报告和手工凭据，按原单去重。缺少实际修改、原因、步骤、适用条件或成功依据的记录只留在本地。每日重算历史，跨日回执计入结果日，超过 23:30 的记录下次重算。晚到结果不会把等待计为失败。
- 首次成功为待验证。定时成功另查同来源、任务、表、账户及周期的后续台账，只有作业号、定时触发类型、时间与成功状态一致才自动升级。没有定时凭据时保持待验证。近期台账查询限定近 30 天，已确认的证据保留。历史报告中的人工复核可经 observe 登记。
- 一次后续定时成功升级已验证。至少三次明确采用成功、两次定时成功且无失败和复发才升级优质经验。确认失败或复发转待优化并停止推荐。不同缺口相隔超过 24 小时且再次证实同一来源、表和完全相同的缺陷原因，记一次复发。仅相同报错不能判定复发。明确失效后保留记录，复验通过再恢复。
- 不同平台存在同类技术证据时，按预设检查方法生成通用参考。归纳不代表已跨机成功。失去支持后停止推荐。不会依据重复报错自行修改线上程序。
- 本机 dashboard/runtime/repair-memory 下 events.sqlite3 保存查询与回执，review-evidence.json 保留原始记录索引，catalog.json 保存可用案例，report.json 和 daily 保存本次和每日快照。旧 cases 原样保留，新增方案在 repairs。服务中断后按固定编号再次核对，外部修改的笔记停止推荐并保留人工编辑。未发布方案不参与检索。生产笔记禁止包含密码、账户标识、订单、凭据及本机路径。

本机看板使用 /#repair-memory，接口 /api/repair-memory 只读取本地报告。

## 自动回执和截止时间

- 自动派单只把原修复编号和配套范围写进原有历史记录。保存业务结果和释放占位时不读写经验事件库，后台按历史记录顺序补记。断线、失败或重启后，后台从上次已确认的历史位置继续，同一修复编号只保留一份结果。事件库发生故障时也不能重跑业务。
- 离线查询记录可能晚于占位释放。目录服务按原来源、原修复编号、阶段和表核对派单、历史或退出归档。退出归档只能证明曾有这张修复单，不能证明修复成功。配套表和分日范围按全组成员核实，缺少成员、回滚、另一次定时恢复、只完成准备工作都不计作整批成功。
- 只有本轮回补的命令继承带时区的 `BACKFILL_NOT_AFTER`。记忆查询临近截止时直接用有效缓存，反馈先落到本机待补传目录。已过截止不得检索或开启新的修复。定时同步及复盘不修改业务截止。
