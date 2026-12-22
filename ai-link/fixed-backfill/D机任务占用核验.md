# D 机的实时任务占用核验

D 机项目的数据库连接由多项程序共用。主控持有任务库读取权限，D 机的接收程序只能核实自己的当前派单。此功能不更改 MySQL 账号权限，未向 D 机提供主控数据库连接。

## 允许条件

1. D 机仍按原路径查询。仅原任务占用表的查询明确返回 MySQL 1142，且原账号、实例和执行协议均一致时，使用主控的实时核验。缺预留、重叠预留、网络错误或未确认结果不得发起采集。
2. 请求只发送本次编号、范围摘要、实例指纹和随机数。D 机经 Tailscale 用户态代理 `127.0.0.1:18834` 建立 CONNECT 隧道，使用系统信任的证书，验证主控域名。主控通过本机 Tailscale Serve 的 PROXY v1 来源地址与已登记 D 机地址和私网名称核对，不读取客户端自报的转发头。服务只绑定本机回环地址，不能将其直接公开到局域网。
3. 主控只读检查派单数据库中的执行请求，核对正式预留、原范围、业务日、账号、表、任务和冲突。确认生产预留仍唯一有效，且派单未结束才返回确认。没有缓存占用结果。不接受可执行命令或 SQL，不返回其他任务记录。
4. D 机校验应答绑定本次请求，继续原有台账时间、任务锁、定时资源、正式回执和业务表检查。任一步未通过都保留冲突保护。

## 运行与撤回

主控使用当前 Windows 用户的计划任务 `RPA-D-Live-Occupancy`，启动 `dashboard/d_occupancy.py`。应用只监听 `127.0.0.1:18943`，Tailscale Serve 在私网 9443 端口终止 TLS 并附加 PROXY v1。该端口仅供这一项服务使用。应用日志保存在 `dashboard/runtime/unknown-watch/d-occupancy.log`。正常核验记录为 200，无效或过期单号应返回 403。200 只代表占用核验通过，不能当作已采集或已入库。

需撤回时，先确认 D 机没有未结束的固定任务或待发布的回执。由接收器维护身份核对现用版本，恢复本次备份的单个 `d_catalog.py`。确认私网 9443 仍专用于此服务后，仅撤销这一条转发，再停用本次计划任务。其他 Tailscale 服务和生产锁保持原样。

恢复到授权前的版本时需核对两次部署。第二次仅接入正式代理。最初的接收端文件摘要为 `369c32bc871f74407d343fe101e2df4f7a4ad074671378a8f67920a5a4bb0cda`，接入代理后为 `c9f471e8510cc9c4f5d367408bf2828c9f943f496420ab23ce79521452e73b2b`。此后如有其他改动，不得用旧文件直接覆盖。

```powershell
tailscale serve status --json
tailscale serve --tls-terminated-tcp=9443 off
Disable-ScheduledTask -TaskName 'RPA-D-Live-Occupancy'
Stop-ScheduledTask -TaskName 'RPA-D-Live-Occupancy'
```

本地隔离测试使用 `.venv/Scripts/python.exe -B -X utf8 dashboard/test_d_occupancy_server.py`，D 端使用 `ai-link/fixed-backfill/d/test_d_occupancy.py`。测试通过后仍需用真实派单核对权限、执行及入库结果。
