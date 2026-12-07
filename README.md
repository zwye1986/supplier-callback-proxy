# 年年卡直充回调 Proxy

独立的 Java 21 / Spring Boot 3.5 应用，不依赖卡管或供应链模块，不访问业务库，不持有供应商密钥，不缓存归属、不重放通知。目前只处理年年卡直充；仁跃、华昇通继续直连。

```bash
mvn verify
java -jar target/supplier-callback-proxy-0.1.0-SNAPSHOT.jar
```

必填配置由运行时注入，不带生产默认值。默认仅监听 `127.0.0.1:8080`，供同机受信入口调用。

| 环境变量 | 要求 |
| --- | --- |
| `CARD_SHOP_ORIGIN`、`SUPPLY_HUB_ORIGIN` | 两个不同的内网 HTTPS 源站，只到协议、主机、端口，不含路径、认证、查询或片段。使用 JVM 信任库校验证书和主机名；内网 CA 从受控信任库配置。网络 ACL 仅允许到获准上游，不使用系统代理。 |
| `CARD_SHOP_SZ_CARD_ROUTE_TOKEN`、`SUPPLY_HUB_SZ_CARD_ROUTE_TOKEN` | 分别与两侧 `supplier-callback-route.sz-card.token` 对应；两个不同的值，各 32–512 个非空格可打印 ASCII 字符。由密钥管理注入，勿放入版本控制或命令行。 |
| `LOOKUP_TIMEOUT_MS`、`FORWARD_TIMEOUT_MS` | 正整数毫秒。第一个是并行双查共享截止，第二个单独覆盖完整业务 ACK。按实测确认二者及回程余量小于供应商等待上限。 |
| `MAX_INFLIGHT` | 1–256；满载直接 HTTP 503，不等待接纳。按机型、日志量、上游承载和 Nginx 连接／请求速率上限实测设置。 |

## 路由契约

1. 仅接受 `POST /api/szNotifyUrl`，不接受查询串。入口正文上限 1 MiB，保留中台既有上限；卡管原业务入口仍独立执行自身 64 KiB 校验。正文须是 UTF-8 `application/json` 单个对象。`euserOrderNo` 必须是最多 64 字符的字符串；`orderNo` 缺失时不核对，出现则必须是最多 128 字符的非空字符串。两个编号都不允许首尾空白，原值不裁剪、不数值化。拒绝重复字段、尾随 JSON 和不合法的 UTF-8。
2. 并行向两侧 `POST /internal/supplier-callback-routes/resolve`。只认 `200` 的明确决策；仅一侧命中、另一侧明确未命中才发业务 POST。中台命中必须返回合法正 Long 十进制字符串形式的原单 `connectorVersionId`；不会改投当前版本。两端都未中回 404，双中回 409；任一查询不可用或响应不合契约回 502，无业务 POST。
3. 卡管只投 `/api/szNotifyUrl`，中台只投 `/callbacks/suppliers/sz-card/{connectorVersionId}`。发送原字节、原媒体类型和 `trace-id`，不带查询令牌、外来认证、地址或代理头。禁止业务 POST 重试、跟随重定向和切换目标。
4. 完整收到目标响应才回传其状态、媒体类型及 ACK 字节。ACK 上限 64 KiB；HTTP/1.x 响应须有 `Content-Length` 或 chunked 边界（无正文状态除外）。有声明长度时，HTTP/1.x 和 HTTP/2 都要与实收字节数一致。保持 `200 fail`、非 200 和 ACK 内容编码；不回传 `Location` 等与供应商 ACK 无关的头。响应超时、截断或超限时回 502，本次不再发；**这不等于原单业务未提交**。供应商重新投递是全新的双查，由原处理器保证业务幂等。

## 入口与本地验收

- [Nginx 样例](deploy/nginx/sz-card-callback-location.conf.example)仅供评审与局部合并，不可直接替换现网配置。外部绑定 `https://api.kalaiwang.com/api/szNotifyUrl` 不是卡管内网上游。保持同一 vhost 的 TLS、来源限制、安全日志配置和其他原有路由；年年卡 POST 的规范化别名、尾斜杠及路径参数不回旧上游，并核对该防护不被已有通用 location 抢占。诊断路由在该样例公网 vhost 明确拒绝，还须检查其他公网入口和别名。若已有响应 `trace-id` 注入，避免追加为第二个值。样例的超时、并发和故障期间的流量上限不代表生产核定值。
- `mvn verify` 用本地 HTTPS 夹具验证精确路由、错误不投、冻结版本、原请求及 ACK 字节、截断后不重发、下一次入站重新查询，以及结构化日志。它不证明卡管历史商户归属、真实供应商重投行为或生产可切流。
- 应用输出结构化控制台日志，不默认接入共享 ELK。由同机入口生成可信 `trace-id`，Proxy 继承合法单值或生成新的编号，并贯穿入口响应、查询、投递。外呼按 `callId` 配对，ACK 到达不是业务成功。Proxy 不记录订单号、正文、签名或令牌；上线前按现场流量验证日志容量、错误告警和入口限频，不以 ACCESS 日志计算结算量。
- 业务设计和放行门槛见供应链仓 `docs/superpowers/specs/2026-12-03-supplier-callback-fixed-url-proxy-design.md` §4，以及 `docs/superpowers/plans/2026-12-04-sz-card-callback-proxy.md`。年年卡无供应商测试环境，不向生产端点发探针；只查、部署、切流和真实业务各按独立审批执行。
