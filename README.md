# astrbot_plugin_popo_bot

AstrBot 的网易 POPO 机器人平台适配器。无需修改 AstrBot 核心，以插件方式注册 `popo` 平台。

## 功能

- 长连接（WebSocket / STOMP）接收事件，无需公网 IP，适合本地和内网部署
- HTTP 回调接收事件，支持签名校验与 AES 解密，适合有公网地址的部署
- 私聊、群聊 @机器人、消息编辑
- 文本、图片、语音、视频、文件、引用消息、合并消息
- 文本 / 富文本 @ / 图片 / 语音 / 文件发送
- 表情回应（收到消息先贴表情）
- 主动消息 `send_by_session`
- QQ 官方机器人兼容模式（实验，见下文）

不依赖 POPO 官方 `popo-oapi-sdk`，只使用 AstrBot 已有的 `aiohttp` 与 `cryptography`。

## 安装

### WebUI 上传

1. 打开 AstrBot WebUI → 插件 → 安装插件 → 从文件安装。
2. 选择包含 `metadata.yaml` 的插件压缩包。
3. 安装完成后重启 AstrBot。

### 手动复制

把本仓库放到 AstrBot 的插件目录，并确保文件夹名为 `astrbot_plugin_popo_bot`：

```
<AstrBot目录>/data/plugins/astrbot_plugin_popo_bot
```

然后重启 AstrBot。

## 配置 POPO 机器人

1. 在 POPO 开发者后台创建应用机器人，获取 `appKey`、`appSecret`，配置 32 位 `aesKey`。
2. 申请消息订阅权限：
   - `IM_P2P_TO_ROBOT_MSG`（私聊消息）
   - `IM_CHAT_TO_ROBOT_AT_MSG`（群聊 @机器人）
   - 需要撤回事件时再申请 `IM_P2P_USER_RECALL_MSG` / `IM_CHAT_USER_RECALL_AT_MSG`
3. 在 AstrBot WebUI「平台与消息」新增「POPO 机器人」，填写 `appKey`、`appSecret`、`aesKey`。
4. 事件订阅方式建议选 `long_connection`。

### 长连接模式（推荐）

1. 在 AstrBot 中选择 `long_connection`。
2. 在 POPO 开发者后台进入「事件与回调 → 事件配置」。
3. 编辑订阅方式，选择「使用长连接接收事件」并保存。
4. 保存时必须保证 AstrBot 已启动并成功连上 POPO。

### HTTP 回调模式

在 AstrBot 中选择 `webhook`，配置监听地址、端口、路径和签名 Token，例如：

- 监听：`0.0.0.0:6201`
- 路径：`/popo/callback`
- 公网地址：`https://your-domain.com/popo/callback`

在开发者后台把回调地址填成上面的公网地址，Token 与 AstrBot 中填写的一致。POPO 保存配置时会发 GET 请求校验地址，插件会自动返回 nonce。

## QQ 官方机器人兼容模式（实验）

在平台配置中开启 `compat_qq_official` 后，POPO 事件会以 QQ 官方机器人平台身份进入 AstrBot：

- `event.get_platform_name()` 返回 `qq_official` 或 `qq_official_webhook`。
- 使用 `filter.platform_adapter_type(PlatformAdapterType.QQOFFICIAL)` 的插件会被触发。
- 插件通过 `event.send()` 或返回消息结果产生的输出，仍由 POPO 适配器发送。
- 常见直接调用 `event.bot.api.post_group_message(...)` / `post_c2c_message(...)` 的发送也会被转发到 POPO。
- `event.message_obj.raw_message` 会提供 `id`、`content`、`group_openid`、`author.user_openid` 等 QQ 风格字段。

限制：

- 不是完整的 QQ SDK 模拟；严格 `isinstance` 检查 botpy 原始消息类型、或直接调用 QQ SDK 私有 HTTP API 的插件可能不兼容。
- 开启后 `event.get_platform_name()` 不再返回 `popo`，仅适配 POPO 的插件将不会匹配。
- 建议只作为兼容 QQ 插件的过渡方案，长期仍使用原生 POPO 插件。

## 环境要求

- AstrBot >= 4.30.3
- Python >= 3.12

## 说明

- 群聊只有机器人被 @ 时 POPO 才会推送消息。
- 文件上传限制 20MB。
- 收到消息时可配置 `ack_sticker` 贴一个系统表情（如 `ONE`、`ING`、`THUMBS_UP`）。
- `robot_id` 可选，填写开发者后台的机器人 ID 或机器人账号（如 `xxxx@app.robot.popo.com`），用于多机器人场景下精确识别自己。

## 已验证

- accessToken / onceToken 获取
- WebSocket 101 与 STOMP `CONNECTED → SUBSCRIBE → RECEIPT`
- 发送接口请求格式
- 私聊、群 @、图片解析、@ 发送
- HTTP 回调签名校验与 AES 解密
- QQ 兼容模式下平台名、QQ 风格 raw_message 与输出转发