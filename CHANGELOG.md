# Changelog

## 0.0.2 - 2026-12-08

- 新增 QQ 官方机器人兼容模式（实验）：可将 POPO 事件伪装为 `qq_official` / `qq_official_webhook`，触发仅适配 QQ 官方的插件。
- 插件输出仍由 POPO 发送；兼容常见 `event.bot.api.post_group_message` / `post_c2c_message` 调用。
- 增强未知事件、异常消息的容错，避免未处理异常。

## 0.0.1 - 2026-12-08

- 初始版本。
- 支持 POPO 长连接（WebSocket / STOMP）与 HTTP 回调两种事件订阅方式。
- 支持私聊、群聊 @机器人、消息编辑事件。
- 支持文本、图片、语音、视频、文件、引用消息、合并消息接收。
- 支持文本、@、图片、语音、文件发送。
- 支持表情回应与主动消息。
- 不依赖 POPO 官方 SDK。