"""DEPRECATED: QQ 官方机器人兼容层（0.0.3 起不再加载）。

该模块仅作为历史参考保留，插件适配器已不再导入它。

把 POPO 事件包装成 QQ 官方机器人事件，使仅适配 QQ 官方的 AstrBot 插件也能
按 `PlatformAdapterType.QQOFFICIAL` 匹配；插件产生的输出仍然由 POPO 适配器发送。

这不是 100% 的 QQ SDK 模拟：
- 使用平台过滤器、event.send()/返回消息结果的插件可以正常工作。
- 直接调用 QQ SDK 私有 API、或严格要求 botpy 原始消息类型的插件可能不兼容。
"""

from __future__ import annotations

from typing import Any

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, MessageChain

try:
    from astrbot.core.platform.sources.qqofficial.qqofficial_message_event import (
        QQOfficialMessageEvent as _QQOfficialMessageEvent,
    )

    _QQ_EVENT_AVAILABLE = True
except Exception:  # botpy 未安装或 QQ 适配器不可用
    _QQOfficialMessageEvent = AstrMessageEvent  # type: ignore[misc,assignment]
    _QQ_EVENT_AVAILABLE = False


class QQCompatAuthor:
    def __init__(self, user_id: str, nickname: str) -> None:
        self.id = user_id
        self.user_openid = user_id
        self.member_openid = user_id
        self.union_openid = user_id
        self.username = nickname
        self.member_nickname = nickname
        self.avatar = ""


class QQCompatRawMessage:
    """鸭子类型的 QQ 官方消息对象，尽量覆盖插件常用字段。"""

    def __init__(self, abm: Any) -> None:
        raw = abm.raw_message if isinstance(abm.raw_message, dict) else {}
        self.raw_data = raw
        self.id = str(abm.message_id or "")
        self.content = str(abm.message_str or "")
        self.group_openid = str(abm.group_id or "") or None
        self.channel_id = str(abm.group_id or "") or None
        self.guild_id = None
        self.author = QQCompatAuthor(
            str(getattr(abm.sender, "user_id", "") or ""),
            str(getattr(abm.sender, "nickname", "") or ""),
        )
        self.member = self.author
        self.timestamp = str(abm.timestamp or "")
        self.message_scene = {"ext": [f"msg_idx={self.id}"]}
        self._popo_event_type = raw.get("_popo_event_type")
        self._popo_group_at = raw.get("_popo_group_at", False)

    def get(self, key: str, default: Any = None) -> Any:
        return self.raw_data.get(key, default)

    def __getitem__(self, key: str) -> Any:
        return self.raw_data[key]

    def __contains__(self, key: str) -> bool:
        return key in self.raw_data

    def to_dict(self) -> dict:
        return dict(self.raw_data)


def _markdown_text(markdown: Any) -> str:
    if not markdown:
        return ""
    if isinstance(markdown, str):
        return markdown
    if isinstance(markdown, dict):
        return str(markdown.get("content") or "")
    return str(getattr(markdown, "content", "") or "")


class _QQCompatHTTP:
    async def request(self, *args: Any, **kwargs: Any) -> None:
        # 无法把任意 QQ HTTP 请求翻译为 POPO，直接返回 None，避免插件崩溃。
        return None


class QQCompatAPI:
    """把 QQ 官方机器人常用发送 API 转到 POPO。"""

    def __init__(self, adapter: Any) -> None:
        self.adapter = adapter
        self._http = _QQCompatHTTP()

    async def _send(
        self,
        receiver: str | None,
        content: str | None,
        markdown: Any,
    ) -> dict:
        text = (content or _markdown_text(markdown)).strip()
        if not receiver or not text:
            return {}
        try:
            ret = await self.adapter.api.send_text(str(receiver), text)
        except Exception:
            logger.exception("[POPO-QQ兼容] 发送消息失败")
            return {}
        msg_info = (ret.get("data") or {}).get("msgInfo") or {}
        return {"id": msg_info.get(str(receiver), "")}

    async def post_group_message(
        self,
        group_openid: str | None = None,
        content: str | None = None,
        markdown: Any = None,
        **kwargs: Any,
    ) -> dict:
        return await self._send(group_openid, content, markdown)

    async def post_c2c_message(
        self,
        openid: str | None = None,
        content: str | None = None,
        markdown: Any = None,
        **kwargs: Any,
    ) -> dict:
        return await self._send(openid, content, markdown)

    async def post_message(
        self,
        channel_id: str | None = None,
        content: str | None = None,
        markdown: Any = None,
        **kwargs: Any,
    ) -> dict:
        return await self._send(channel_id, content, markdown)

    async def post_dms(
        self,
        guild_id: str | None = None,
        content: str | None = None,
        markdown: Any = None,
        **kwargs: Any,
    ) -> dict:
        return await self._send(guild_id, content, markdown)


class QQCompatBot:
    def __init__(self, adapter: Any) -> None:
        self.api = QQCompatAPI(adapter)


class QQCompatMessageEvent(_QQOfficialMessageEvent):  # type: ignore[misc]
    """QQ 官方事件子类：isinstance 检查可通过，发送走 POPO。"""

    def __init__(
        self,
        message_str: str,
        message_obj: Any,
        platform_meta: Any,
        session_id: str,
        adapter: Any,
        bot: QQCompatBot,
    ) -> None:
        # 有意跳过 QQOfficialMessageEvent.__init__（它需要真实 botpy Client）。
        AstrMessageEvent.__init__(
            self, message_str, message_obj, platform_meta, session_id
        )
        self.adapter = adapter
        self.bot = bot
        self.send_buffer = None

    async def send(self, message: MessageChain) -> None:
        await self.adapter.send_chain(
            session_id=self.session_id,
            message_type=self.get_message_type(),
            message_chain=message,
        )
        await AstrMessageEvent.send(self, message)

    async def send_streaming(self, generator, use_fallback: bool = False):
        buffer = None
        async for chain in generator:
            if buffer is None:
                buffer = chain
            else:
                buffer.chain.extend(chain.chain)
        if buffer is not None:
            buffer.squash_plain()
            await self.send(buffer)
        return await AstrMessageEvent.send_streaming(self, generator, use_fallback)

    async def react(self, emoji: str) -> None:
        if not self.message_obj.message_id:
            return await super().react(emoji)
        sticker = getattr(self.adapter, "ack_sticker", "") or "THUMBS_UP"
        try:
            await self.adapter.api.sticker_reply(
                str(self.message_obj.message_id),
                str(self.session_id),
                sticker,
            )
        except Exception:
            logger.debug("[POPO-QQ兼容] 表情回应失败")

    def get_sender_group_nickname(self) -> str | None:
        return self.get_sender_name() or None

    async def send_typing(self) -> None:
        return None

    async def stop_typing(self) -> None:
        return None
