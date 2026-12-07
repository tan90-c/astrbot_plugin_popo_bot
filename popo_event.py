"""POPO 消息事件。"""

from __future__ import annotations

from typing import Any

from astrbot.api.event import AstrMessageEvent, MessageChain
from astrbot.core.platform.astr_message_event import MessageSesion


class PopoMessageEvent(AstrMessageEvent):
    def __init__(
        self,
        message_str: str,
        message_obj: Any,
        platform_meta: Any,
        session_id: str,
        adapter: Any = None,
    ) -> None:
        super().__init__(message_str, message_obj, platform_meta, session_id)
        self.adapter = adapter

    async def send(self, message: MessageChain) -> None:
        if self.adapter is not None:
            await self.adapter.send_chain(
                session_id=self.session_id,
                message_type=self.get_message_type(),
                message_chain=message,
            )
        await super().send(message)

    async def send_streaming(self, generator, use_fallback: bool = False):
        # POPO 不支持真流式，缓冲后一次性发送。
        buffer = None
        async for chain in generator:
            if buffer is None:
                buffer = chain
            else:
                buffer.chain.extend(chain.chain)
        if buffer is not None:
            buffer.squash_plain()
            await self.send(buffer)
        return await super().send_streaming(generator, use_fallback)