"""POPO 平台适配器：长连接 / HTTP 回调，消息转换与发送。"""

from __future__ import annotations

import asyncio
import base64
import copy
import hashlib
import hmac
import json
import re
import time
from collections import OrderedDict
from datetime import datetime
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from astrbot.api import logger
from astrbot.api.event import MessageChain
from astrbot.api.message_components import (
    At,
    AtAll,
    File,
    Image,
    Plain,
    Record,
    Reply,
    Video,
)
from astrbot.api.platform import (
    AstrBotMessage,
    MessageMember,
    MessageType,
    Platform,
    PlatformMetadata,
    register_platform_adapter,
)
from astrbot.core.platform.astr_message_event import MessageSesion
from astrbot.core.utils.astrbot_path import get_astrbot_temp_path

from .popo_api import PopoAPI
from .popo_event import PopoMessageEvent
from .popo_ws import PopoWSClient

DEFAULT_API_BASE = "https://open.popo.netease.com"
DEFAULT_WS_URL = "wss://nws.popo.netease.com:11012"
MAX_TEXT_LENGTH = 2900
IMG_TAG_RE = re.compile(r"\[img\](.*?)\[/img\]", re.IGNORECASE | re.DOTALL)
LEADING_AT_RE = re.compile(r"^@\S+\s+")
SPACE_RE = re.compile(r" ")

POPO_CONFIG_METADATA = {
    "app_key": {
        "description": "App Key",
        "type": "string",
        "hint": "POPO 开发者后台机器人标签页中的 appKey。",
    },
    "app_secret": {
        "description": "App Secret",
        "type": "string",
        "hint": "POPO 开发者后台机器人标签页中的 appSecret。",
        "secret": True,
    },
    "aes_key": {
        "description": "AES Key",
        "type": "string",
        "hint": "32 位回调解密密钥（长连接模式下也用于解密消息体）。",
        "secret": True,
    },
    "connection_mode": {
        "description": "事件订阅方式",
        "type": "string",
        "options": ["long_connection", "webhook"],
        "labels": ["长连接（推荐，无需公网 IP）", "HTTP 回调（需要公网可达地址）"],
        "hint": "长连接模式无需公网 IP；HTTP 回调模式需要 POPO 能访问到本机。",
    },
    "compat_qq_official": {
        "description": "伪装为 QQ 官方机器人",
        "type": "bool",
        "hint": "开启后 POPO 事件会以 QQ 官方机器人平台身份进入 AstrBot，仅适配 QQ 官方的插件也能被触发；插件输出仍由 POPO 发送。仅建议用于兼容 QQ 插件，不作为长期方案。",
    },
    "compat_qq_official_mode": {
        "description": "QQ 官方接入方式",
        "type": "string",
        "options": ["qq_official", "qq_official_webhook"],
        "labels": ["QQ 官方机器人（WebSocket）", "QQ 官方机器人（Webhook）"],
        "hint": "选择插件使用的 QQ 官方平台类型。大多数插件用 qq_official 即可。",
        "condition": {"compat_qq_official": True},
    },
    "robot_id": {
        "description": "机器人 ID",
        "type": "string",
        "hint": "可选。填写开发者后台的机器人 ID 或机器人账号，用于群聊 @ 识别。",
    },
    "ack_sticker": {
        "description": "收到消息时的表情回应",
        "type": "string",
        "options": ["", "ONE", "ING", "THUMBS_UP", "OK", "ROSE", "IDEA"],
        "labels": ["不回应", "ONE", "ING", "强", "OK", "玫瑰", "有了"],
        "hint": "机器人收到消息后先给消息贴一个系统表情，表示已收到。",
    },
    "webhook_host": {
        "description": "回调监听地址",
        "type": "string",
        "hint": "HTTP 回调模式下监听的地址，通常为 0.0.0.0。",
        "condition": {"connection_mode": "webhook"},
    },
    "webhook_port": {
        "description": "回调监听端口",
        "type": "int",
        "hint": "HTTP 回调模式下监听的端口。",
        "condition": {"connection_mode": "webhook"},
    },
    "webhook_path": {
        "description": "回调路径",
        "type": "string",
        "hint": "例如 /popo/callback，需要与开发者后台配置的回调地址一致。",
        "condition": {"connection_mode": "webhook"},
    },
    "webhook_token": {
        "description": "回调签名 Token",
        "type": "string",
        "hint": "开发者后台配置回调地址时填写的 token，用于校验请求签名。",
        "secret": True,
        "condition": {"connection_mode": "webhook"},
    },
    "api_base": {
        "description": "API 地址",
        "type": "string",
        "hint": "一般无需修改，默认 https://open.popo.netease.com。",
        "collapsed": True,
    },
    "ws_url": {
        "description": "长连接地址",
        "type": "string",
        "hint": "一般无需修改，默认 wss://nws.popo.netease.com:11012。",
        "collapsed": True,
    },
}


@register_platform_adapter(
    "popo",
    "网易 POPO 机器人适配器（长连接 / HTTP 回调）",
    default_config_tmpl={
        "id": "popo",
        "type": "popo",
        "enable": True,
        "app_key": "",
        "app_secret": "",
        "aes_key": "",
        "connection_mode": "long_connection",
        "compat_qq_official": False,
        "compat_qq_official_mode": "qq_official",
        "robot_id": "",
        "ack_sticker": "",
        "webhook_host": "0.0.0.0",
        "webhook_port": 6201,
        "webhook_path": "/popo/callback",
        "webhook_token": "",
        "api_base": DEFAULT_API_BASE,
        "ws_url": DEFAULT_WS_URL,
    },
    config_metadata=POPO_CONFIG_METADATA,
    adapter_display_name="POPO 机器人",
    support_streaming_message=False,
)
class PopoPlatformAdapter(Platform):
    def __init__(
        self,
        platform_config: dict,
        platform_settings: dict,
        event_queue: asyncio.Queue,
    ) -> None:
        super().__init__(platform_config, event_queue)
        self.settings = platform_settings

        self.app_key = str(platform_config.get("app_key") or "").strip()
        self.app_secret = str(platform_config.get("app_secret") or "").strip()
        self.aes_key = str(platform_config.get("aes_key") or "").strip()
        self.connection_mode = str(
            platform_config.get("connection_mode") or "long_connection"
        )
        self.compat_qq_official = bool(
            platform_config.get("compat_qq_official", False)
        )
        self.compat_qq_mode = str(
            platform_config.get("compat_qq_official_mode") or "qq_official"
        )
        if self.compat_qq_mode not in ("qq_official", "qq_official_webhook"):
            self.compat_qq_mode = "qq_official"
        self.robot_id = str(platform_config.get("robot_id") or "").strip()
        self.ack_sticker = str(platform_config.get("ack_sticker") or "").strip()
        self.webhook_token = str(platform_config.get("webhook_token") or "").strip()
        self.webhook_host = str(platform_config.get("webhook_host") or "0.0.0.0")
        try:
            self.webhook_port = int(platform_config.get("webhook_port") or 6201)
        except (TypeError, ValueError):
            self.webhook_port = 6201
        self.webhook_path = str(
            platform_config.get("webhook_path") or "/popo/callback"
        )
        if not self.webhook_path.startswith("/"):
            self.webhook_path = "/" + self.webhook_path

        if not self.app_key or not self.app_secret:
            raise ValueError("POPO 适配器需要 app_key 和 app_secret")

        self.api = PopoAPI(
            self.app_key,
            self.app_secret,
            str(platform_config.get("api_base") or DEFAULT_API_BASE),
        )
        self.ws_client = PopoWSClient(
            self.api,
            self._handle_mercury_body,
            mercury_url=str(platform_config.get("ws_url") or DEFAULT_WS_URL),
        )
        self._stop_event = asyncio.Event()
        self._webhook_runner: web.AppRunner | None = None
        self._seen: OrderedDict[str, float] = OrderedDict()
        self._seen_events: OrderedDict[str, float] = OrderedDict()
        self._qq_bot: Any = None

    def meta(self) -> PlatformMetadata:
        return PlatformMetadata(
            name="popo",
            description="网易 POPO 机器人适配器（长连接 / HTTP 回调）",
            id=str(self.config.get("id") or "popo"),
            support_streaming_message=False,
            support_proactive_message=True,
        )

    # ---------------- 生命周期 ----------------

    async def run(self) -> None:
        if self.connection_mode == "webhook":
            await self._run_webhook()
        else:
            await self.ws_client.run()

    async def terminate(self) -> None:
        self.ws_client.stop()
        self._stop_event.set()
        if self._webhook_runner is not None:
            try:
                await self._webhook_runner.cleanup()
            except Exception:
                pass
            self._webhook_runner = None
        await self.api.close()

    # ---------------- 发送 ----------------

    async def send_by_session(
        self,
        session: MessageSesion,
        message_chain: MessageChain,
    ) -> None:
        await self.send_chain(
            session_id=session.session_id,
            message_type=session.message_type,
            message_chain=message_chain,
        )
        await super().send_by_session(session, message_chain)

    async def send_chain(
        self,
        session_id: str,
        message_type: MessageType,
        message_chain: MessageChain,
    ) -> None:
        receiver = str(session_id)
        text_buffer: list[str] = []
        at_uids: list[str] = []
        is_at_all = False
        reply_ids: list[str] = []
        first_text_sent = False

        async def flush_text() -> None:
            nonlocal first_text_sent, at_uids, is_at_all
            content = "".join(text_buffer).strip()
            text_buffer.clear()
            if not content:
                at_uids = []
                is_at_all = False
                return
            chunks = [
                content[i : i + MAX_TEXT_LENGTH]
                for i in range(0, len(content), MAX_TEXT_LENGTH)
            ]
            for index, chunk in enumerate(chunks):
                kwargs: dict[str, Any] = {}
                if index == 0 and at_uids:
                    kwargs["at_uids"] = list(at_uids)
                if index == 0 and is_at_all:
                    kwargs["is_at_all"] = True
                if index == 0 and reply_ids and not first_text_sent:
                    kwargs["reply_msg_ids"] = list(reply_ids)
                try:
                    await self.api.send_text(receiver, chunk, **kwargs)
                    first_text_sent = True
                except Exception as exc:
                    logger.error("[POPO] 发送文本失败: %s", exc)
            at_uids = []
            is_at_all = False

        for segment in message_chain.chain:
            if isinstance(segment, Reply):
                if segment.id:
                    reply_ids.append(str(segment.id))
                continue
            if isinstance(segment, Plain):
                text_buffer.append(segment.text or "")
                continue
            if isinstance(segment, AtAll):
                is_at_all = True
                text_buffer.append("@all ")
                continue
            if isinstance(segment, At):
                at_uid = str(segment.qq)
                if at_uid and at_uid not in at_uids:
                    at_uids.append(at_uid)
                text_buffer.append(f"@{at_uid} ")
                continue

            await flush_text()
            try:
                await self._send_media(receiver, segment)
            except Exception as exc:
                logger.error("[POPO] 发送媒体消息失败: %s", exc)

        await flush_text()

    async def _send_media(self, receiver: str, segment: Any) -> None:
        if isinstance(segment, Image):
            url = segment.url or ""
            file_ref = getattr(segment, "file", "") or ""
            if url.startswith(("http://", "https://")) and (
                not file_ref or file_ref == url
            ):
                await self.api.send_text(receiver, f"[img]{url}[/img]")
                return
            path = await segment.convert_to_file_path()
            file_key = await self.api.upload_file(path)
            await self.api.send_file_key(receiver, "image", file_key)
            return

        if isinstance(segment, Record):
            path = await segment.convert_to_file_path()
            suffix = Path(path).suffix.lstrip(".").lower() or "mp3"
            file_key = await self.api.upload_file(path, suffix)
            await self.api.send_file_key(receiver, "audio", file_key)
            return

        if isinstance(segment, Video):
            path = await segment.convert_to_file_path()
            suffix = Path(path).suffix.lstrip(".").lower() or "mp4"
            file_key = await self.api.upload_file(path, suffix)
            await self.api.send_file_key(receiver, "file", file_key)
            return

        if isinstance(segment, File):
            path = await segment.get_file()
            if not path:
                logger.warning("[POPO] 文件消息无法获取本地路径，已跳过")
                return
            file_key = await self.api.upload_file(path)
            await self.api.send_file_key(receiver, "file", file_key)
            return

    # ---------------- 接收 ----------------

    def create_event(self, message: AstrBotMessage) -> PopoMessageEvent:
        if self.compat_qq_official:
            from .popo_qq_compat import (
                QQCompatBot,
                QQCompatMessageEvent,
                QQCompatRawMessage,
            )

            if self._qq_bot is None:
                self._qq_bot = QQCompatBot(self)
            message.raw_message = QQCompatRawMessage(message)
            meta = copy.copy(self.meta())
            meta.name = self.compat_qq_mode
            event = QQCompatMessageEvent(
                message_str=message.message_str,
                message_obj=message,
                platform_meta=meta,
                session_id=message.session_id,
                adapter=self,
                bot=self._qq_bot,
            )
        else:
            event = PopoMessageEvent(
                message_str=message.message_str,
                message_obj=message,
                platform_meta=self.meta(),
                session_id=message.session_id,
                adapter=self,
            )

        raw = message.raw_message or {}
        is_group_at = (
            raw.get("_popo_group_at")
            if isinstance(raw, dict)
            else getattr(raw, "_popo_group_at", False)
        )
        if is_group_at:
            # POPO 只在机器人被 @ 时才推送群消息，直接标记唤醒。
            event.is_wake = True
            event.is_at_or_wake_command = True
        return event

    async def _handle_mercury_body(self, body: str) -> None:
        try:
            message = json.loads(body)
        except Exception as exc:
            logger.warning("[POPO-WS] 消息体不是 JSON: %s", exc)
            return

        if not isinstance(message, dict):
            return
        message_type = str(message.get("messageType") or "")
        if message_type and message_type.upper() != "ROBOT_EVENT":
            logger.debug("[POPO-WS] 跳过消息类型 %s", message_type)
            return

        message_id = str(message.get("messageId") or "")
        timestamp = int(message.get("timestamp") or 0)
        if timestamp > 0 and time.time() * 1000 - timestamp > 30 * 60 * 1000:
            logger.info("[POPO-WS] 跳过过期消息 %s", message_id)
            return
        if message_id and self._is_duplicate(message_id):
            return

        event = self._extract_event(message.get("data"))
        if not event:
            logger.warning("[POPO-WS] 无法解析事件: %s", message_id)
            return
        try:
            await self._dispatch_event(event)
        except Exception:
            logger.exception("[POPO-WS] 处理消息失败，已忽略: %s", message_id)

    def _is_duplicate(self, message_id: str) -> bool:
        now = time.time()
        if message_id in self._seen:
            return True
        self._seen[message_id] = now
        while len(self._seen) > 500:
            self._seen.popitem(last=False)
        return False

    def _extract_event(self, data: Any) -> dict | None:
        if data is None:
            return None
        try:
            if isinstance(data, str):
                try:
                    parsed = json.loads(data)
                    if isinstance(parsed, dict):
                        return self._extract_from_dict(parsed)
                except Exception:
                    pass
                if self.aes_key:
                    return self._extract_from_dict(
                        json.loads(self._decrypt(data))
                    )
                return None
            if isinstance(data, dict):
                return self._extract_from_dict(data)
        except Exception:
            logger.exception("[POPO] 解析事件失败")
        return None

    def _extract_from_dict(self, data: dict) -> dict | None:
        if "encrypt" in data:
            if not self.aes_key:
                logger.error("[POPO] 收到加密消息但未配置 aes_key")
                return None
            return json.loads(self._decrypt(data["encrypt"]))
        if "eventType" in data:
            return data
        return None

    def _decrypt(self, encrypted: str) -> str:
        if not self.aes_key or len(self.aes_key) < 32:
            raise ValueError("aes_key 必须是 32 位字符串")
        key = self.aes_key[:16].encode("utf-8")
        iv = self.aes_key[16:32].encode("utf-8")
        raw = base64.b64decode(encrypted)
        decryptor = Cipher(algorithms.AES(key), modes.CBC(iv)).decryptor()
        plain = decryptor.update(raw) + decryptor.finalize()
        pad = plain[-1]
        if 0 < pad <= 16:
            plain = plain[:-pad]
        return plain.decode("utf-8")

    async def _dispatch_event(self, event: dict) -> None:
        event_type = str(event.get("eventType") or "")
        data = event.get("eventData") or {}
        if not isinstance(data, dict):
            return

        if event_type in ("IM_P2P_USER_RECALL_MSG", "IM_CHAT_USER_RECALL_AT_MSG"):
            logger.debug("[POPO] 忽略消息撤回事件: %s", data.get("uuid"))
            return
        if event_type not in (
            "IM_P2P_TO_ROBOT_MSG",
            "IM_CHAT_TO_ROBOT_AT_MSG",
            "IM_CHAT_ALL_MSG",
            "IM_MSG_EDIT",
        ):
            logger.debug("[POPO] 忽略事件类型: %s", event_type)
            return

        uuid = str(data.get("uuid") or "")
        if event_type == "IM_MSG_EDIT":
            uuid = f"{uuid}:{data.get('editTime', '')}"
        if uuid:
            if uuid in self._seen_events:
                logger.debug("[POPO] 跳过重复事件: %s", uuid)
                return
            self._seen_events[uuid] = time.time()
            while len(self._seen_events) > 1000:
                self._seen_events.popitem(last=False)

        try:
            abm = await self._convert_message(event_type, data)
        except Exception:
            logger.exception(
                "[POPO] 消息转换失败，已忽略: event=%s uuid=%s",
                event_type,
                data.get("uuid"),
            )
            return
        if abm is None:
            return

        if self.ack_sticker and data.get("uuid") and data.get("sessionId"):
            uuid = str(data["uuid"])
            session_id = str(data["sessionId"])
            asyncio.create_task(
                self._ack(uuid, session_id, self.ack_sticker)
            )

        self.commit_event(self.create_event(abm))

    async def _ack(self, msg_id: str, session_id: str, sticker: str) -> None:
        try:
            await self.api.sticker_reply(msg_id, session_id, sticker)
        except Exception as exc:
            logger.debug("[POPO] 表情回应失败: %s", exc)

    async def _convert_message(
        self, event_type: str, data: dict
    ) -> AstrBotMessage | None:
        abm = AstrBotMessage()
        session_type = self._safe_int(
            data.get("sessionType"), 3 if "CHAT" in event_type else 1
        )
        is_group = session_type == 3 or event_type == "IM_CHAT_TO_ROBOT_AT_MSG"
        sender_id = str(data.get("from") or "")
        if not sender_id:
            return None

        abm.type = MessageType.GROUP_MESSAGE if is_group else MessageType.FRIEND_MESSAGE
        abm.sender = MessageMember(
            user_id=sender_id, nickname=sender_id.split("@")[0] or sender_id
        )
        abm.session_id = str(data.get("sessionId") or sender_id)
        abm.message_id = str(data.get("uuid") or "")
        abm.timestamp = self._parse_time(data.get("addtime"))
        abm.raw_message = {
            **data,
            "_popo_event_type": event_type,
            "_popo_group_at": event_type == "IM_CHAT_TO_ROBOT_AT_MSG"
            or (event_type == "IM_MSG_EDIT" and is_group),
        }

        at_list = [str(item) for item in (data.get("atList") or [])]
        bot_account = self._resolve_bot_account(data, at_list, is_group)
        abm.self_id = bot_account or self.robot_id or "popo"

        if is_group:
            abm.group_id = abm.session_id

        msg_type = self._safe_int(data.get("msgType"), 0)
        notify = str(data.get("notify") or "")
        message: list[Any] = []
        text_parts: list[str] = []

        if msg_type == 171:
            file_info = data.get("fileInfo") or {}
            file_id = str(file_info.get("fileId") or "")
            file_name = str(file_info.get("name") or notify or "file")
            if file_id:
                try:
                    path = await self.api.download_file(
                        file_id, file_name, get_astrbot_temp_path()
                    )
                    message.append(File(name=file_name, file=path))
                    text_parts.append(file_name)
                except Exception as exc:
                    logger.error("[POPO] 下载文件消息失败: %s", exc)
                    message.append(Plain(text=file_name))
                    text_parts.append(file_name)
            else:
                message.append(Plain(text=file_name))
                text_parts.append(file_name)

        elif msg_type == 142:
            video_info = data.get("videoInfo") or {}
            url = str(video_info.get("url") or "")
            file_name = str(video_info.get("fileName") or notify or "video")
            if url:
                message.append(Video(file=url, url=url))
            text_parts.append(file_name)

        elif msg_type == 161:
            merge_title = str(data.get("mergeTitle") or "合并消息")
            lines = [merge_title]
            for item in data.get("mergeList") or []:
                if isinstance(item, dict):
                    lines.append(
                        f"{item.get('from', '')}: {item.get('notify', '')}"
                    )
            merged = "\n".join(lines)
            message.append(Plain(text=merged))
            text_parts.append(merged)

        else:
            if msg_type in (211, 213):
                quotes = []
                if data.get("quoteInfo"):
                    quotes.append(data["quoteInfo"])
                quotes.extend(data.get("quoteInfos") or [])
                for quote in quotes:
                    if not isinstance(quote, dict):
                        continue
                    message.append(
                        Reply(
                            id=str(quote.get("uuid") or ""),
                            sender_id=str(quote.get("from") or ""),
                            sender_nickname=str(quote.get("fromUserName") or ""),
                            message_str=str(quote.get("notify") or ""),
                        )
                    )

            text = notify
            if event_type == "IM_CHAT_TO_ROBOT_AT_MSG":
                text = self._strip_at_prefix(text, len(at_list))

            last = 0
            for match in IMG_TAG_RE.finditer(text):
                plain_part = text[last : match.start()]
                if plain_part:
                    message.append(Plain(text=plain_part))
                    text_parts.append(plain_part)
                image_url = match.group(1).strip()
                if image_url.startswith(("http://", "https://")):
                    message.append(Image(file=image_url, url=image_url))
                last = match.end()
            tail = text[last:]
            if tail:
                message.append(Plain(text=tail))
                text_parts.append(tail)
            if not message and text:
                message.append(Plain(text=text))
                text_parts.append(text)

        if is_group:
            for at_uid in at_list:
                if not at_uid or at_uid == bot_account:
                    continue
                message.append(At(qq=at_uid))

        abm.message = message
        abm.message_str = "".join(text_parts).strip()
        if not abm.message_str:
            abm.message_str = notify.strip()
        return abm

    def _resolve_bot_account(
        self, data: dict, at_list: list[str], is_group: bool
    ) -> str:
        if self.robot_id:
            for item in at_list:
                if item == self.robot_id or item.startswith(f"{self.robot_id}@"):
                    return item
        if not is_group:
            to = str(data.get("to") or "")
            if to.endswith(("@app.robot.popo.com", "@cus.robot.popo.com")):
                return to
        for item in at_list:
            if item.endswith(("@app.robot.popo.com", "@cus.robot.popo.com")):
                return item
        return str(getattr(self.ws_client, "_robot_uid", "") or "")

    @staticmethod
    def _safe_int(value: Any, default: int = 0) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _strip_at_prefix(text: str, at_count: int) -> str:
        """按 atList 数量剥离开头的 @xxx 前缀。"""
        if not at_count or not text.lstrip().startswith("@"):
            return text.strip()
        matches = list(SPACE_RE.finditer(text))
        if len(matches) >= at_count:
            return text[matches[at_count - 1].end() :].strip()
        return LEADING_AT_RE.sub("", text, count=1).strip()

    @staticmethod
    def _parse_time(value: Any) -> int:
        if not value:
            return int(time.time())
        try:
            return int(
                datetime.strptime(str(value), "%Y-%m-%d %H:%M:%S").timestamp()
            )
        except Exception:
            return int(time.time())

    # ---------------- HTTP 回调 ----------------

    async def _run_webhook(self) -> None:
        app = web.Application()
        app.router.add_route("*", self.webhook_path, self._webhook_handler)
        self._webhook_runner = web.AppRunner(app)
        await self._webhook_runner.setup()
        site = web.TCPSite(self._webhook_runner, self.webhook_host, self.webhook_port)
        await site.start()
        logger.info(
            "[POPO] HTTP 回调已启动: http://%s:%s%s",
            self.webhook_host,
            self.webhook_port,
            self.webhook_path,
        )
        await self._stop_event.wait()

    def _verify_signature(self, request: web.Request) -> bool:
        if not self.webhook_token:
            return True
        timestamp = request.query.get("timestamp", "")
        nonce = request.query.get("nonce", "")
        signature = request.query.get("signature", "")
        if not signature:
            return False
        raw = "".join(sorted([self.webhook_token, timestamp, nonce]))
        expected = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        return hmac.compare_digest(expected, signature.lower())

    async def _webhook_handler(self, request: web.Request) -> web.Response:
        if not self._verify_signature(request):
            logger.warning("[POPO] 回调签名校验失败")
            return web.Response(status=403, text="invalid signature")

        if request.method == "GET":
            nonce = request.query.get("nonce", "") or "success"
            return web.Response(text=nonce)

        try:
            payload = await request.json()
        except Exception:
            return web.Response(status=400, text="invalid json")

        if isinstance(payload, dict) and "encrypt" in payload:
            if not self.aes_key:
                logger.error("[POPO] 收到加密回调但未配置 aes_key")
                return web.Response(status=400, text="aes_key missing")
            try:
                payload = json.loads(self._decrypt(payload["encrypt"]))
            except Exception as exc:
                logger.error("[POPO] 回调解密失败: %s", exc)
                return web.Response(status=400, text="decrypt failed")

        if isinstance(payload, dict):
            asyncio.create_task(self._dispatch_event(payload))
        return web.json_response({"success": True})