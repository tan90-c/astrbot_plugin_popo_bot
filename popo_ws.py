"""POPO 长连接客户端：STOMP over WebSocket（aiohttp 实现，无第三方 SDK）。"""

from __future__ import annotations

import asyncio
import random
import uuid
from dataclasses import dataclass, field
from urllib.parse import quote

import aiohttp

from astrbot.api import logger

DEFAULT_MERCURY_URL = "wss://nws.popo.netease.com:11012"
DEFAULT_DESTINATION_PREFIX = "/robots/msg/OpenClaw"
HEARTBEAT_INTERVAL_MS = 10_000


@dataclass
class StompFrame:
    command: str
    headers: dict[str, str] = field(default_factory=dict)
    body: str = ""

    def serialize(self) -> str:
        lines = [self.command]
        for key, value in self.headers.items():
            lines.append(f"{key}:{value}")
        lines.append("")
        # lines 末尾的空字符串只提供一个换行，STOMP 需要 headers 后有空行。
        return "\n".join(lines) + "\n" + (self.body or "") + "\0"


def _parse_frames(buffer: str) -> tuple[list[StompFrame], str]:
    """从缓冲区解析完整 STOMP 帧，返回 (frames, 剩余缓冲)。"""
    frames: list[StompFrame] = []
    while "\0" in buffer:
        raw, buffer = buffer.split("\0", 1)
        raw = raw.strip("\n\r")
        if not raw:
            continue
        lines = raw.split("\n")
        command = ""
        index = 0
        for i, line in enumerate(lines):
            if line.strip():
                command = line.strip().upper()
                index = i + 1
                break
        if not command:
            continue
        headers: dict[str, str] = {}
        body_start = index
        while body_start < len(lines):
            line = lines[body_start]
            if not line.strip():
                body_start += 1
                break
            if ":" in line:
                key, value = line.split(":", 1)
                headers[key.strip()] = value.strip()
            body_start += 1
        body = "\n".join(lines[body_start:])
        frames.append(StompFrame(command=command, headers=headers, body=body))
    return frames, buffer


class PopoWSClient:
    """维护 POPO 长连接、心跳与自动重连。"""

    def __init__(
        self,
        api,
        on_event_body,
        *,
        mercury_url: str = DEFAULT_MERCURY_URL,
        destination_prefix: str = DEFAULT_DESTINATION_PREFIX,
    ) -> None:
        self._api = api
        self._on_event_body = on_event_body
        self._mercury_url = mercury_url.rstrip("/")
        self._destination_prefix = destination_prefix.rstrip("/")
        self._stop = asyncio.Event()
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._heartbeat_task: asyncio.Task | None = None
        self._robot_uid = ""
        self._retry = 0

    def stop(self) -> None:
        self._stop.set()
        if self._ws is not None and not self._ws.closed:
            asyncio.create_task(self._ws.close())

    async def run(self) -> None:
        while not self._stop.is_set():
            started = asyncio.get_running_loop().time()
            try:
                await self._connect_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("[POPO-WS] 连接异常: %s", exc)
            if self._stop.is_set():
                break
            # 连接稳定运行过一段时间则重置退避
            if asyncio.get_running_loop().time() - started > 300:
                self._retry = 0
            self._retry += 1
            delay = min(1000 * (2 ** self._retry), 60_000)
            delay = int(delay * (0.8 + random.random() * 0.4)) / 1000
            logger.info("[POPO-WS] %s 秒后重连（第 %s 次）", delay, self._retry)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass
        logger.info("[POPO-WS] 长连接已停止")

    async def _connect_once(self) -> None:
        once_token, robot_uid = await self._api.get_once_token()
        self._robot_uid = robot_uid
        url = (
            f"{self._mercury_url}/stomp"
            f"?auth_type=ROBOT_ONCE_TOKEN"
            f"&auth_token={quote(once_token, safe='')}"
            f"&app_id=popo"
        )
        logger.info("[POPO-WS] 正在连接 nws.popo.netease.com（robotUid=%s）", robot_uid)
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=None)
        ) as session:
            async with session.ws_connect(
                url, heartbeat=None, max_msg_size=0, autoping=True
            ) as ws:
                self._ws = ws
                self._retry = 0
                await ws.send_str(
                    StompFrame(
                        "CONNECT",
                        {
                            "accept-version": "1.0,1.1,1.2",
                            "host": "mercury",
                            "heart-beat": f"{HEARTBEAT_INTERVAL_MS},{HEARTBEAT_INTERVAL_MS}",
                        },
                    ).serialize()
                )
                buffer = ""
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        buffer += msg.data
                    elif msg.type == aiohttp.WSMsgType.BINARY:
                        buffer += msg.data.decode("utf-8", errors="replace")
                    elif msg.type in (
                        aiohttp.WSMsgType.CLOSE,
                        aiohttp.WSMsgType.CLOSED,
                        aiohttp.WSMsgType.ERROR,
                    ):
                        break
                    else:
                        continue
                    frames, buffer = _parse_frames(buffer)
                    if frames:
                        logger.debug(
                            "[POPO-WS] 收到帧: %s",
                            [(f.command, f.headers) for f in frames],
                        )
                    for frame in frames:
                        await self._handle_frame(ws, frame)
                self._ws = None
                logger.info("[POPO-WS] 连接已关闭")

    async def _handle_frame(
        self, ws: aiohttp.ClientWebSocketResponse, frame: StompFrame
    ) -> None:
        if frame.command == "CONNECTED":
            version = frame.headers.get("version", "unknown")
            logger.info("[POPO-WS] STOMP 已连接（version=%s）", version)
            destination = f"{self._destination_prefix}/{self._robot_uid}"
            await ws.send_str(
                StompFrame(
                    "SUBSCRIBE",
                    {
                        "id": f"sub-{uuid.uuid4().hex[:8]}",
                        "destination": destination,
                        "ack": "auto",
                    },
                ).serialize()
            )
            logger.info("[POPO-WS] 已订阅 %s", destination)
            self._start_heartbeat(ws)
        elif frame.command == "MESSAGE":
            if frame.body:
                asyncio.create_task(self._on_event_body(frame.body))
        elif frame.command == "ERROR":
            logger.error(
                "[POPO-WS] STOMP ERROR: %s %s",
                frame.headers.get("message", ""),
                frame.body[:300],
            )
            await ws.close()
        else:
            logger.debug("[POPO-WS] 收到 STOMP 帧: %s", frame.command)

    def _start_heartbeat(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        self._stop_heartbeat()

        async def heartbeat() -> None:
            try:
                while not ws.closed and not self._stop.is_set():
                    await asyncio.sleep(HEARTBEAT_INTERVAL_MS / 1000)
                    if ws.closed:
                        break
                    await ws.send_str(
                        StompFrame("SEND", {"destination": "/heart-beat"}).serialize()
                    )
                    await ws.send_str("\n")
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                logger.debug("[POPO-WS] 心跳发送失败: %s", exc)

        self._heartbeat_task = asyncio.create_task(heartbeat())

    def _stop_heartbeat(self) -> None:
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            self._heartbeat_task = None