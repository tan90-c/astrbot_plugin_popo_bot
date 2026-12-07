"""POPO 开放平台 REST API 客户端（无第三方 SDK 依赖）。"""

from __future__ import annotations

import asyncio
import hashlib
import time
from pathlib import Path
from typing import Any

import aiohttp

from astrbot.api import logger

DEFAULT_BASE_URL = "https://open.popo.netease.com"
TOKEN_EXPIRED_CODES = {40003, 40004, 42001}


class PopoAPIError(Exception):
    """POPO 接口调用失败。"""


class PopoTokenManager:
    """accessToken 获取与缓存。"""

    def __init__(self, app_key: str, app_secret: str, base_url: str) -> None:
        self.app_key = app_key
        self.app_secret = app_secret
        self.base_url = base_url.rstrip("/")
        self._token: str = ""
        self._expires_at: int = 0
        self._lock = asyncio.Lock()

    def _valid(self) -> bool:
        return bool(self._token) and time.time() * 1000 < self._expires_at - 300_000

    async def get(self, session: aiohttp.ClientSession, force: bool = False) -> str:
        if not force and self._valid():
            return self._token
        async with self._lock:
            if not force and self._valid():
                return self._token
            return await self._fetch(session)

    async def _fetch(self, session: aiohttp.ClientSession) -> str:
        url = f"{self.base_url}/open-apis/robots/v1/token"
        payload = {"appKey": self.app_key, "appSecret": self.app_secret}
        async with session.post(url, json=payload) as resp:
            data = await resp.json(content_type=None)
        if resp.status != 200 or data.get("errcode", 0) != 0:
            raise PopoAPIError(
                f"获取 accessToken 失败: HTTP {resp.status} {data.get('errmsg') or data}"
            )
        body = data.get("data") or {}
        token = body.get("accessToken") or ""
        if not token:
            raise PopoAPIError(f"获取 accessToken 失败: 响应缺少 accessToken: {data}")
        self._token = token
        self._expires_at = int(body.get("accessExpiredAt") or 0)
        if self._expires_at <= 0:
            self._expires_at = int(time.time() * 1000) + 24 * 60 * 60 * 1000
        logger.info("[POPO] accessToken 已刷新")
        return token

    def invalidate(self) -> None:
        self._token = ""
        self._expires_at = 0


class PopoAPI:
    """POPO 机器人接口封装。"""

    def __init__(
        self,
        app_key: str,
        app_secret: str,
        base_url: str = DEFAULT_BASE_URL,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.tokens = PopoTokenManager(app_key, app_secret, self.base_url)
        self._session = session
        self._owns_session = session is None

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=60)
            )
            self._owns_session = True
        return self._session

    async def close(self) -> None:
        if self._session is not None and self._owns_session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict | None = None,
        params: dict | None = None,
        retry: bool = True,
    ) -> dict:
        session = await self._get_session()
        token = await self.tokens.get(session)
        url = f"{self.base_url}{path}"
        headers = {"Open-Access-Token": token}
        async with session.request(
            method, url, json=json_body, params=params, headers=headers
        ) as resp:
            status = resp.status
            try:
                data = await resp.json(content_type=None)
            except Exception:
                text = await resp.text()
                raise PopoAPIError(f"POPO {method} {path} 返回非 JSON: {text[:300]}")
        errcode = data.get("errcode", 0)
        if retry and (status == 401 or errcode in TOKEN_EXPIRED_CODES):
            self.tokens.invalidate()
            return await self._request(
                method, path, json_body=json_body, params=params, retry=False
            )
        if status >= 400 or errcode != 0:
            raise PopoAPIError(
                f"POPO {method} {path} 失败: HTTP {status}, "
                f"errcode={errcode}, errmsg={data.get('errmsg')}"
            )
        return data

    # ---------------- 长连接 ----------------

    async def get_once_token(self) -> tuple[str, str]:
        data = await self._request("POST", "/open-apis/robots/v1/im/onceToken/get", json_body={})
        body = data.get("data") or {}
        once_token = body.get("onceToken") or ""
        robot_uid = str(body.get("robotUid") or "")
        if not once_token:
            raise PopoAPIError(f"获取 onceToken 失败: {data}")
        return once_token, robot_uid

    # ---------------- 发送消息 ----------------

    async def send_message(
        self,
        receiver: str,
        msg_type: str,
        message: dict,
        reply_msg_ids: list[str] | None = None,
    ) -> dict:
        payload: dict[str, Any] = {
            "receiver": receiver,
            "msgType": msg_type,
            "message": message,
        }
        if reply_msg_ids:
            payload["replyMsgIds"] = reply_msg_ids
        return await self._request(
            "POST", "/open-apis/robots/v1/im/send-msg", json_body=payload
        )

    async def send_text(
        self,
        receiver: str,
        content: str,
        *,
        at_uids: list[str] | None = None,
        is_at_all: bool = False,
        reply_msg_ids: list[str] | None = None,
    ) -> dict:
        message: dict[str, Any] = {"content": content}
        if at_uids:
            message["atUids"] = at_uids
        if is_at_all:
            message["isAtAll"] = True
        return await self.send_message(receiver, "text", message, reply_msg_ids)

    async def send_rich_text(
        self,
        receiver: str,
        content: list[dict],
        reply_msg_ids: list[str] | None = None,
    ) -> dict:
        return await self.send_message(
            receiver, "rich_text", {"content": content}, reply_msg_ids
        )

    async def send_file_key(self, receiver: str, msg_type: str, file_key: str) -> dict:
        return await self.send_message(receiver, msg_type, {"fileKey": file_key})

    # ---------------- 文件 ----------------

    async def upload_file(self, file_path: str, file_type: str | None = None) -> str:
        """上传文件并返回 fileKey。"""
        path = Path(file_path)
        if not path.is_file():
            raise PopoAPIError(f"文件不存在: {file_path}")
        size = path.stat().st_size
        if size > 20 * 1024 * 1024:
            raise PopoAPIError(f"POPO 文件上限 20MB，当前 {size / 1024 / 1024:.1f}MB")
        raw = await asyncio.to_thread(path.read_bytes)
        md5 = hashlib.md5(raw).hexdigest()
        ftype = (file_type or path.suffix.lstrip(".") or "file").lower()
        data = await self._request(
            "POST",
            "/open-apis/robots/v1/im/file",
            json_body={
                "fileType": ftype,
                "fileName": path.name,
                "fileMd5": md5,
            },
        )
        body = data.get("data") or {}
        file_key = body.get("fileKey") or ""
        upload_url = body.get("uploadUrl") or ""
        if not file_key or not upload_url:
            raise PopoAPIError(f"预注册文件失败: {data}")

        session = await self._get_session()
        token = await self.tokens.get(session)
        form = aiohttp.FormData()
        form.add_field(
            "file",
            raw,
            filename=path.name,
            content_type="application/octet-stream",
        )
        async with session.post(
            upload_url,
            data=form,
            headers={"Open-Access-Token": token},
        ) as resp:
            upload_status = resp.status
            text = await resp.text()
        if upload_status >= 400:
            raise PopoAPIError(f"上传文件失败: HTTP {upload_status} {text[:300]}")
        logger.debug("[POPO] 文件上传完成: %s -> %s", path.name, file_key)
        return file_key

    async def download_file(self, file_id: str, file_name: str, temp_dir: str) -> str:
        data = await self._request(
            "GET", f"/open-apis/robots/v1/im/file/{file_id}/download"
        )
        url = (data.get("data") or {}).get("downloadUrl") or ""
        if not url:
            raise PopoAPIError(f"获取文件下载地址失败: {data}")
        target_dir = Path(temp_dir)
        target_dir.mkdir(parents=True, exist_ok=True)
        safe_name = Path(file_name).name or f"{file_id}.bin"
        target = target_dir / f"popo_{file_id[:8]}_{safe_name}"
        session = await self._get_session()
        async with session.get(url) as resp:
            if resp.status >= 400:
                raise PopoAPIError(f"下载文件失败: HTTP {resp.status}")
            target.write_bytes(await resp.read())
        return str(target)

    # ---------------- 表情回应 ----------------

    async def sticker_reply(
        self,
        msg_id: str,
        session_id: str,
        sticker_id: str,
        op_type: int = 1,
    ) -> dict:
        return await self._request(
            "POST",
            "/open-apis/robots/v1/im/sticker-quick-reply",
            json_body={
                "msgId": msg_id,
                "sessionId": session_id,
                "stickerId": sticker_id,
                "opType": op_type,
            },
        )