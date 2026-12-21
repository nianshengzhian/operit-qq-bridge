#!/usr/bin/env python3
"""QQ (OneBot v11) <-> Operit bridge.

The QQ account layer (LLBot) only transports messages. Operit remains the
brain, so the existing character card and long-term memory are preserved.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import tempfile
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import websockets
from websockets.asyncio.client import connect as ws_connect
from websockets.asyncio.server import serve as ws_serve

LOG = logging.getLogger("operit-qq-bridge")


def env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


def env_float(name: str, default: float) -> float:
    raw = os.getenv(name, "").strip()
    try:
        return float(raw) if raw else default
    except ValueError:
        return default


def parse_id_set(raw: str) -> set[str]:
    return {part.strip() for part in re.split(r"[,\s]+", raw) if part.strip()}


@dataclass
class Config:
    operit_base_url: str = field(default_factory=lambda: os.getenv("OPERIT_BASE_URL", "").rstrip("/"))
    operit_token: str = field(default_factory=lambda: os.getenv("OPERIT_TOKEN", ""))
    operit_chat_id: str = field(default_factory=lambda: os.getenv("OPERIT_CHAT_ID", "").strip())
    operit_timeout: int = field(default_factory=lambda: env_int("OPERIT_TIMEOUT_SECONDS", 180))
    auto_create_chat: bool = field(default_factory=lambda: env_bool("OPERIT_AUTO_CREATE_CHAT", False))
    per_scope_chat: bool = field(default_factory=lambda: env_bool("OPERIT_PER_SCOPE_CHAT", False))
    chat_map_path: Path = field(default_factory=lambda: Path(os.getenv("CHAT_MAP_PATH", "data/chat_map.json")))

    onebot_mode: str = field(default_factory=lambda: os.getenv("ONEBOT_MODE", "reverse").strip().lower())
    onebot_host: str = field(default_factory=lambda: os.getenv("ONEBOT_HOST", "0.0.0.0"))
    onebot_port: int = field(default_factory=lambda: env_int("ONEBOT_PORT", 6199))
    onebot_path: str = field(default_factory=lambda: os.getenv("ONEBOT_PATH", "/onebot/v11/ws"))
    onebot_forward_url: str = field(default_factory=lambda: os.getenv("ONEBOT_FORWARD_URL", "").strip())
    onebot_token: str = field(default_factory=lambda: os.getenv("ONEBOT_TOKEN", ""))

    allowed_qq: set[str] = field(default_factory=lambda: parse_id_set(os.getenv("ALLOWED_QQ", "")))
    allowed_groups: set[str] = field(default_factory=lambda: parse_id_set(os.getenv("ALLOWED_GROUPS", "")))
    group_require_at: bool = field(default_factory=lambda: env_bool("GROUP_REQUIRE_AT", True))
    allow_group_members: bool = field(default_factory=lambda: env_bool("ALLOW_GROUP_MEMBERS", False))
    include_sender_context: bool = field(default_factory=lambda: env_bool("INCLUDE_SENDER_CONTEXT", True))
    max_reply_chars: int = field(default_factory=lambda: env_int("MAX_REPLY_CHARS", 1500))
    rate_limit_seconds: int = field(default_factory=lambda: env_int("RATE_LIMIT_SECONDS", 3))
    error_reply: str = field(default_factory=lambda: os.getenv("ERROR_REPLY", "（Operit 暂时没连上，稍后再试）"))
    enable_stt: bool = field(default_factory=lambda: env_bool("ENABLE_STT", True))
    stt_model: str = field(default_factory=lambda: os.getenv("STT_MODEL", "tiny"))
    tts_voice: str = field(default_factory=lambda: os.getenv("TTS_VOICE", "zh-CN-XiaoxiaoNeural"))
    human_split: bool = field(default_factory=lambda: env_bool("HUMAN_SPLIT", True))
    # Clean prompt: keep the Operit chat record looking like plain QQ
    # messages (no sender prefix / instruction boilerplate in private chat).
    clean_prompt: bool = field(default_factory=lambda: env_bool("CLEAN_PROMPT", True))
    strip_final_punct: bool = field(default_factory=lambda: env_bool("STRIP_FINAL_PUNCT", True))
    # Forward assistant messages that appear in the bound Operit chat
    # without a QQ message first (e.g. a plugin waking the AI up).
    proactive_forward: bool = field(default_factory=lambda: env_bool("PROACTIVE_FORWARD", True))
    proactive_poll_seconds: int = field(default_factory=lambda: env_int("PROACTIVE_POLL_SECONDS", 15))
    proactive_qq: str = field(default_factory=lambda: os.getenv("PROACTIVE_QQ", "").strip())
    # Plugin mode: an Operit ToolPkg plugin polls this API outbound from the
    # phone, replacing the Termux reverse tunnel. Mode toggles at runtime
    # via POST /mode and persists in data/plugin_mode.json.
    plugin_api_port: int = field(default_factory=lambda: env_int("PLUGIN_API_PORT", 6198))
    plugin_api_token: str = field(default_factory=lambda: os.getenv("PLUGIN_API_TOKEN", "").strip())
    # QQ burst batching: collect rapid private messages and deliver them as
    # one prompt after a quiet pause, so she can send several short bubbles
    # and he replies once. QQ_BATCH_ENABLED=false restores instant delivery.
    qq_batch_enabled: bool = field(default_factory=lambda: env_bool("QQ_BATCH_ENABLED", True))
    qq_batch_quiet_seconds: float = field(
        default_factory=lambda: env_float("QQ_BATCH_QUIET_SECONDS", 7.0)
    )

    def validate(self) -> None:
        if not self.operit_base_url:
            raise ValueError("OPERIT_BASE_URL is required, e.g. http://100.x.x.x:8094")
        if not self.operit_token:
            raise ValueError("OPERIT_TOKEN is required")
        if self.onebot_mode not in {"reverse", "forward"}:
            raise ValueError("ONEBOT_MODE must be reverse or forward")
        if self.onebot_mode == "forward" and not self.onebot_forward_url:
            raise ValueError("ONEBOT_FORWARD_URL is required in forward mode")
        if not self.allowed_qq and not self.allowed_groups:
            LOG.warning("ALLOWED_QQ and ALLOWED_GROUPS are empty: all QQ messages will be ignored")


CQ_RE = re.compile(r"\[CQ:([a-zA-Z0-9_]+)(?:,([^\]]*))?\]")
TOOL_XML_RE = re.compile(
    r"<(tool|tool_result|status)\b[^>]*>.*?</\1>|<(tool|tool_result|status)\b[^>]*/>",
    re.IGNORECASE | re.DOTALL,
)


def cq_params(raw: str | None) -> dict[str, str]:
    params: dict[str, str] = {}
    if not raw:
        return params
    for part in raw.split(","):
        if "=" in part:
            key, value = part.split("=", 1)
            params[key] = value
    return params


def segment_placeholder(seg_type: str) -> str:
    return {
        "image": "[图片]",
        "record": "[语音]",
        "video": "[视频]",
        "file": "[文件]",
        "face": "[表情]",
        "reply": "",
        "at": "",
        "poke": "[戳一戳]",
    }.get(seg_type, f"[{seg_type}]")


def extract_message(event: dict[str, Any]) -> tuple[str, bool]:
    """Return (plain text, whether the bot was @-mentioned)."""
    self_id = str(event.get("self_id", ""))
    mentioned = False
    parts: list[str] = []
    message = event.get("message")

    if isinstance(message, list):
        for seg in message:
            if not isinstance(seg, dict):
                continue
            seg_type = str(seg.get("type", ""))
            data = seg.get("data") or {}
            if seg_type == "text":
                parts.append(str(data.get("text", "")))
            elif seg_type == "at":
                if str(data.get("qq", "")) in {self_id, "all"}:
                    mentioned = True
            else:
                placeholder = segment_placeholder(seg_type)
                if placeholder:
                    parts.append(placeholder)
    else:
        raw = str(event.get("raw_message") or message or "")

        def replace_cq(match: re.Match[str]) -> str:
            nonlocal mentioned
            seg_type = match.group(1)
            params = cq_params(match.group(2))
            if seg_type == "at" and params.get("qq") in {self_id, "all"}:
                mentioned = True
                return ""
            return segment_placeholder(seg_type)

        parts.append(CQ_RE.sub(replace_cq, raw))

    text = re.sub(r"[ \t]+", " ", "".join(parts)).strip()
    return text, mentioned


def extract_media(event: dict[str, Any]) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    images: list[dict[str, str]] = []
    records: list[dict[str, str]] = []
    message = event.get("message")
    if isinstance(message, list):
        for seg in message:
            if not isinstance(seg, dict):
                continue
            data = seg.get("data") or {}
            item = {"url": str(data.get("url") or ""), "file": str(data.get("file") or "")}
            if seg.get("type") in {"image", "mface"}:
                images.append(item)
            elif seg.get("type") == "record":
                records.append(item)
    else:
        raw = str(event.get("raw_message") or message or "")
        for match in CQ_RE.finditer(raw):
            params = cq_params(match.group(2))
            item = {"url": params.get("url", ""), "file": params.get("file", "")}
            if match.group(1) in {"image", "mface"}:
                images.append(item)
            elif match.group(1) == "record":
                records.append(item)
    return images, records


VOICE_TRIGGER_RE = re.compile(r"(用语音回(复)?|语音回复|发语音|/voice)", re.IGNORECASE)
MARKDOWN_IMAGE_RE = re.compile(r"!\[[^\]]*\]\((https?://[^)\s]+)\)")


def wants_voice_reply(text: str) -> bool:
    return bool(VOICE_TRIGGER_RE.search(text or ""))


def strip_voice_trigger(text: str) -> str:
    return VOICE_TRIGGER_RE.sub("", text or "").strip(" ，,。") or "你好"


def extract_reply_images(text: str) -> tuple[str, list[str]]:
    urls = MARKDOWN_IMAGE_RE.findall(text or "")
    return MARKDOWN_IMAGE_RE.sub("", text or "").strip(), urls


QQ_FACE_IDS = {
    "微笑": 0, "撇嘴": 1, "色": 2, "发呆": 3, "得意": 4, "流泪": 5,
    "害羞": 6, "闭嘴": 7, "睡": 8, "大哭": 9, "尴尬": 10, "发怒": 11,
    "调皮": 12, "呲牙": 13, "惊讶": 14, "难过": 15, "酷": 16, "冷汗": 17,
    "抓狂": 18, "吐": 19, "偷笑": 20, "可爱": 21, "白眼": 22, "傲慢": 23,
    "饥饿": 24, "困": 25, "惊恐": 26, "流汗": 27, "憨笑": 28, "大兵": 29,
    "奋斗": 30, "咒骂": 31, "疑问": 32, "嘘": 33, "晕": 34, "折磨": 35,
    "衰": 36, "骷髅": 37, "敲打": 38, "再见": 39, "擦汗": 40, "抠鼻": 41,
    "鼓掌": 42, "糗大了": 43, "坏笑": 44, "左哼哼": 45, "右哼哼": 46,
    "哈欠": 47, "鄙视": 48, "委屈": 49, "快哭了": 50, "阴险": 51,
    "亲亲": 52, "吓": 53, "可怜": 54, "菜刀": 55, "西瓜": 56,
    "啤酒": 57, "篮球": 58, "乒乓": 59, "咖啡": 60, "饭": 61,
    "猪头": 62, "玫瑰": 63, "凋谢": 64, "示爱": 65, "爱心": 66,
    "心碎": 67, "蛋糕": 68, "闪电": 69, "炸弹": 70, "刀": 71,
    "足球": 72, "瓢虫": 73, "便便": 74, "月亮": 75, "太阳": 76,
    "礼物": 77, "拥抱": 78, "强": 79, "弱": 80, "握手": 81,
    "胜利": 82, "抱拳": 83, "勾引": 84, "拳头": 85, "差劲": 86,
    "爱你": 87, "NO": 88, "OK": 89, "爱情": 90, "飞吻": 91,
    "跳跳": 92, "发抖": 93, "怄火": 94, "转圈": 95, "磕头": 96,
    "回头": 97, "跳绳": 98, "挥手": 99, "激动": 100, "街舞": 101,
    "献吻": 102, "左太极": 103, "右太极": 104,
}
ACTION_TAG_RE = re.compile(
    r"\[(戳一戳|点赞(?::\d{1,2})?|撤回|引用|骰子|猜拳|表情:[^\]\s]{1,8}|动态:[^\]]{1,200})\]"
)


def extract_qq_actions(text: str) -> tuple[str, list[str]]:
    """Pull QQ action tags like [戳一戳] out of a reply.

    Returns (text without tags, action names in order). The tags stay in
    the Operit record; they are never sent to QQ as text.
    """
    actions = ACTION_TAG_RE.findall(text or "")
    cleaned = ACTION_TAG_RE.sub("", text or "")
    cleaned = re.sub(r"[ \t]+\n", "\n", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    return cleaned, actions


def clean_reply(text: str) -> str:
    text = TOOL_XML_RE.sub("", text or "")
    return text.strip()


def split_reply(text: str, limit: int) -> list[str]:
    if limit <= 0 or len(text) <= limit:
        return [text] if text else []
    chunks: list[str] = []
    rest = text
    while len(rest) > limit:
        cut = rest.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(rest[:cut].strip())
        rest = rest[cut:].strip()
    if rest:
        chunks.append(rest)
    return [chunk for chunk in chunks if chunk]


def split_human_reply(text: str, max_chunks: int = 8) -> list[str]:
    """Split by line breaks: each line/paragraph becomes one QQ bubble."""
    text = (text or "").strip()
    if not text:
        return []
    if "```" in text:
        return [text]
    chunks: list[str] = []
    for line in re.split(r"\n+", text):
        line = line.strip()
        if not line:
            continue
        if len(line) <= 140:
            chunks.append(line)
        else:
            chunks.extend(split_reply(line, 140))
    if len(chunks) > max_chunks:
        chunks = chunks[: max_chunks - 1] + ["\n".join(chunks[max_chunks - 1 :])]
    return chunks


_FINAL_PUNCT_RE = re.compile(r"[。．.!！;；:：、,，…·~～]+(?=[”’」』）)】]*$)")


def strip_final_punctuation(text: str) -> str:
    """Drop sentence-final punctuation for a casual QQ feel.

    Question marks are kept: without them a question can read as a
    statement. Internal punctuation is untouched.
    """
    if "```" in text:
        return text
    lines = []
    for line in text.split("\n"):
        stripped = _FINAL_PUNCT_RE.sub("", line.rstrip())
        lines.append(stripped if stripped.strip() else line)
    return "\n".join(lines)


class ChatMap:
    def __init__(self, path: Path, default_chat_id: str, per_scope: bool):
        self.path = path
        self.default_chat_id = default_chat_id
        self.per_scope = per_scope
        self.data: dict[str, str] = {}
        if path.exists():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    self.data = {str(k): str(v) for k, v in loaded.items()}
            except (OSError, json.JSONDecodeError) as exc:
                LOG.warning("Cannot read chat map %s: %s", path, exc)

    def get(self, scope: str) -> str:
        if self.per_scope:
            return self.data.get(scope, "")
        return self.data.get("default") or self.default_chat_id

    def set(self, scope: str, chat_id: str) -> None:
        key = scope if self.per_scope else "default"
        self.data[key] = chat_id
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.path)


def parse_sse_events(lines: Any) -> dict[str, Any]:
    """Parse Operit SSE stream lines into the final result dict.

    Streaming keeps the connection active while Operit thinks/tool-calls,
    which avoids the sync endpoint closing long requests (e.g. images).
    """
    chat_id = ""
    deltas: list[str] = []
    for raw in lines:
        line = raw.decode("utf-8", "replace").strip() if isinstance(raw, (bytes, bytearray)) else str(raw).strip()
        if not line.startswith("data:"):
            continue
        data = line[len("data:"):].strip()
        if not data:
            continue
        try:
            event = json.loads(data)
        except json.JSONDecodeError:
            continue
        if event.get("chat_id"):
            chat_id = str(event["chat_id"])
        kind = event.get("event")
        if kind == "delta":
            deltas.append(str(event.get("delta") or ""))
        elif kind == "done":
            result = dict(event)
            result.setdefault("success", True)
            if not result.get("ai_response"):
                result["ai_response"] = "".join(deltas)
            if chat_id and not result.get("chat_id"):
                result["chat_id"] = chat_id
            return result
        elif kind == "error":
            return {
                "success": False,
                "error": event.get("error") or "Operit stream error",
                "chat_id": chat_id,
            }
    if deltas:
        return {"success": True, "ai_response": "".join(deltas), "chat_id": chat_id}
    return {"success": False, "error": "Operit stream ended without a reply", "chat_id": chat_id}


def parse_web_sse_events(lines: Any, chat_id: str = "") -> dict[str, Any]:
    """Parse Operit web-chat stream events (assistant_delta/done)."""
    deltas: list[str] = []
    for raw in lines:
        line = raw.decode("utf-8", "replace").strip() if isinstance(raw, (bytes, bytearray)) else str(raw).strip()
        if not line.startswith("data:"):
            continue
        try:
            event = json.loads(line[len("data:"):].strip())
        except json.JSONDecodeError:
            continue
        kind = event.get("event")
        if kind == "assistant_delta":
            deltas.append(str(event.get("delta") or ""))
        elif kind == "assistant_done":
            message = event.get("message") or {}
            text = extract_visible_text(message) if isinstance(message, dict) else ""
            if not text and isinstance(message, dict):
                text = str(message.get("content_raw") or "")
            return {"success": True, "ai_response": text or "".join(deltas), "chat_id": chat_id}
        elif kind == "error":
            return {"success": False, "error": event.get("error") or "Operit web stream error", "chat_id": chat_id}
    if deltas:
        return {"success": True, "ai_response": "".join(deltas), "chat_id": chat_id}
    return {"success": False, "error": "Operit web stream ended without a reply", "chat_id": chat_id}


def extract_visible_text(message: dict[str, Any]) -> str:
    """Visible assistant text from a web-chat message record."""
    blocks = message.get("content_blocks") or []
    parts = [
        str(block.get("content") or "")
        for block in blocks
        if isinstance(block, dict) and block.get("kind") == "text"
    ]
    text = "\n".join(part for part in parts if part.strip())
    if not text and message.get("display_content"):
        text = str(message["display_content"])
    return clean_reply(text)


def reply_fingerprint(text: str) -> str:
    normalized = re.sub(r"\s+", "", text or "")
    return hashlib.sha1(normalized.encode("utf-8")).hexdigest()


def user_message_text(message: dict[str, Any]) -> str:
    """Text of a user record in the web-chat history (for origin checks)."""
    text = str(message.get("display_content") or "").strip()
    if text:
        return text
    return extract_visible_text(message)


def should_forward_assistant(origin: str | None, user_ts: int, assistant_ts: int) -> bool:
    """Channel isolation for the proactive poller.

    A reply to something typed directly in Operit stays in Operit.
    QQ-origin replies are already sent directly (the poller only
    backfills if that somehow missed). An assistant message with no
    recent user message before it is a proactive/plugin message and
    still forwards to QQ. Manual replies start almost immediately
    after the user message, so a long gap means proactive again.
    """
    if origin != "operit":
        return True
    if not user_ts:
        return True
    return assistant_ts - user_ts > 600_000


class OperitClient:
    def __init__(self, cfg: Config):
        self.cfg = cfg

    def _post_sync(self, payload: dict[str, Any]) -> dict[str, Any]:
        request = urllib.request.Request(
            f"{self.cfg.operit_base_url}/api/external-chat",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {self.cfg.operit_token}",
                "Content-Type": "application/json; charset=utf-8",
                "Accept": "text/event-stream",
            },
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=self.cfg.operit_timeout) as response:
            content_type = response.headers.get_content_type()
            if content_type == "application/json":
                return json.loads(response.read().decode("utf-8"))
            return parse_sse_events(response)

    async def chat(self, message: str, chat_id: str) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": str(uuid.uuid4()),
            "message": message,
            "response_mode": "sync",
            "stream": True,
            "show_floating": False,
            "return_tool_status": False,
            "create_if_none": False,
        }
        if chat_id:
            payload["chat_id"] = chat_id
            payload["create_new_chat"] = False
        else:
            payload["create_new_chat"] = True
            payload["create_if_none"] = True
        return await asyncio.to_thread(self._post_sync, payload)

    def _upload_sync(self, filename: str, data: bytes, mime: str) -> str:
        boundary = "----operit-qq-bridge-" + uuid.uuid4().hex
        body = b"".join([
            f"--{boundary}\r\n".encode(),
            f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'.encode(),
            f"Content-Type: {mime}\r\n\r\n".encode(),
            data,
            f"\r\n--{boundary}--\r\n".encode(),
        ])
        request = urllib.request.Request(
            f"{self.cfg.operit_base_url}/api/web/uploads",
            data=body,
            headers={
                "Authorization": f"Bearer {self.cfg.operit_token}",
                "Content-Type": f"multipart/form-data; boundary={boundary}",
            },
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=60) as response:
            result = json.loads(response.read().decode("utf-8"))
        return str(result.get("attachment_id") or "")

    async def upload_attachment(self, filename: str, data: bytes, mime: str) -> str:
        return await asyncio.to_thread(self._upload_sync, filename, data, mime)

    def _chat_attachments_sync(self, message: str, chat_id: str, attachment_ids: list[str]) -> dict[str, Any]:
        quoted = urllib.parse.quote(str(chat_id), safe="")
        request = urllib.request.Request(
            f"{self.cfg.operit_base_url}/api/web/chats/{quoted}/messages/stream",
            data=json.dumps(
                {"message": message, "attachment_ids": attachment_ids, "return_tool_status": False},
                ensure_ascii=False,
            ).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {self.cfg.operit_token}",
                "Content-Type": "application/json; charset=utf-8",
                "Accept": "text/event-stream",
            },
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=self.cfg.operit_timeout) as response:
            return parse_web_sse_events(response, chat_id)

    async def chat_with_attachments(self, message: str, chat_id: str, attachment_ids: list[str]) -> dict[str, Any]:
        return await asyncio.to_thread(self._chat_attachments_sync, message, chat_id, attachment_ids)

    async def health(self) -> bool:
        def check() -> bool:
            request = urllib.request.Request(
                f"{self.cfg.operit_base_url}/api/health",
                headers={"Authorization": f"Bearer {self.cfg.operit_token}"},
            )
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status < 400

        return await asyncio.to_thread(check)

    def _get_sync(self, path: str) -> Any:
        request = urllib.request.Request(
            f"{self.cfg.operit_base_url}{path}",
            headers={"Authorization": f"Bearer {self.cfg.operit_token}"},
        )
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.loads(response.read().decode("utf-8"))

    async def fetch_messages(self, chat_id: str, after_timestamp: int, limit: int = 50) -> list[dict[str, Any]]:
        quoted = urllib.parse.quote(str(chat_id), safe="")
        path = f"/api/web/chats/{quoted}/messages?after_timestamp={int(after_timestamp)}&limit={int(limit)}"
        data = await asyncio.to_thread(self._get_sync, path)
        messages = data.get("messages") if isinstance(data, dict) else data
        return [m for m in (messages or []) if isinstance(m, dict)]

    async def chat_is_streaming(self, chat_id: str) -> bool:
        try:
            chats = await asyncio.to_thread(self._get_sync, "/api/web/chats")
        except Exception:
            return False
        for chat in chats or []:
            if isinstance(chat, dict) and str(chat.get("id")) == str(chat_id):
                return bool(chat.get("active_streaming"))
        return False


class Bridge:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.operit = OperitClient(cfg)
        self.chat_map = ChatMap(cfg.chat_map_path, cfg.operit_chat_id, cfg.per_scope_chat)
        self.lock = asyncio.Lock()
        self.seen: dict[str, float] = {}
        self.last_seen_user: dict[str, float] = {}
        self.pending_actions: dict[str, asyncio.Future] = {}
        self.onebot_ws: Any = None
        self.sent_reply_fingerprints: dict[str, float] = {}
        self.last_sent_message_ids: dict[str, list[Any]] = {}
        self.proactive_state_path = cfg.chat_map_path.parent / "proactive_state.json"
        self.proactive_last_timestamp = 0
        self.proactive_forwarded_ids: list[str] = []
        self.qq_user_fingerprints: dict[str, float] = {}
        self.last_user_origin: str | None = None
        self.last_user_timestamp = 0
        self._load_proactive_state()
        self.plugin_mode_path = cfg.chat_map_path.parent / "plugin_mode.json"
        self.plugin_mode = False
        try:
            self.plugin_mode = bool(
                json.loads(self.plugin_mode_path.read_text(encoding="utf-8")).get("enabled")
            )
        except Exception:
            pass
        self.plugin_queue: list[dict[str, Any]] = []
        self.plugin_events: dict[str, dict[str, Any]] = {}
        self.plugin_seq = 0
        self.plugin_last_poll = 0.0
        self.batch_states: dict[str, dict[str, Any]] = {}
        self.batch_seq = 0

    def _load_proactive_state(self) -> None:
        try:
            data = json.loads(self.proactive_state_path.read_text(encoding="utf-8"))
            self.proactive_last_timestamp = int(data.get("last_timestamp") or 0)
            self.proactive_forwarded_ids = [str(x) for x in data.get("forwarded_ids") or []][-200:]
            self.qq_user_fingerprints = {
                str(k): float(v) for k, v in (data.get("qq_user_fingerprints") or {}).items()
            }
            origin = data.get("last_user_origin")
            self.last_user_origin = origin if origin in ("qq", "operit") else None
            self.last_user_timestamp = int(data.get("last_user_timestamp") or 0)
        except Exception:
            pass

    def _save_proactive_state(self) -> None:
        try:
            self.proactive_state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.proactive_state_path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(
                    {
                        "last_timestamp": self.proactive_last_timestamp,
                        "forwarded_ids": self.proactive_forwarded_ids[-200:],
                        "qq_user_fingerprints": self.qq_user_fingerprints,
                        "last_user_origin": self.last_user_origin,
                        "last_user_timestamp": self.last_user_timestamp,
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            tmp.replace(self.proactive_state_path)
        except Exception as exc:
            LOG.warning("Save proactive state failed: %s", exc)

    def authorized(self, event: dict[str, Any]) -> bool:
        user_id = str(event.get("user_id", ""))
        if event.get("message_type") == "private":
            return user_id in self.cfg.allowed_qq
        if event.get("message_type") == "group":
            group_id = str(event.get("group_id", ""))
            if group_id not in self.cfg.allowed_groups:
                return False
            return self.cfg.allow_group_members or user_id in self.cfg.allowed_qq
        return False

    def dedupe(self, event: dict[str, Any]) -> bool:
        message_id = str(event.get("message_id", ""))
        if not message_id:
            return False
        now = time.monotonic()
        self.seen = {k: v for k, v in self.seen.items() if now - v < 600}
        if message_id in self.seen:
            return True
        self.seen[message_id] = now
        return False

    def rate_limited(self, user_id: str) -> bool:
        now = time.monotonic()
        last = self.last_seen_user.get(user_id, 0.0)
        if now - last < self.cfg.rate_limit_seconds:
            return True
        self.last_seen_user[user_id] = now
        return False

    async def call_action(self, ws: Any, action: str, params: dict[str, Any]) -> dict[str, Any]:
        echo = str(uuid.uuid4())
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self.pending_actions[echo] = future
        await ws.send(json.dumps({"action": action, "params": params, "echo": echo}, ensure_ascii=False))
        try:
            return await asyncio.wait_for(future, timeout=30)
        except asyncio.TimeoutError:
            LOG.warning("OneBot action %s timed out", action)
            return {}
        finally:
            self.pending_actions.pop(echo, None)

    async def resolve_image_url(self, ws: Any, item: dict[str, str]) -> str:
        if item.get("url"):
            return item["url"]
        if item.get("file"):
            result = await self.call_action(ws, "get_image", {"file": item["file"]})
            data = result.get("data") or {}
            return str(data.get("url") or "")
        return ""

    async def resolve_record_bytes(self, ws: Any, item: dict[str, str]) -> bytes:
        url = item.get("url") or ""
        raw_b64 = ""
        if not url and item.get("file"):
            result = await self.call_action(ws, "get_record", {"file": item["file"], "out_format": "mp3"})
            data = result.get("data") or {}
            url = str(data.get("url") or "")
            raw_b64 = str(data.get("base64") or "")
            file_value = str(data.get("file") or "")
            if not url and not raw_b64 and file_value.startswith("base64://"):
                raw_b64 = file_value.removeprefix("base64://")
        if raw_b64:
            return base64.b64decode(raw_b64)
        if url:
            def download() -> bytes:
                req = urllib.request.Request(url, headers={"User-Agent": "operit-qq-bridge"})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    return resp.read(25 * 1024 * 1024)
            return await asyncio.to_thread(download)
        return b""

    async def download_image(self, url: str) -> tuple[bytes, str]:
        def download() -> tuple[bytes, str]:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                mime = resp.headers.get_content_type() or "image/jpeg"
                data = resp.read(15 * 1024 * 1024 + 1)
            if len(data) > 15 * 1024 * 1024:
                raise ValueError("image too large")
            if not mime.startswith("image/"):
                mime = "image/jpeg"
            return data, mime
        return await asyncio.to_thread(download)

    def transcribe_sync(self, audio: bytes) -> str:
        from faster_whisper import WhisperModel
        if not hasattr(self, "_whisper"):
            self._whisper = WhisperModel(self.cfg.stt_model, device="cpu", compute_type="int8")
        with tempfile.NamedTemporaryFile(suffix=".audio", delete=False) as f:
            f.write(audio)
            path = f.name
        try:
            segments, _ = self._whisper.transcribe(path, language="zh", vad_filter=True)
            return "".join(seg.text for seg in segments).strip()
        finally:
            Path(path).unlink(missing_ok=True)

    async def synthesize_voice(self, text: str) -> bytes:
        import edge_tts
        communicate = edge_tts.Communicate(text[:800], self.cfg.tts_voice)
        chunks: list[bytes] = []
        async for chunk in communicate.stream():
            if chunk.get("type") == "audio":
                chunks.append(chunk["data"])
        return b"".join(chunks)

    def _scope_key(self, event: dict[str, Any]) -> str:
        if event.get("message_type") == "group":
            return f"group:{event.get('group_id')}"
        return f"private:{event.get('user_id')}"

    def _remember_sent(self, event: dict[str, Any], result: dict[str, Any]) -> None:
        data = result.get("data") or {}
        message_id = data.get("message_id") if isinstance(data, dict) else None
        if message_id:
            ids = self.last_sent_message_ids.setdefault(self._scope_key(event), [])
            ids.append(message_id)
            del ids[:-10]

    async def send_segments(self, ws: Any, event: dict[str, Any], segments: list[dict[str, Any]]) -> None:
        if event.get("message_type") == "group":
            result = await self.call_action(ws, "send_group_msg", {"group_id": int(event["group_id"]), "message": segments})
        else:
            result = await self.call_action(ws, "send_private_msg", {"user_id": int(event["user_id"]), "message": segments})
        self._remember_sent(event, result)


    async def publish_qzone(self, ws: Any, content: str) -> None:
        """Publish a QQ Zone post using the bot account cookies from LLBot."""
        result = await self.call_action(ws, "get_cookies", {"domain": "qzone.qq.com"})
        cookies = ((result.get("data") or {}).get("cookies") or "")
        if not cookies:
            LOG.warning("Qzone publish: no cookies, retcode=%s", result.get("retcode"))
            return
        p_skey = ""
        for part in cookies.split(";"):
            part = part.strip()
            if part.startswith("p_skey="):
                p_skey = part[7:]
        h = 5381
        for ch in p_skey:
            h += (h << 5) + ord(ch)
        g_tk = h & 0x7fffffff
        hostuin = ""
        for part in cookies.split(";"):
            part = part.strip()
            if part.startswith("uin=o"):
                hostuin = part[5:].lstrip("0")
        def _post():
            import urllib.request, urllib.parse
            data = urllib.parse.urlencode({"syn_tweet_verson": "1", "paramstr": "1", "pic_template": "",
                      "richtype": "", "richval": "", "special_url": "", "subrichtype": "",
                      "who": "1", "con": content, "feedversion": "1", "ver": "1",
                      "ugc_right": "1", "to_sign": "0", "hostuin": hostuin, "code_version": "1",
                      "format": "json", "qzreferrer": "https://user.qzone.qq.com/"}).encode()
            req = urllib.request.Request(
                f"https://taotao.qzone.qq.com/cgi-bin/emotion_cgi_publish_v6?g_tk={g_tk}",
                data=data, headers={"Cookie": cookies, "Referer": "https://user.qzone.qq.com/", "User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=20) as r:
                return r.status, r.read().decode("utf-8", "ignore")
        status, body = await asyncio.to_thread(_post)
        LOG.info("Qzone publish status=%s cookie_keys=%s body=%s", status, [c.split("=")[0].strip() for c in cookies.split(";")], body[:200])


    async def fetch_qzone_posts(self, ws: Any, uin: str, num: int = 5) -> str:
        """Read recent QQ Zone posts of uin using bot cookies."""
        import re as _re
        result = await self.call_action(ws, "get_cookies", {"domain": "qzone.qq.com"})
        cookies = ((result.get("data") or {}).get("cookies") or "")
        if not cookies:
            return ""
        p_skey = ""
        for part in cookies.split(";"):
            part = part.strip()
            if part.startswith("p_skey="):
                p_skey = part[7:]
        h = 5381
        for ch in p_skey:
            h += (h << 5) + ord(ch)
        g_tk = h & 0x7fffffff
        def _get():
            import urllib.request, urllib.parse
            qs = urllib.parse.urlencode({"uin": uin, "ftype": "0", "sort": "0", "pos": "0", "num": str(num),
                        "replynum": "10", "g_tk": g_tk, "callback": "_preloadCallback", "hostUin": uin,
                        "inCharset": "utf-8", "outCharset": "utf-8",
                        "code_version": "1", "format": "jsonp", "need_private_comment": "1"})
            req = urllib.request.Request(
                f"https://taotao.qzone.qq.com/cgi-bin/emotion_cgi_msglist_v6?{qs}",
                headers={"Cookie": cookies, "Referer": f"https://user.qzone.qq.com/{uin}", "User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=20) as r:
                return r.read().decode("utf-8", "ignore")
        hostuin_self = ""
        for part in cookies.split(";"):
            part = part.strip()
            if part.startswith("uin=o"):
                hostuin_self = part[5:].lstrip("0")
        body = await asyncio.to_thread(_get)
        m = _re.search(r"_preloadCallback\((.*)\);?\s*$", body, _re.S)
        try:
            data = json.loads(m.group(1) if m else body)
        except Exception:
            LOG.warning("Qzone fetch parse failed: %s", body[:200])
            return ""
        posts = []
        for item in (data.get("msglist") or [])[:num]:
            content = (item.get("content") or "").strip()
            when = item.get("createTime") or ""
            if content:
                posts.append(f"[{when}] {content}")
        LOG.info("Qzone fetch uin=%s posts=%d code=%s", uin, len(posts), data.get("code"))

        if not posts:
            # msglist often returns -10000 (rate limited); friend feeds endpoint works.
            def _feeds():
                import urllib.request, urllib.parse
                qs = urllib.parse.urlencode({"uin": hostuin_self, "scope": "0", "view": "1",
                    "filter": "all", "flag": "1", "applist": "all", "pagenum": "1", "count": "20",
                    "g_tk": g_tk, "useutf8": "1", "outputhtmlfeed": "1"})
                req = urllib.request.Request(
                    f"https://user.qzone.qq.com/proxy/domain/ic2.qzone.qq.com/cgi-bin/feeds/feeds3_html_more?{qs}",
                    headers={"Cookie": cookies, "Referer": "https://user.qzone.qq.com/", "User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req, timeout=20) as r:
                    return r.read().decode("utf-8", "ignore")
            try:
                html = await asyncio.to_thread(_feeds)
                import html as _html
                text = _html.unescape(_re.sub(r"<[^>]+>", " ", html))
                text = _re.sub(r"\s+", " ", text)
                LOG.info("Qzone feeds fallback len=%d", len(text))
                if text.strip():
                    return text.strip()[:2000]
            except Exception as exc:
                LOG.warning("Qzone feeds fallback error: %s", exc)
        return "\n".join(posts)

    async def run_qq_action(self, ws: Any, event: dict[str, Any], action: str) -> None:
        """Execute one [tag] action from a reply. Failures only log."""
        user_id = int(event["user_id"])
        try:
            if action == "戳一戳":
                params: dict[str, Any] = {"user_id": user_id, "target_id": user_id}
                if event.get("message_type") == "group":
                    params["group_id"] = int(event["group_id"])
                result = await self.call_action(ws, "send_poke", params)
            elif action.startswith("点赞"):
                times = 10
                if ":" in action:
                    times = max(1, min(50, int(action.split(":", 1)[1])))
                result = await self.call_action(ws, "send_like", {"user_id": user_id, "times": times})
                if result.get("retcode") not in (0, None):
                    result = await self.call_action(
                        ws, "send_profile_like", {"user_id": user_id, "times": times}
                    )
            elif action == "撤回":
                ids = self.last_sent_message_ids.get(self._scope_key(event)) or []
                if not ids:
                    return
                result = await self.call_action(ws, "delete_msg", {"message_id": ids.pop()})
            elif action == "骰子":
                await self.send_segments(ws, event, [{"type": "dice", "data": {}}])
                return
            elif action == "猜拳":
                await self.send_segments(ws, event, [{"type": "rps", "data": {}}])
                return
            elif action.startswith("表情:"):
                face_id = QQ_FACE_IDS.get(action.split(":", 1)[1])
                if face_id is None:
                    LOG.warning("Unknown QQ face tag %s", action)
                    return
                await self.send_segments(
                    ws, event, [{"type": "face", "data": {"id": str(face_id)}}]
                )
                return
            elif action.startswith("动态:"):
                await self.publish_qzone(ws, action.split(":", 1)[1].strip())
                return
            else:
                return
            if result.get("retcode") not in (0, None):
                LOG.warning("QQ action %s failed: %s", action, result.get("message") or result.get("wording"))
            else:
                LOG.info("QQ action %s done", action)
        except Exception as exc:
            LOG.warning("QQ action %s error: %s", action, exc)

    async def send_reply(self, ws: Any, event: dict[str, Any], text: str) -> None:
        text, actions = extract_qq_actions(text)
        quote = "引用" in actions
        actions = [a for a in actions if a != "引用"]
        chunks = split_human_reply(text) if self.cfg.human_split else split_reply(text, self.cfg.max_reply_chars)
        if self.cfg.strip_final_punct:
            chunks = [strip_final_punctuation(chunk) for chunk in chunks]
        for idx, chunk in enumerate(chunks):
            if idx:
                await asyncio.sleep(min(2.5, 0.7 + len(chunk) * 0.03))
            message: Any = chunk
            if idx == 0 and quote and event.get("message_id"):
                message = [
                    {"type": "reply", "data": {"id": str(event["message_id"])}},
                    {"type": "text", "data": {"text": chunk}},
                ]
            if event.get("message_type") == "group":
                params = {"group_id": int(event["group_id"]), "message": message}
                result = await self.call_action(ws, "send_group_msg", params)
            else:
                params = {"user_id": int(event["user_id"]), "message": message}
                result = await self.call_action(ws, "send_private_msg", params)
            self._remember_sent(event, result)
        for action in actions:
            await self.run_qq_action(ws, event, action)


    def _batch_eligible(self, event: dict[str, Any]) -> bool:
        return bool(self.cfg.qq_batch_enabled and event.get("message_type") == "private")

    def _batch_register(self, user_id: str) -> int:
        self.batch_seq += 1
        seq = self.batch_seq
        now = time.monotonic()
        state = self.batch_states.get(user_id)
        if state is None:
            state = {"items": [], "pending": set(), "first": now, "last": now, "task": None}
            self.batch_states[user_id] = state
        state["pending"].add(seq)
        state["last"] = now
        self._batch_ensure_timer(user_id)
        return seq

    def _batch_ensure_timer(self, user_id: str) -> None:
        state = self.batch_states.get(user_id)
        if state is None:
            return
        task = state.get("task")
        if task is None or task.done():
            state["task"] = asyncio.create_task(self._batch_timer(user_id))

    async def _batch_timer(self, user_id: str) -> None:
        while True:
            state = self.batch_states.get(user_id)
            if state is None:
                return
            now = time.monotonic()
            # No maximum batch duration: however long she keeps sending,
            # wait until she stops for the quiet window.
            deadline = state["last"] + max(0.0, self.cfg.qq_batch_quiet_seconds)
            if state["pending"]:
                # A message is still being prepared (image/voice); wait for
                # it so ordering is preserved.
                deadline = max(deadline, now + 0.25)
            if now >= deadline and not state["pending"]:
                await self._flush_batch(user_id)
                return
            await asyncio.sleep(max(0.01, min(deadline - now, 0.25)))

    def _batch_add(self, user_id: str, item: dict[str, Any]) -> None:
        state = self.batch_states.get(user_id)
        if state is None:
            now = time.monotonic()
            state = {"items": [], "pending": set(), "first": now, "last": now, "task": None}
            self.batch_states[user_id] = state
        state["pending"].discard(item["seq"])
        state["items"].append(item)
        state["last"] = time.monotonic()
        self._batch_ensure_timer(user_id)
        LOG.info(
            "QQ batch: holding %d message(s) for %s (quiet=%.1fs, no max)",
            len(state["items"]), user_id,
            self.cfg.qq_batch_quiet_seconds,
        )

    async def _flush_batch(self, user_id: str) -> None:
        state = self.batch_states.pop(user_id, None)
        if not state or not state["items"]:
            return
        task = state.get("task")
        if task is not None and task is not asyncio.current_task() and not task.done():
            task.cancel()
        items = sorted(state["items"], key=lambda x: x["seq"])
        last = items[-1]
        prompt = "\n".join(x["prompt"] for x in items if x["prompt"].strip()).strip()
        attachment_prompt = "\n".join(
            x["attachment_prompt"] for x in items if x["attachment_prompt"].strip()
        ).strip()
        image_urls: list[str] = []
        for x in items:
            image_urls.extend(x["image_urls"])
        LOG.info("QQ batch: delivering %d message(s) as one prompt", len(items))
        try:
            await self._deliver_prepared(
                last["ws"], last["event"], last["scope"],
                prompt, attachment_prompt, image_urls[:8],
                any(x["voice_reply"] for x in items),
            )
        except Exception as exc:
            LOG.exception("QQ batch delivery failed: %s", exc)

    async def handle_event(self, ws: Any, event: dict[str, Any]) -> None:
        try:
            await self._handle_event_inner(ws, event)
        except Exception:
            seq = event.get("_batch_seq")
            if seq is not None:
                state = self.batch_states.get(str(event.get("user_id", "")))
                if state is not None:
                    state["pending"].discard(seq)
                    self._batch_ensure_timer(str(event.get("user_id", "")))
            raise

    async def _handle_event_inner(self, ws: Any, event: dict[str, Any]) -> None:
        is_poke = False
        if event.get("post_type") == "notice" and event.get("sub_type") == "poke":
            is_poke = True
            # User poked the bot: let Operit react like a normal message.
            if str(event.get("target_id", "")) != str(event.get("self_id", "")):
                return
            if str(event.get("user_id", "")) == str(event.get("self_id", "")):
                return
            event = {
                "post_type": "message",
                "message_type": "group" if event.get("group_id") else "private",
                "group_id": event.get("group_id"),
                "user_id": event.get("user_id"),
                "self_id": event.get("self_id"),
                "message_id": f"poke-{event.get('user_id')}-{int(time.time())}",
                "message": [{"type": "text", "data": {"text": "（戳了戳你）"}}],
                "sender": {},
            }
            if event["message_type"] == "group":
                # A poke in a group counts as addressing the bot.
                event["message"].insert(0, {"type": "at", "data": {"qq": str(event["self_id"])}})
        if event.get("post_type") != "message":
            return
        if str(event.get("user_id", "")) == str(event.get("self_id", "")):
            return
        if self.dedupe(event) or not self.authorized(event):
            return

        text, mentioned = extract_message(event)
        images, records = extract_media(event)
        voice_reply = wants_voice_reply(text)
        if voice_reply:
            text = strip_voice_trigger(text)
        if event.get("message_type") == "group" and self.cfg.group_require_at and not mentioned:
            return
        if not text and not images and not records:
            return
        user_id = str(event.get("user_id", ""))
        batch_seq = self._batch_register(user_id) if self._batch_eligible(event) else None
        if batch_seq is not None:
            event["_batch_seq"] = batch_seq
        if batch_seq is None and self.rate_limited(user_id):
            LOG.info("Rate limited QQ %s", user_id)
            return

        sender = event.get("sender") or {}
        nickname = sender.get("card") or sender.get("nickname") or user_id
        scope = (
            f"group:{event.get('group_id')}"
            if event.get("message_type") == "group"
            else f"private:{user_id}"
        )
        media_notes: list[str] = []
        image_urls: list[str] = []
        for idx, item in enumerate(images[:4], 1):
            try:
                url = await self.resolve_image_url(ws, item)
            except Exception as exc:
                LOG.warning("Resolve image failed: %s", exc)
                url = ""
            if url:
                image_urls.append(url)
                if self.cfg.clean_prompt:
                    media_notes.append(f"![图片]({url})")
                else:
                    media_notes.append(f"[QQ图片{idx}，请用你的识图能力查看这张图片后再回复，不要只说收到链接：{url}]")
        for idx, item in enumerate(records[:2], 1):
            transcript = ""
            if self.cfg.enable_stt:
                try:
                    audio = await self.resolve_record_bytes(ws, item)
                    if audio:
                        transcript = await asyncio.to_thread(self.transcribe_sync, audio)
                except Exception as exc:
                    LOG.warning("Transcribe record failed: %s", exc)
            if self.cfg.clean_prompt:
                media_notes.append(transcript or "（语音，没听清）")
            else:
                media_notes.append(f"[QQ语音{idx}转文字：{transcript or '（没听清）'}]")
        if self.cfg.clean_prompt and media_notes:
            text = text.replace("[图片]", "").replace("[语音]", "").strip()
        full_text = "\n".join([part for part in [text, *media_notes] if part]).strip()
        if "动态" in text:
            try:
                posts = await self.fetch_qzone_posts(ws, user_id)
            except Exception as exc:
                LOG.warning("Qzone fetch error: %s", exc)
                posts = ""
            full_text += "\n（我最近的QQ空间动态：\n" + (posts or "没读到，可能是空间没对小号开放") + "）"
        if self.cfg.human_split and not self.cfg.clean_prompt:
            full_text += "\n[QQ发送方式：像真人发QQ一样回复，分成2到5条短消息，每条单独一行，用换行分开；一条里可以有几句话，不要按标点硬拆，不要写成长段落，不要用列表，除非内容确实需要。]"
        if self.cfg.clean_prompt:
            # Private chat: just the message itself. Group chat still needs
            # to know who spoke, but only the nickname, no QQ number.
            prompt = f"{nickname}：{full_text}" if event.get("message_type") == "group" else full_text
        elif self.cfg.include_sender_context:
            scene = "QQ群聊" if event.get("message_type") == "group" else "QQ私聊"
            prompt = f"[{scene}，发送者：{nickname}（QQ {user_id}）]\n{full_text}"
        else:
            prompt = full_text

        # Native-attachment route: same prompt but without image links;
        # the image itself is uploaded to Operit like an in-app attachment,
        # which the vision model reads at full quality (QQ image URLs were
        # coming back blurry/unreadable through the markdown-link route).
        attachment_text = "\n".join(
            part for part in [text, *[n for n in media_notes if not n.startswith("![图片](")]] if part
        ).strip()
        if self.cfg.clean_prompt:
            attachment_prompt = (
                f"{nickname}：{attachment_text}" if event.get("message_type") == "group" else attachment_text
            )
        else:
            attachment_prompt = attachment_text

        if batch_seq is not None:
            self._batch_add(user_id, {
                "seq": batch_seq, "ws": ws, "event": event, "scope": scope,
                "prompt": prompt, "attachment_prompt": attachment_prompt,
                "image_urls": image_urls, "voice_reply": voice_reply,
            })
            if is_poke:
                # A poke should feel instant; flush it together with any
                # messages she just sent before it, preserving order.
                asyncio.create_task(self._flush_batch(user_id))
            return
        await self._deliver_prepared(
            ws, event, scope, prompt, attachment_prompt, image_urls, voice_reply
        )

    async def _deliver_prepared(
        self, ws: Any, event: dict[str, Any], scope: str, prompt: str,
        attachment_prompt: str, image_urls: list[str], voice_reply: bool,
    ) -> None:
        # Remember this user message came from QQ, so the proactive
        # poller can tell it apart from one typed directly in Operit.
        now = time.time()
        for candidate in (prompt, attachment_prompt):
            if candidate.strip():
                self.qq_user_fingerprints[reply_fingerprint(candidate)] = now
        self.qq_user_fingerprints = {
            k: v for k, v in self.qq_user_fingerprints.items() if v > now - 86400
        }
        self._save_proactive_state()

        if self.plugin_mode:
            plugin_images = []
            for idx, url in enumerate(image_urls[:8], 1):
                try:
                    data, mime = await self.download_image(url)
                    ext = {"image/png": "png", "image/gif": "gif", "image/webp": "webp"}.get(mime, "jpg")
                    plugin_images.append(
                        {
                            "filename": f"qq-image-{idx}.{ext}",
                            "mime": mime,
                            "base64": base64.b64encode(data).decode(),
                        }
                    )
                except Exception as exc:
                    LOG.warning("Plugin image download failed: %s", exc)
            self.plugin_seq += 1
            item_id = f"p{self.plugin_seq}-{int(time.time())}"
            self.plugin_queue.append(
                {
                    "id": item_id,
                    "text": attachment_prompt if plugin_images else prompt,
                    "images": plugin_images,
                    "voice_reply": voice_reply,
                    "ts": int(time.time()),
                }
            )
            self.plugin_events[item_id] = event
            LOG.info("Plugin mode: queued QQ message %s images=%d", item_id, len(plugin_images))
            return

        async with self.lock:
            chat_id = self.chat_map.get(scope)
            if not chat_id and not self.cfg.auto_create_chat:
                LOG.error("No Operit chat_id configured for %s", scope)
                await self.send_reply(ws, event, "（桥接还没绑定 Operit 对话，请先配置 OPERIT_CHAT_ID）")
                return
            result = None
            if image_urls and chat_id:
                try:
                    attachment_ids = []
                    for idx, url in enumerate(image_urls[:8], 1):
                        data, mime = await self.download_image(url)
                        ext = {"image/png": "png", "image/gif": "gif", "image/webp": "webp"}.get(mime, "jpg")
                        attachment_id = await self.operit.upload_attachment(
                            f"qq-image-{idx}.{ext}", data, mime
                        )
                        if attachment_id:
                            attachment_ids.append(attachment_id)
                    if attachment_ids:
                        result = await self.operit.chat_with_attachments(
                            attachment_prompt, chat_id, attachment_ids
                        )
                        LOG.info("Image sent to Operit as native attachment x%d", len(attachment_ids))
                except Exception as exc:
                    LOG.warning("Native image attachment failed, falling back to link: %s", exc)
                    result = None
            try:
                if result is None:
                    result = await self.operit.chat(prompt, chat_id)
            except (OSError, urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
                LOG.exception("Operit request failed: %s", exc)
                await self.send_reply(ws, event, self.cfg.error_reply)
                return

            returned_chat_id = str(result.get("chat_id") or "")
            if returned_chat_id and returned_chat_id != chat_id:
                self.chat_map.set(scope, returned_chat_id)
                LOG.info("Stored Operit chat_id for %s", scope)

            if not result.get("success", False):
                LOG.error("Operit returned failure: %s", result.get("error"))
                await self.send_reply(ws, event, self.cfg.error_reply)
                return

            reply = clean_reply(str(result.get("ai_response") or ""))
            reply, reply_images = extract_reply_images(reply)
            if reply:
                self.sent_reply_fingerprints[reply_fingerprint(extract_qq_actions(reply)[0])] = time.time()
            for url in reply_images[:4]:
                await self.send_segments(ws, event, [{"type": "image", "data": {"file": url}}])
            if reply and voice_reply:
                try:
                    spoken, voice_actions = extract_qq_actions(reply)
                    audio = await self.synthesize_voice(spoken)
                    if audio:
                        b64 = base64.b64encode(audio).decode()
                        await self.send_segments(ws, event, [{"type": "record", "data": {"file": f"base64://{b64}"}}])
                        for action in voice_actions:
                            if action != "引用":
                                await self.run_qq_action(ws, event, action)
                    else:
                        await self.send_reply(ws, event, reply)
                except Exception as exc:
                    LOG.warning("TTS failed, fallback to text: %s", exc)
                    await self.send_reply(ws, event, reply)
            elif reply:
                await self.send_reply(ws, event, reply)

    def set_plugin_mode(self, enabled: bool) -> None:
        self.plugin_mode = enabled
        try:
            self.plugin_mode_path.parent.mkdir(parents=True, exist_ok=True)
            self.plugin_mode_path.write_text(
                json.dumps({"enabled": enabled}), encoding="utf-8"
            )
        except Exception as exc:
            LOG.warning("Save plugin mode failed: %s", exc)
        LOG.info("Plugin mode %s", "ON" if enabled else "OFF")

    async def plugin_api_handler(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10)
            head = raw.decode("iso-8859-1")
            lines = head.split("\r\n")
            method, path = lines[0].split(" ")[:2]
            headers = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            length = int(headers.get("content-length") or 0)
            body = await asyncio.wait_for(reader.readexactly(length), timeout=10) if length else b""
            if self.cfg.plugin_api_token and headers.get("x-token") != self.cfg.plugin_api_token:
                status, payload = 401, {"error": "unauthorized"}
            elif path.startswith("/health"):
                status, payload = 200, {
                    "ok": True,
                    "plugin_mode": self.plugin_mode,
                    "queued": len(self.plugin_queue),
                    "onebot": self.onebot_ws is not None,
                }
            elif path.startswith("/poll"):
                self.plugin_last_poll = time.time()
                items, self.plugin_queue = self.plugin_queue, []
                status, payload = 200, {"items": items, "plugin_mode": self.plugin_mode}
            elif path.startswith("/mode") and method == "POST":
                data = json.loads(body or b"{}")
                self.set_plugin_mode(bool(data.get("enabled")))
                status, payload = 200, {"ok": True, "plugin_mode": self.plugin_mode}
            elif path.startswith("/reply") and method == "POST":
                data = json.loads(body or b"{}")
                item_id = str(data.get("id") or "")
                text = clean_reply(str(data.get("text") or ""))
                event = self.plugin_events.pop(item_id, None)
                if event is None or self.onebot_ws is None:
                    status, payload = 409, {"error": "event gone or QQ offline"}
                else:
                    if text:
                        self.sent_reply_fingerprints[
                            reply_fingerprint(extract_qq_actions(text)[0])
                        ] = time.time()
                        await self.send_reply(self.onebot_ws, event, text)
                    for img in (data.get("images") or [])[:4]:
                        b64 = str(img.get("base64") or "") if isinstance(img, dict) else ""
                        if b64:
                            await self.send_segments(
                                self.onebot_ws,
                                event,
                                [{"type": "image", "data": {"file": f"base64://{b64}"}}],
                            )
                    status, payload = 200, {"ok": True}
            else:
                status, payload = 404, {"error": "not found"}
        except Exception as exc:
            LOG.warning("Plugin API error: %s", exc)
            status, payload = 500, {"error": str(exc)}
        data = json.dumps(payload, ensure_ascii=False).encode()
        writer.write(
            f"HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\n"
            f"Content-Length: {len(data)}\r\nConnection: close\r\n\r\n".encode() + data
        )
        await writer.drain()
        writer.close()

    async def run_plugin_api(self) -> None:
        if not self.cfg.plugin_api_token:
            LOG.warning("PLUGIN_API_TOKEN empty; plugin API disabled")
            return
        server = await asyncio.start_server(
            self.plugin_api_handler, "0.0.0.0", self.cfg.plugin_api_port
        )
        LOG.info("Plugin API listening on :%s (mode=%s)", self.cfg.plugin_api_port, self.plugin_mode)
        async with server:
            await server.serve_forever()

    async def proactive_poll_once(self) -> None:
        if not self.cfg.proactive_forward or self.onebot_ws is None or self.lock.locked():
            return
        chat_id = self.cfg.operit_chat_id or self.chat_map.get("default")
        target_qq = self.cfg.proactive_qq or (sorted(self.cfg.allowed_qq)[0] if self.cfg.allowed_qq else "")
        if not chat_id or not target_qq:
            return
        messages = await self.operit.fetch_messages(chat_id, self.proactive_last_timestamp)
        if not messages:
            return
        messages.sort(key=lambda m: int(m.get("timestamp") or 0))
        if not self.proactive_last_timestamp:
            # First run: start from now, never flood old history to QQ.
            # fetch_messages(after=0) returns the OLDEST page in a long chat,
            # so the page max is not "latest"; anchor at wall-clock now.
            self.proactive_last_timestamp = max(
                int(time.time() * 1000),
                max(int(m.get("timestamp") or 0) for m in messages),
            )
            self._save_proactive_state()
            LOG.info("Proactive forward initialized at %s", self.proactive_last_timestamp)
            return
        if await self.operit.chat_is_streaming(chat_id):
            return  # wait for the reply to finish before forwarding
        now_ms = int(time.time() * 1000)
        for message in messages:
            timestamp = int(message.get("timestamp") or 0)
            if message.get("sender") == "assistant":
                message_id = str(message.get("id") or timestamp)
                if message_id not in self.proactive_forwarded_ids:
                    # Auto-triggered messages appear with their start timestamp
                    # while still generating (empty/partial text, and
                    # active_streaming may not flag them). Never advance the
                    # watermark past a young assistant message, or it is lost.
                    if now_ms - timestamp < 30000:
                        break
                    text = extract_visible_text(message)
                    text, _images = extract_reply_images(text)
                    if not text and now_ms - timestamp < 600000:
                        break
            if timestamp > self.proactive_last_timestamp:
                self.proactive_last_timestamp = timestamp
            if message.get("sender") == "user":
                fingerprint = reply_fingerprint(user_message_text(message))
                self.last_user_origin = (
                    "qq" if fingerprint in self.qq_user_fingerprints else "operit"
                )
                self.last_user_timestamp = timestamp
                continue
            if message.get("sender") != "assistant":
                continue
            message_id = str(message.get("id") or timestamp)
            if message_id in self.proactive_forwarded_ids:
                continue
            text = extract_visible_text(message)
            text, _images = extract_reply_images(text)
            if not text:
                continue
            if reply_fingerprint(extract_qq_actions(text)[0]) in self.sent_reply_fingerprints:
                continue  # already sent as a normal QQ reply
            if not should_forward_assistant(
                self.last_user_origin, self.last_user_timestamp, timestamp
            ):
                LOG.info(
                    "Keeping Operit-typed reply %s in Operit only (channel isolation)",
                    message_id,
                )
                self.proactive_forwarded_ids.append(message_id)
                continue
            LOG.info("Forwarding proactive Operit message %s to QQ", message_id)
            await self.send_reply(
                self.onebot_ws,
                {"message_type": "private", "user_id": int(target_qq)},
                text,
            )
            self.proactive_forwarded_ids.append(message_id)
        # Prune old fingerprints.
        cutoff = time.time() - 3600
        self.sent_reply_fingerprints = {
            k: v for k, v in self.sent_reply_fingerprints.items() if v > cutoff
        }
        self._save_proactive_state()

    async def proactive_loop(self) -> None:
        if not self.cfg.proactive_forward:
            return
        LOG.info("Proactive forward polling every %ss", self.cfg.proactive_poll_seconds)
        while True:
            try:
                await self.proactive_poll_once()
            except Exception as exc:
                LOG.warning("Proactive poll failed: %s", exc)
            await asyncio.sleep(max(5, self.cfg.proactive_poll_seconds))

    async def consume(self, ws: Any) -> None:
        self.onebot_ws = ws
        try:
            await self._consume(ws)
        finally:
            if self.onebot_ws is ws:
                self.onebot_ws = None

    async def _consume(self, ws: Any) -> None:
        async for raw in ws:
            try:
                data = json.loads(raw)
            except (TypeError, json.JSONDecodeError):
                continue
            echo = str(data.get("echo") or "")
            if echo and echo in self.pending_actions:
                future = self.pending_actions[echo]
                if not future.done():
                    future.set_result(data)
                continue
            asyncio.create_task(self.handle_event(ws, data))


def request_authorized(cfg: Config, request: Any) -> bool:
    if not cfg.onebot_token:
        return True
    headers = request.headers
    auth = headers.get("Authorization", "")
    if auth == f"Bearer {cfg.onebot_token}":
        return True
    return f"access_token={cfg.onebot_token}" in request.path


async def run_reverse(bridge: Bridge) -> None:
    cfg = bridge.cfg

    async def handler(ws: Any) -> None:
        LOG.info("OneBot client connected from %s", ws.remote_address)
        await bridge.consume(ws)

    def process_request(connection: Any, request: Any):
        path = request.path.split("?", 1)[0]
        if path == "/health":
            return connection.respond(200, "ok\n")
        if path != cfg.onebot_path:
            return connection.respond(404, "not found\n")
        if not request_authorized(cfg, request):
            return connection.respond(401, "unauthorized\n")
        return None

    async with ws_serve(handler, cfg.onebot_host, cfg.onebot_port, process_request=process_request):
        LOG.info("Reverse OneBot WS listening on ws://%s:%s%s", cfg.onebot_host, cfg.onebot_port, cfg.onebot_path)
        await asyncio.Future()


async def run_forward(bridge: Bridge) -> None:
    cfg = bridge.cfg
    headers = {"Authorization": f"Bearer {cfg.onebot_token}"} if cfg.onebot_token else None
    while True:
        try:
            async with ws_connect(cfg.onebot_forward_url, additional_headers=headers) as ws:
                LOG.info("Connected to OneBot forward WS")
                await bridge.consume(ws)
        except Exception as exc:  # reconnect loop for a long-running bridge
            LOG.warning("OneBot connection lost: %s; retrying in 5s", exc)
            await asyncio.sleep(5)


async def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    cfg = Config()
    cfg.validate()
    bridge = Bridge(cfg)
    asyncio.create_task(bridge.proactive_loop())
    asyncio.create_task(bridge.run_plugin_api())
    try:
        LOG.info("Operit health check: %s", await bridge.operit.health())
    except Exception as exc:
        LOG.warning("Operit health check failed at startup: %s", exc)
    if cfg.onebot_mode == "forward":
        await run_forward(bridge)
    else:
        await run_reverse(bridge)


if __name__ == "__main__":
    asyncio.run(main())
