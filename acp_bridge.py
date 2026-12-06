#!/usr/bin/env python3
"""agy ACP -> OpenAI 兼容接口，给 wang-guan 的私聊渠道当一根"柴"用。

对外：GET /v1/models、POST /v1/chat/completions（支持 stream=true 的 SSE 流式）。
对内：常驻一个官方原版 `agy acp` 进程，每个请求开一个新会话，切到请求里的模型，
把整段对话拼成一条提示发过去，再把 agy 流式吐出来的字按 OpenAI 格式传回去。

只用 Python 标准库，不用装任何依赖。

说明：
- 工具调用：agy 不能替客户端执行自定义工具，所以把工具清单写进提示，让模型按
  <tool_call>{...}</tool_call> 写出来，这边再翻译成标准 tool_calls 交给 wang-guan 执行。
  带工具的请求，正文照样边写边发，只有真看到 <tool_call> 之后的部分才攒起来再拆。
- 每个用过的模型都会提前备好一个会话，来消息直接用，省掉开会话、切模型的几秒。
- 图片：支持 data: 链接和 http(s) 图片链接，最多带最后 6 张，每张不超过 10MB。
"""
import base64
import hmac
import json
import logging
import os
import re
import queue
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

AGY = os.environ.get("AGY_BIN", "/root/.local/bin/agy")
WORKSPACE = os.environ.get("ACP_WORKSPACE", "/root/rp-workspace")
AGENT = os.environ.get("ACP_AGENT", "rp-base")
HOST = os.environ.get("BRIDGE_HOST", "127.0.0.1")
PORT = int(os.environ.get("BRIDGE_PORT", "8790"))
TOKEN = os.environ.get("BRIDGE_TOKEN", "")
MAX_CONCURRENT = int(os.environ.get("BRIDGE_MAX_CONCURRENT", "2"))
# 一次回复最长等多久（秒）。Claude/Gemini 高思考档可能想很久。
PROMPT_TIMEOUT = int(os.environ.get("BRIDGE_PROMPT_TIMEOUT", "600"))
# 多久没有新内容就发一个 SSE 注释保活（wang-guan 单次读超时 120 秒）。
KEEPALIVE_SECONDS = 15
# 提前为每个用过的模型备好一个会话，来消息时直接用（省掉开会话、切模型的时间）
PREWARM = os.environ.get("BRIDGE_PREWARM", "1") != "0"
SPARE_MAX_AGE = 600  # 备用会话放太久就不用了，换新的

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("acp-bridge")

STOP_REASON_MAP = {
    "end_turn": "stop",
    "max_tokens": "length",
    "refusal": "content_filter",
    "cancelled": "stop",
    "max_turn_requests": "stop",
}


class AcpError(Exception):
    pass


class AcpClient:
    """管理一个常驻的 agy acp 子进程。进程挂了，下一次请求会自动重新拉起。"""

    def __init__(self):
        self._start_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._proc = None
        self._next_id = 1
        self._pending = {}  # rpc id -> {"event", "msg", "sid"}
        self._sessions = {}  # sessionId -> queue.Queue
        self.model_ids = []
        self._spares = {}  # 模型 -> (sessionId, 队列, 所属进程)
        self._warming = set()

    # ---------- 进程生命周期 ----------

    def ensure_running(self):
        with self._start_lock:
            if self._proc is not None and self._proc.poll() is None:
                return
            self._start()

    def _start(self):
        cmd = [
            AGY, "acp", "--agent", AGENT,
            "--include-default-customizations=false", "--disable-telemetry",
        ]
        log.info("启动 agy acp：%s（cwd=%s）", " ".join(cmd), WORKSPACE)
        proc = subprocess.Popen(
            cmd, cwd=WORKSPACE,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, encoding="utf-8", errors="replace", bufsize=1,
        )
        self._proc = proc
        threading.Thread(target=self._read_stdout, args=(proc,), daemon=True).start()
        threading.Thread(target=self._read_stderr, args=(proc,), daemon=True).start()
        self._call("initialize", {
            "protocolVersion": 1,
            "clientCapabilities": {
                "fs": {"readTextFile": False, "writeTextFile": False},
                "terminal": False,
            },
            "clientInfo": {"name": "wang-guan-acp-bridge", "version": "0.4.0"},
        }, timeout=60)
        log.info("agy acp 已就绪 pid=%s", proc.pid)

    def _read_stderr(self, proc):
        for line in proc.stderr:
            line = line.rstrip()
            if line:
                log.info("[agy stderr] %s", line[:500])

    def _read_stdout(self, proc):
        for line in proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                log.warning("[agy] 非 JSON 输出：%s", line[:200])
                continue
            try:
                self._dispatch(msg)
            except Exception:
                log.exception("[agy] 处理消息出错：%s", line[:300])
        code = proc.wait()
        log.error("agy acp 进程退出 code=%s，所有进行中的请求都会失败", code)
        with self._state_lock:
            if self._proc is proc:
                self._proc = None
            pending = list(self._pending.values())
            self._pending.clear()
            sessions = list(self._sessions.values())
            self._spares.clear()
        for p in pending:
            p["msg"] = {"error": {"message": f"agy acp 进程退出(code={code})"}}
            p["event"].set()
        for q in sessions:
            q.put(("dead", f"agy acp 进程退出(code={code})"))

    def _dispatch(self, msg):
        has_id = "id" in msg
        method = msg.get("method")
        if has_id and not method:
            with self._state_lock:
                p = self._pending.pop(msg["id"], None)
                q = self._sessions.get(p["sid"]) if p and p.get("sid") else None
            if p is None:
                return
            p["msg"] = msg
            p["event"].set()
            if q is not None:
                q.put(("done", msg))
            return
        if has_id and method:
            # agy 反过来问我们（比如要不要允许某个工具）。我们不给任何工具，一律拒绝。
            if method == "session/request_permission":
                log.info("[agy] 拒绝工具权限请求：%s", json.dumps(msg.get("params"), ensure_ascii=False)[:300])
                self._send({"jsonrpc": "2.0", "id": msg["id"],
                            "result": {"outcome": {"outcome": "cancelled"}}})
            else:
                self._send({"jsonrpc": "2.0", "id": msg["id"],
                            "error": {"code": -32601, "message": f"client does not support {method}"}})
            return
        if method == "session/update":
            params = msg.get("params") or {}
            with self._state_lock:
                q = self._sessions.get(params.get("sessionId"))
            if q is not None:
                q.put(("update", params.get("update") or {}))

    # ---------- JSON-RPC ----------

    def _send(self, obj):
        data = json.dumps(obj, ensure_ascii=False) + "\n"
        with self._write_lock:
            proc = self._proc
            if proc is None or proc.poll() is not None:
                raise AcpError("agy acp 进程不在运行")
            proc.stdin.write(data)
            proc.stdin.flush()

    def _register(self, sid=None):
        with self._state_lock:
            rpc_id = self._next_id
            self._next_id += 1
            entry = {"event": threading.Event(), "msg": None, "sid": sid}
            self._pending[rpc_id] = entry
        return rpc_id, entry

    def _call(self, method, params, timeout=60):
        rpc_id, entry = self._register()
        try:
            self._send({"jsonrpc": "2.0", "id": rpc_id, "method": method, "params": params})
        except Exception:
            with self._state_lock:
                self._pending.pop(rpc_id, None)
            raise
        if not entry["event"].wait(timeout):
            with self._state_lock:
                self._pending.pop(rpc_id, None)
            raise AcpError(f"{method} 等待 {timeout} 秒没有回应")
        msg = entry["msg"] or {}
        if "error" in msg:
            raise AcpError(f"{method} 出错：{json.dumps(msg['error'], ensure_ascii=False)[:300]}")
        return msg.get("result") or {}

    def notify(self, method, params):
        self._send({"jsonrpc": "2.0", "method": method, "params": params})

    # ---------- 会话 ----------

    def take_session(self, model_id):
        """优先用提前备好的会话（省掉开会话 + 切模型的几秒），用掉后在后台再备一个。"""
        self.ensure_running()
        spare = None
        with self._state_lock:
            item = self._spares.pop(model_id or "", None)
            if (item and item[2] is self._proc and self._proc is not None and self._proc.poll() is None
                    and time.monotonic() - item[3] < SPARE_MAX_AGE):
                spare = item
            elif item:
                stale = item
            else:
                stale = None
        if not spare and item:
            self.close_session(stale[0])
        if spare:
            sid, q = spare[0], spare[1]
            # 备用会话闲着时不该收到任何东西；收到了说明不干净，换新的
            if q.empty():
                self._prepare_spare_async(model_id)
                return sid, q, True
            self.close_session(sid)
        sid, q = self.open_session(model_id)
        self._prepare_spare_async(model_id)
        return sid, q, False

    def _prepare_spare_async(self, model_id):
        if not PREWARM:
            return
        key = model_id or ""
        with self._state_lock:
            if key in self._spares or key in self._warming:
                return
            self._warming.add(key)

        def work():
            try:
                sid, q = self.open_session(model_id)
                with self._state_lock:
                    old = self._spares.get(key)
                    self._spares[key] = (sid, q, self._proc, time.monotonic())
                if old:
                    self.close_session(old[0])
            except Exception as e:
                log.info("备用会话没备好（不影响使用）：%s", e)
            finally:
                with self._state_lock:
                    self._warming.discard(key)
        threading.Thread(target=work, daemon=True).start()

    def open_session(self, model_id):
        """开新会话并切到指定模型，返回 (sessionId, 更新队列)。"""
        self.ensure_running()
        result = self._call("session/new", {"cwd": WORKSPACE, "mcpServers": []}, timeout=60)
        sid = result["sessionId"]
        models = ((result.get("models") or {}).get("availableModels")) or []
        if models:
            self.model_ids = [m.get("modelId") for m in models if m.get("modelId")]
        q = queue.Queue()
        with self._state_lock:
            self._sessions[sid] = q
        if model_id:
            if self.model_ids and model_id not in self.model_ids:
                self.close_session(sid)
                raise ValueError(f"不认识的模型 {model_id}，可用：{', '.join(self.model_ids)}")
            try:
                self._call("session/set_model", {"sessionId": sid, "modelId": model_id}, timeout=30)
            except Exception:
                self.close_session(sid)
                raise
        return sid, q

    def close_session(self, sid):
        with self._state_lock:
            self._sessions.pop(sid, None)
        try:
            self._call("session/close", {"sessionId": sid}, timeout=10)
        except Exception as e:
            log.info("关闭会话 %s 没成功（不影响使用）：%s", sid, e)

    def start_prompt(self, sid, blocks):
        rpc_id, _ = self._register(sid=sid)
        try:
            self._send({"jsonrpc": "2.0", "id": rpc_id, "method": "session/prompt", "params": {
                "sessionId": sid,
                "prompt": blocks,
            }})
        except Exception:
            with self._state_lock:
                self._pending.pop(rpc_id, None)
            raise

    def cancel(self, sid):
        try:
            self.notify("session/cancel", {"sessionId": sid})
        except Exception:
            pass


acp = AcpClient()
slots = threading.BoundedSemaphore(MAX_CONCURRENT)


# ---------- 把 OpenAI messages 拼成一条提示 ----------

MAX_IMAGES = int(os.environ.get("BRIDGE_MAX_IMAGES", "6"))
MAX_IMAGE_BYTES = int(os.environ.get("BRIDGE_MAX_IMAGE_MB", "10")) * 1024 * 1024
IMAGE_MIME_BY_MAGIC = [
    (b"\x89PNG", "image/png"),
    (b"\xff\xd8\xff", "image/jpeg"),
    (b"GIF8", "image/gif"),
    (b"RIFF", "image/webp"),
    (b"BM", "image/bmp"),
]


def _guess_mime(raw, fallback="image/jpeg"):
    for magic, mime in IMAGE_MIME_BY_MAGIC:
        if raw.startswith(magic):
            return mime
    return fallback


def load_image(part):
    """把 OpenAI 风格的图片片段变成 ACP 的图片块；拿不到就返回 None。"""
    url = None
    if part.get("type") == "image_url":
        iu = part.get("image_url")
        url = iu.get("url") if isinstance(iu, dict) else iu
    elif part.get("type") in ("image", "input_image"):
        src = part.get("source")
        if isinstance(src, dict) and src.get("type") == "base64":
            return {"type": "image", "mimeType": src.get("media_type") or "image/jpeg", "data": src.get("data")}
        url = part.get("image_url") or part.get("url")
    if not isinstance(url, str) or not url:
        return None
    try:
        if url.startswith("data:"):
            header, data = url.split(",", 1)
            mime = header[5:].split(";")[0] or "image/jpeg"
            if len(data) * 3 // 4 > MAX_IMAGE_BYTES:
                log.warning("图片太大，跳过（%d 字节左右）", len(data) * 3 // 4)
                return None
            return {"type": "image", "mimeType": mime, "data": data}
        if url.startswith(("http://", "https://")):
            req = urllib.request.Request(url, headers={"User-Agent": "acp-bridge/0.4"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read(MAX_IMAGE_BYTES + 1)
                ctype = (resp.headers.get("Content-Type") or "").split(";")[0]
            if len(raw) > MAX_IMAGE_BYTES:
                log.warning("图片太大，跳过：%s", url[:120])
                return None
            mime = ctype if ctype.startswith("image/") else _guess_mime(raw)
            return {"type": "image", "mimeType": mime, "data": base64.b64encode(raw).decode()}
    except Exception as e:
        log.warning("图片读取失败，跳过：%s（%s）", url[:120], e)
    return None


def content_to_text(content, images):
    """把消息内容拼成文字；图片收集到 images 里，在文字里留一个 [图片N] 的位置标记。"""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for p in content:
            if isinstance(p, str):
                parts.append(p)
            elif isinstance(p, dict):
                kind = p.get("type")
                if kind == "text":
                    parts.append(p.get("text") or "")
                elif kind in ("image_url", "image", "input_image"):
                    images.append(p)
                    parts.append(f"[图片{len(images)}]")
        return "\n".join(x for x in parts if x)
    return str(content)


def build_prompt(messages, fns=None, must=False):
    """返回 ACP 的 prompt 块列表：一段拼好的对话文字，后面跟着图片。"""
    raw_images = []
    text = flatten_messages(messages, raw_images, fns, must)
    if not raw_images:
        return [{"type": "text", "text": text}]
    # 只带最后几张（通常是最新那条消息里的），历史里太早的图不重复发送
    first_kept = max(0, len(raw_images) - MAX_IMAGES)
    blocks = [{"type": "text", "text": text}]
    for i, part in enumerate(raw_images):
        label = f"[图片{i + 1}]"
        if i < first_kept:
            continue
        img = load_image(part)
        if img is None:
            blocks.append({"type": "text", "text": f"{label}：这张图读取失败，看不到内容。"})
            continue
        blocks.append({"type": "text", "text": f"{label}："})
        blocks.append(img)
    if first_kept:
        blocks.append({"type": "text", "text": f"（更早的 {first_kept} 张图片没有附上。）"})
    return blocks


# ---------- 工具：用固定标签"模拟"OpenAI 的 function calling ----------
# agy 的 ACP 协议没法让客户端（wang-guan）执行自定义工具，所以把工具清单写进提示，
# 让模型按 <tool_call>{...}</tool_call> 的格式写出来，这边再翻译成标准 tool_calls。

def normalize_tools(tools, tool_choice):
    """返回 (可用工具列表, 是否必须调用)。tool_choice=none 时不给工具。"""
    if not isinstance(tools, list) or tool_choice == "none":
        return [], False
    fns = []
    for t in tools:
        if not isinstance(t, dict):
            continue
        fn = t.get("function") if t.get("type", "function") == "function" else None
        if isinstance(fn, dict) and fn.get("name"):
            fns.append(fn)
    forced = None
    if isinstance(tool_choice, dict):
        forced = ((tool_choice.get("function") or {}).get("name"))
        if forced:
            fns = [f for f in fns if f["name"] == forced] or fns
    must = tool_choice == "required" or bool(forced)
    return fns, must


def tools_section(fns, must):
    lines = ["<tools>", "你可以调用下面这些工具，parameters 是参数的 JSON Schema："]
    for f in fns:
        lines.append(json.dumps({
            "name": f["name"],
            "description": f.get("description") or "",
            "parameters": f.get("parameters") or {"type": "object", "properties": {}},
        }, ensure_ascii=False))
    lines.append("</tools>")
    lines.append(
        "调用工具的规则：\n"
        "1. 要用工具时，输出 <tool_call>{\"name\": \"工具名\", \"arguments\": {参数}}</tool_call>。"
        "arguments 必须是合法 JSON，并且符合该工具的 parameters。一次可以连写多个 <tool_call>。\n"
        "2. <tool_call> 前面可以先写一句要说给对方的话，也可以不写；最后一个 <tool_call> 后面不要再写任何东西，"
        "等工具结果回来再接着说。\n"
        "3. 对话里的 <tool_result> 是工具真实执行后的结果，根据它继续回复；不要自己编造工具结果。\n"
        "4. 只能用上面列出的工具。"
        + ("这一轮必须调用工具。" if must else "不需要工具时就正常回复，不要输出 <tool_call>。")
    )
    return "\n".join(lines)


def flatten_messages(messages, images, fns=None, must=False):
    system_parts, convo = [], []
    call_names = {}  # tool_call_id -> 工具名，给工具结果标注是哪个工具
    for m in messages:
        if not isinstance(m, dict):
            continue
        role = m.get("role")
        text = content_to_text(m.get("content"), images).strip()
        if role in ("system", "developer"):
            if text:
                system_parts.append(text)
        elif role == "assistant":
            for c in m.get("tool_calls") or []:
                fn = c.get("function") or {}
                name = fn.get("name") or "?"
                call_names[c.get("id")] = name
                args = fn.get("arguments")
                try:
                    args_obj = json.loads(args) if isinstance(args, str) and args.strip() else (args or {})
                except ValueError:
                    args_obj = args
                text += ("\n" if text else "") + "<tool_call>" + json.dumps(
                    {"name": name, "arguments": args_obj}, ensure_ascii=False) + "</tool_call>"
            if text:
                convo.append(f"<assistant>\n{text}\n</assistant>")
        elif role == "tool":
            name = m.get("name") or call_names.get(m.get("tool_call_id")) or "?"
            convo.append(f'<tool_result name="{name}">\n{text or "（空）"}\n</tool_result>')
        else:
            if text:
                convo.append(f"<user>\n{text}\n</user>")
    out = []
    if system_parts:
        out.append("<system_instructions>\n" + "\n\n".join(system_parts) + "\n</system_instructions>")
    if fns:
        out.append(tools_section(fns, must))
    out.append("<conversation>\n" + "\n".join(convo) + "\n</conversation>")
    last_is_tool = bool(convo) and convo[-1].startswith("<tool_result")
    target = "根据最新的 <tool_result> 继续" if last_is_tool else "回复最后一条 user 消息"
    out.append(
        f"按照 system_instructions 扮演 assistant，接着上面的对话，{target}。"
        "只输出 assistant 这一次要说的话本身（需要时加上 <tool_call>）：不要加 <assistant> 标签，"
        "不要复述对话，不要解释你在做什么。"
    )
    return "\n\n".join(out)


_TOOL_CALL_RE = re.compile(r"<tool_call>\s*(.*?)\s*(?:</tool_call>|$)", re.DOTALL)


def _loose_json(raw):
    raw = raw.strip()
    if raw.startswith("```"):
        raw = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw)
    try:
        return json.loads(raw)
    except ValueError:
        start, end = raw.find("{"), raw.rfind("}")
        if start != -1 and end > start:
            return json.loads(raw[start:end + 1])
        raise


def parse_tool_calls(text, fns):
    """从模型输出里拆出 (正文, tool_calls)。认不出的调用会丢掉并记日志，不会把标签漏给对方。"""
    if "<tool_call>" not in text:
        return text, []
    known = {f["name"] for f in fns}
    first = text.find("<tool_call>")
    content = text[:first].strip()
    calls = []
    for raw in _TOOL_CALL_RE.findall(text[first:]):
        try:
            obj = _loose_json(raw)
            name = obj.get("name")
            args = obj.get("arguments", obj.get("parameters", {}))
            if isinstance(args, str):
                args = _loose_json(args) if args.strip() else {}
        except Exception as e:
            log.warning("工具调用格式不对，丢弃：%r（%s）", raw[:200], e)
            continue
        if name not in known:
            log.warning("模型想调用不存在的工具 %r，丢弃", name)
            continue
        calls.append({
            "id": "call_" + uuid.uuid4().hex[:24],
            "type": "function",
            "function": {"name": name, "arguments": json.dumps(args, ensure_ascii=False)},
        })
    return content, calls


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "acp-bridge/0.4"

    def log_message(self, fmt, *args):
        log.info("%s %s", self.address_string(), fmt % args)

    def _json(self, status, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _error(self, status, message, kind="invalid_request_error"):
        self._json(status, {"error": {"message": message, "type": kind}})

    def _authorized(self):
        got = self.headers.get("Authorization", "")
        if got.startswith("Bearer "):
            got = got[7:]
        else:
            got = self.headers.get("x-api-key", "")
        return hmac.compare_digest(got.encode(), TOKEN.encode())

    def do_GET(self):
        if not self._authorized():
            return self._error(401, "token 不对", "authentication_error")
        if self.path.rstrip("/") in ("/v1/models", "/models"):
            if not acp.model_ids:
                try:
                    sid, _ = acp.open_session(None)
                    acp.close_session(sid)
                except Exception as e:
                    return self._error(502, f"读取模型列表失败：{e}", "upstream_error")
            now = int(time.time())
            return self._json(200, {"object": "list", "data": [
                {"id": mid, "object": "model", "created": now, "owned_by": "antigravity"}
                for mid in acp.model_ids
            ]})
        if self.path.rstrip("/") in ("", "/health"):
            return self._json(200, {"ok": True})
        return self._error(404, "没有这个地址")

    def do_POST(self):
        if not self._authorized():
            return self._error(401, "token 不对", "authentication_error")
        if self.path.rstrip("/") not in ("/v1/chat/completions", "/chat/completions"):
            return self._error(404, "没有这个地址")
        try:
            length = int(self.headers.get("Content-Length") or 0)
            req = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            return self._error(400, "请求体不是合法 JSON")
        messages = req.get("messages")
        if not isinstance(messages, list) or not messages:
            return self._error(400, "messages 不能为空")
        model = (req.get("model") or "").strip()
        stream = bool(req.get("stream"))
        fns, must = normalize_tools(req.get("tools"), req.get("tool_choice"))

        if not slots.acquire(timeout=120):
            return self._error(429, "同时进行的对话太多了，稍后再试", "rate_limit_error")
        sid = None
        try:
            t0 = time.monotonic()
            try:
                sid, q, warm = acp.take_session(model or None)
            except ValueError as e:
                return self._error(400, str(e))
            except Exception as e:
                log.exception("开会话失败")
                return self._error(502, f"agy 开会话失败：{e}", "upstream_error")

            prompt = build_prompt(messages, fns, must)
            n_img = sum(1 for b in prompt if b.get("type") == "image")
            log.info("会话 %s 模型=%s 提示长度=%d 字 图片=%d 工具=%d stream=%s 会话就绪%.1f秒(%s)",
                     sid, model or "默认", len(prompt[0]["text"]), n_img, len(fns), stream,
                     time.monotonic() - t0, "备用" if warm else "现开")
            try:
                acp.start_prompt(sid, prompt)
            except Exception as e:
                return self._error(502, f"发送提示失败：{e}", "upstream_error")

            self._t0 = t0
            if stream:
                self._stream_reply(sid, q, model, fns)
            else:
                self._plain_reply(sid, q, model, fns)
        finally:
            if sid:
                acp.close_session(sid)
            slots.release()

    # 读 agy 的更新，产出 ("text"|"thought", 字符串)、("ping", None)、("end", 结束原因, usage)
    def _events(self, sid, q):
        deadline = time.monotonic() + PROMPT_TIMEOUT
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                acp.cancel(sid)
                raise AcpError(f"等了 {PROMPT_TIMEOUT} 秒还没回复完")
            try:
                kind, payload = q.get(timeout=min(KEEPALIVE_SECONDS, left))
            except queue.Empty:
                yield ("ping", None)
                continue
            if kind == "dead":
                raise AcpError(payload)
            if kind == "done":
                if "error" in payload:
                    raise AcpError(json.dumps(payload["error"], ensure_ascii=False)[:300])
                result = payload.get("result") or {}
                yield ("end", result.get("stopReason") or "end_turn", result.get("usage") or {})
                return
            update = payload
            su = update.get("sessionUpdate")
            if su in ("agent_message_chunk", "agent_thought_chunk"):
                content = update.get("content") or {}
                text = content.get("text") if isinstance(content, dict) else None
                if text:
                    yield ("text" if su == "agent_message_chunk" else "thought", text)

    @staticmethod
    def _usage(u):
        if not u:
            return None
        return {
            "prompt_tokens": u.get("inputTokens", 0),
            "completion_tokens": u.get("outputTokens", 0),
            "total_tokens": u.get("totalTokens", 0),
        }

    def _stream_reply(self, sid, q, model, fns):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        cid = "chatcmpl-" + uuid.uuid4().hex
        created = int(time.time())

        def chunk(delta, finish=None):
            return {"id": cid, "object": "chat.completion.chunk", "created": created, "model": model,
                    "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}

        def write(raw):
            self.wfile.write(raw.encode("utf-8"))
            self.wfile.flush()

        def send(obj):
            write("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n")

        # 带工具时：正文照样边写边发，只扣住末尾"可能是 <tool_call> 开头"的几个字；
        # 一旦真看到 <tool_call>，后面的全部攒起来，结束时再拆成工具调用。
        tag = "<tool_call>"
        pending_text = ""   # 还没发出去的正文
        tool_part = None    # 从 <tool_call> 开始攒的部分
        first_at = None

        def emit_text(t):
            nonlocal first_at
            if t:
                if first_at is None:
                    first_at = time.monotonic()
                send(chunk({"content": t}))

        try:
            send(chunk({"role": "assistant", "content": ""}))
            for ev in self._events(sid, q):
                if ev[0] == "ping":
                    write(": ping\n\n")
                elif ev[0] == "text":
                    if not fns:
                        emit_text(ev[1])
                    elif tool_part is not None:
                        tool_part += ev[1]
                    else:
                        pending_text += ev[1]
                        idx = pending_text.find(tag)
                        if idx != -1:
                            emit_text(pending_text[:idx])
                            tool_part, pending_text = pending_text[idx:], ""
                        else:
                            keep = 0
                            for k in range(min(len(tag) - 1, len(pending_text)), 0, -1):
                                if pending_text.endswith(tag[:k]):
                                    keep = k
                                    break
                            emit_text(pending_text[:len(pending_text) - keep])
                            pending_text = pending_text[len(pending_text) - keep:]
                elif ev[0] == "thought":
                    if first_at is None:
                        first_at = time.monotonic()
                    send(chunk({"reasoning_content": ev[1]}))
                elif ev[0] == "end":
                    finish = STOP_REASON_MAP.get(ev[1], "stop")
                    if fns:
                        emit_text(pending_text)
                        calls = parse_tool_calls(tool_part, fns)[1] if tool_part else []
                        if tool_part and not calls:
                            log.warning("会话 %s 模型写了 <tool_call> 但一个都没认出来", sid)
                        for i, c in enumerate(calls):
                            send(chunk({"tool_calls": [dict(c, index=i)]}))
                        if calls:
                            finish = "tool_calls"
                            log.info("会话 %s 调用工具：%s", sid, [c["function"]["name"] for c in calls])
                    send(chunk({}, finish))
                    usage = self._usage(ev[2])
                    if usage:
                        send({"id": cid, "object": "chat.completion.chunk", "created": created,
                              "model": model, "choices": [], "usage": usage})
                    write("data: [DONE]\n\n")
                    t0 = getattr(self, "_t0", None) or time.monotonic()
                    log.info("会话 %s 完成 stop=%s 首字%s 总耗时%.1f秒 usage=%s", sid, ev[1],
                             f"{first_at - t0:.1f}秒" if first_at else "无",
                             time.monotonic() - t0, usage)
        except (BrokenPipeError, ConnectionResetError):
            log.warning("会话 %s：对方提前断开，取消这次生成", sid)
            acp.cancel(sid)
        except Exception as e:
            # 不发 [DONE]，wang-guan 会识别成"流式中途断开"
            log.error("会话 %s 中途出错：%s", sid, e)
            acp.cancel(sid)

    def _plain_reply(self, sid, q, model, fns):
        text, thought = [], []
        try:
            for ev in self._events(sid, q):
                if ev[0] == "text":
                    text.append(ev[1])
                elif ev[0] == "thought":
                    thought.append(ev[1])
                elif ev[0] == "end":
                    content, calls = parse_tool_calls("".join(text), fns) if fns else ("".join(text), [])
                    finish = "tool_calls" if calls else STOP_REASON_MAP.get(ev[1], "stop")
                    msg = {"role": "assistant", "content": content or (None if calls else "")}
                    if calls:
                        msg["tool_calls"] = calls
                        log.info("会话 %s 调用工具：%s", sid, [c["function"]["name"] for c in calls])
                    if thought:
                        msg["reasoning_content"] = "".join(thought)
                    body = {
                        "id": "chatcmpl-" + uuid.uuid4().hex, "object": "chat.completion",
                        "created": int(time.time()), "model": model,
                        "choices": [{"index": 0, "message": msg, "finish_reason": finish}],
                    }
                    usage = self._usage(ev[2])
                    if usage:
                        body["usage"] = usage
                    return self._json(200, body)
        except Exception as e:
            log.error("会话 %s 出错：%s", sid, e)
            acp.cancel(sid)
            return self._error(502, f"agy 回复失败：{e}", "upstream_error")


def main():
    if len(TOKEN) < 16:
        log.error("没有设置 BRIDGE_TOKEN（至少 16 个字符），拒绝启动")
        sys.exit(1)
    try:
        acp.ensure_running()
    except Exception:
        log.exception("首次启动 agy acp 失败，先照常监听，下次请求时会重试")
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True
    log.info("acp-bridge 监听 http://%s:%d  agent=%s", HOST, PORT, AGENT)
    server.serve_forever()


if __name__ == "__main__":
    main()
