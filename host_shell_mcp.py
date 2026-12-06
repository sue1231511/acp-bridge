#!/usr/bin/env python3
"""host-shell：在服务器本机执行命令的 MCP 服务（Streamable HTTP，只回 JSON，不用 SSE）。

跑在宿主机上（systemd），只监听 Docker 内网地址，给 mcphub 当一个远程 MCP。
工具：
- run_command：用 bash 执行一条命令，返回退出码和输出（stdout、stderr 合在一起）
- write_file：把内容原样写进文件（改代码、写配置用，免得命令里转义出错）

只用 Python 标准库。每次调用都会记进日志：journalctl -u host-shell
"""
import hmac
import json
import logging
import os
import signal
import subprocess
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = os.environ.get("SHELL_HOST", "127.0.0.1")
PORT = int(os.environ.get("SHELL_PORT", "8792"))
TOKEN = os.environ.get("SHELL_TOKEN", "")
DEFAULT_CWD = os.environ.get("SHELL_CWD", "/root")
DEFAULT_TIMEOUT = 120
MAX_TIMEOUT = 900
MAX_OUTPUT = int(os.environ.get("SHELL_MAX_OUTPUT", "30000"))  # 输出太长就掐掉中间
MAX_BODY = 5 * 1024 * 1024
VERSION = "0.1.0"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
log = logging.getLogger("host-shell")

TOOLS = [
    {
        "name": "run_command",
        "description": (
            "在服务器本机（root）用 bash 执行一条命令，返回退出码和输出（stdout 与 stderr 合并）。"
            "可以用管道、&&、heredoc。不要执行交互式命令（如 vim、top、不带 -n 的 journalctl -f），会卡到超时。"
            "输出太长会掐掉中间部分，建议配合 head、tail、grep。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "要执行的 bash 命令"},
                "cwd": {"type": "string", "description": f"工作目录，默认 {DEFAULT_CWD}"},
                "timeout": {"type": "integer", "description": f"超时秒数，默认 {DEFAULT_TIMEOUT}，最大 {MAX_TIMEOUT}"},
            },
            "required": ["command"],
        },
    },
    {
        "name": "write_file",
        "description": "把 content 原样写进服务器上的文件（会自动建好上级目录）。append=true 时追加到末尾，否则覆盖。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "绝对路径"},
                "content": {"type": "string", "description": "文件内容"},
                "append": {"type": "boolean", "description": "是否追加，默认覆盖"},
            },
            "required": ["path", "content"],
        },
    },
]


def _clip(text):
    if len(text) <= MAX_OUTPUT:
        return text
    half = MAX_OUTPUT // 2
    return text[:half] + f"\n\n……（中间省略 {len(text) - MAX_OUTPUT} 个字符）……\n\n" + text[-half:]


def run_command(args):
    command = args.get("command")
    if not isinstance(command, str) or not command.strip():
        return "command 不能为空", True
    cwd = args.get("cwd") or DEFAULT_CWD
    try:
        timeout = int(args.get("timeout") or DEFAULT_TIMEOUT)
    except (TypeError, ValueError):
        timeout = DEFAULT_TIMEOUT
    timeout = max(1, min(timeout, MAX_TIMEOUT))
    if not os.path.isdir(cwd):
        return f"工作目录不存在：{cwd}", True
    t0 = time.monotonic()
    log.info("执行 cwd=%s timeout=%s：%s", cwd, timeout, command[:500])
    proc = subprocess.Popen(
        ["bash", "-c", command], cwd=cwd,
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    timed_out = False
    try:
        out, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        out, _ = proc.communicate()
    text = (out or b"").decode("utf-8", errors="replace")
    elapsed = time.monotonic() - t0
    code = proc.returncode
    log.info("结束 exit=%s 用时%.1f秒 输出%d字%s", code, elapsed, len(text), " 超时" if timed_out else "")
    head = f"[退出码 {code}，用时 {elapsed:.1f} 秒" + (f"，超过 {timeout} 秒被强制结束" if timed_out else "") + "]\n"
    return head + _clip(text), (timed_out or code != 0)


def write_file(args):
    path, content = args.get("path"), args.get("content")
    if not isinstance(path, str) or not path.startswith("/"):
        return "path 必须是绝对路径", True
    if not isinstance(content, str):
        return "content 必须是字符串", True
    mode = "a" if args.get("append") else "w"
    try:
        os.makedirs(os.path.dirname(path) or "/", exist_ok=True)
        with open(path, mode, encoding="utf-8") as f:
            f.write(content)
    except Exception as e:
        log.warning("写文件失败 %s：%s", path, e)
        return f"写入失败：{e}", True
    log.info("写文件 %s（%s，%d 字）", path, "追加" if mode == "a" else "覆盖", len(content))
    return f"已{'追加' if mode == 'a' else '写入'} {len(content.encode('utf-8'))} 字节到 {path}", False


HANDLERS = {"run_command": run_command, "write_file": write_file}


def handle_rpc(msg):
    """处理一条 JSON-RPC 消息；通知返回 None。"""
    method = msg.get("method")
    rid = msg.get("id")
    params = msg.get("params") or {}
    if rid is None:
        return None  # notifications/initialized 等通知，不用回
    if method == "initialize":
        result = {
            "protocolVersion": params.get("protocolVersion") or "2025-06-18",
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "host-shell", "version": VERSION},
            "instructions": "在服务器本机执行命令。改动前先查看，破坏性操作先跟用户确认。",
        }
    elif method == "ping":
        result = {}
    elif method == "tools/list":
        result = {"tools": TOOLS}
    elif method == "tools/call":
        name = params.get("name")
        fn = HANDLERS.get(name)
        if fn is None:
            return {"jsonrpc": "2.0", "id": rid, "error": {"code": -32602, "message": f"没有这个工具：{name}"}}
        try:
            text, is_error = fn(params.get("arguments") or {})
        except Exception as e:
            log.exception("工具 %s 出错", name)
            text, is_error = f"执行出错：{e}", True
        result = {"content": [{"type": "text", "text": text}], "isError": bool(is_error)}
    else:
        return {"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": f"不支持 {method}"}}
    return {"jsonrpc": "2.0", "id": rid, "result": result}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = f"host-shell/{VERSION}"

    def log_message(self, fmt, *args):
        pass  # 请求本身不刷日志，只记执行了什么

    def _send(self, status, obj=None, extra=None):
        body = b"" if obj is None else json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        if obj is not None:
            self.send_header("Content-Type", "application/json; charset=utf-8")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _authorized(self):
        got = self.headers.get("Authorization", "")
        got = got[7:] if got.startswith("Bearer ") else self.headers.get("x-api-key", "")
        return bool(TOKEN) and hmac.compare_digest(got.encode(), TOKEN.encode())

    def do_GET(self):
        if self.path.rstrip("/") == "/health":
            return self._send(200, {"ok": True})
        # 不提供服务端推送的 SSE 流
        return self._send(405, {"error": "只支持 POST"}, {"Allow": "POST"})

    def do_DELETE(self):
        return self._send(200 if self._authorized() else 401)

    def do_POST(self):
        # 先把请求体读完，否则提前返回时剩下的内容会被当成下一个请求
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_BODY:
            self.close_connection = True
            return self._send(413, {"error": "请求太大"}, {"Connection": "close"})
        raw = self.rfile.read(length) if length else b""
        if not self._authorized():
            log.warning("拒绝未授权请求，来自 %s", self.client_address[0])
            return self._send(401, {"error": "unauthorized"})
        if self.path.split("?")[0].rstrip("/") not in ("/mcp", ""):
            return self._send(404, {"error": "没有这个地址"})
        try:
            payload = json.loads(raw or b"null")
        except ValueError:
            return self._send(400, {"jsonrpc": "2.0", "id": None,
                                    "error": {"code": -32700, "message": "不是合法 JSON"}})
        extra = {"Mcp-Session-Id": self.headers.get("Mcp-Session-Id") or "host-shell"}
        if isinstance(payload, list):
            replies = [r for r in (handle_rpc(m) for m in payload if isinstance(m, dict)) if r]
            return self._send(200, replies, extra) if replies else self._send(202, None, extra)
        if not isinstance(payload, dict):
            return self._send(400, {"error": "请求格式不对"})
        reply = handle_rpc(payload)
        return self._send(200, reply, extra) if reply else self._send(202, None, extra)


def main():
    if len(TOKEN) < 24:
        log.error("没有设置 SHELL_TOKEN（至少 24 个字符），拒绝启动")
        sys.exit(1)
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True
    log.info("host-shell %s 监听 http://%s:%d/mcp", VERSION, HOST, PORT)
    server.serve_forever()


if __name__ == "__main__":
    main()
