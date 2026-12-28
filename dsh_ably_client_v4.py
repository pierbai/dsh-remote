#!/usr/bin/env python3
"""dsh_ably_client_v4.py — Mac 侧本地代理（Ably 中继，SSE 响应订阅版）。

v3 -> v4 (2026-12-01):
  - 响应频道 dsh-resp 从 0.5s REST 轮询改为 SSE 长连接增量订阅。
    轮询模式下每次 poll 重读频道窗口内全部消息（桥 30s 心跳 + 响应），
    每条被重复计费 ~120-240 次，是 Mac 侧 Ably 月度额度的主要浪费。
    SSE 每条消息只投递一次（Last-Event-ID 恢复，不重读历史）。
  - 40112 (account blocked, message limits exceeded) 额度耗尽识别：
    每 300s 重试一次，单行日志（不刷屏）。
  - 保留 v3 的全部可靠性资产：轮询线程 catch BaseException 永不死 +
    poller_supervisor 看护线程（30s 检查，死了就拉起）+ 请求 thinking 剥离。
  - 2026-12-21 (v4.1): 请求体不再 gzip 压缩（网关对解压比 >200x 的请求回 413）。
    大请求改由 v2 分片（40000 字符/片）承载，实测 2MB 纯文本网关可直接接受。
  - SSE 属于"永不退出"的长连接循环；supervisor 看到线程活着即健康。
    SSE 不可用（如公司代理断）会自动重连，重连间隙请求端会 504 超时，
    与 v3 轮询失败时的表现一致。
  - 2026-12-28 (v4.2): 请求分片 8 路并行发布（串行 ~530ms/片 → 并行 ~105ms/片）。
  - 2026-12-28 (v4.2): 请求体 gzip 回归但带压缩比闸门：raw/comp ≤ 50x 才发
    gzip（实测网关 200x 是 413 阈值）；超限则发纯 JSON 走 v2 分片。
  - 2026-12-28 (v4.3): 响应真流式 —— 请求 envelope 带 "stream":1，桥以
    {"__s":1,"id","i","d":base64(gzip(SSE bytes)),"z":1} 增量推送，首条带
    st/h，末条 {"e":1}。本客户端边收边以 HTTP chunked 写给 DSH，首 token
    不再等整个回答结束。桥若仍是旧版（无 __s），自动回退到 v2 整包路径。

线协议（消息 data 字段是 JSON 字符串）— 与 v2/v3 完全相同:
  v1: response {"id","status","headers","body_b64"}
  v2: gzip+base64 envelope 分片 {"__v":2,"id","i","n","d"}
  心跳 {"__hb":2} 由 ZBook 桥每 30s 发出（v3 桥继续发，暂停于封额期）。

环境变量（可选，便于本机自测）:
  ABLY_KEY, ABLY_CH_REQ, ABLY_CH_RESP, ABLY_PORT, RELAY_TIMEOUT
"""
import base64
import gzip
import http.client
import http.server
import json
import os
import queue as queue_mod
import threading
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

ABLY_KEY = os.environ.get(
    "ABLY_KEY",
    "OqFv1g.0TNSMQ:iYNFmDSogB4GlqqofDf-TZBWF076rCEFzqKV6NYpAd4")
CH_REQ = os.environ.get("ABLY_CH_REQ", "dsh-req")
CH_RESP = os.environ.get("ABLY_CH_RESP", "dsh-resp")
LISTEN_HOST = "127.0.0.1"
LISTEN_PORT = int(os.environ.get("ABLY_PORT", "8787"))
REQUEST_TIMEOUT = float(os.environ.get("RELAY_TIMEOUT", "600"))

V1_MAX = 60000      # envelope bytes that still fit in one Ably message
CHUNK = 40000       # base64 characters per v2 message (~40 KB on the wire)
HB_TTL = 360.0      # bridge heartbeats every 120s now; 3-beat tolerance
GZIP_MIN = 40000    # compress JSON request bodies at least this large
PARALLEL_CHUNKS = 8 # parallel chunk publishes (sequential = ~530ms/chunk; 8x -> ~105ms)
                    # measured 2026-12-28: 139-chunk request 75s -> 15s TTFT
SSE_TIMEOUT = 90.0  # SSE read timeout (Ably keepalives arrive well within)
QUOTA_RETRY = 300.0 # seconds between retries while quota-blocked (40112)

LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        "dsh_ably_client.log")

_ABLY_AUTH = base64.b64encode(ABLY_KEY.encode()).decode()

_responses = {}          # id -> response envelope
_resp_lock = threading.Lock()
_chunks = {}             # id -> {"n": int, "parts": {i: str}}
_chunks_lock = threading.Lock()
_streams = {}            # id -> _StreamSlot  (v4.3 incremental __s responses)
_streams_lock = threading.Lock()


class _StreamSlot:
    """Inbox for one in-flight streaming response (v4.3).

    `q` yields parts in publish order; `next_i` reorders by the bridge's "i"
    field in case Ably redelivers a message late (defensive)."""
    __slots__ = ("q", "next_i", "pending", "final", "status", "headers")

    def __init__(self):
        self.q = queue_mod.Queue()
        self.next_i = 0
        self.pending = {}
        self.final = False
        self.status = None
        self.headers = None


def _stream_msg(obj):
    """If obj is a __s message for a request we are waiting on, enqueue it."""
    rid = obj.get("id")
    if not rid:
        return True
    with _streams_lock:
        slot = _streams.get(rid)
    if slot is not None:
        slot.q.put(obj)
    return True
_bridge_seen = [0.0]
_poller_thread = None     # handle for the supervisor
_quota_blocked = [False] # shared with request path (for nicer 502 messages)

# home network usually has no proxy; honoured if present (e.g. hotel wifi)
_PROXY_RAW = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
if _PROXY_RAW:
    _PU = urllib.parse.urlsplit(_PROXY_RAW)
    _PROXY_HOST, _PROXY_PORT = _PU.hostname, _PU.port
    _PROXY_USER = urllib.parse.unquote(_PU.username or "")
    _PROXY_PASS = urllib.parse.unquote(_PU.password or "")
    _PROXY_AUTH = base64.b64encode(
        (_PROXY_USER + ":" + _PROXY_PASS).encode()).decode()
else:
    _PROXY_HOST = _PROXY_PORT = _PROXY_AUTH = None


def log(msg):
    line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    print(line, flush=True)
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def ably_request(method, path, body=None, timeout=20):
    """HTTPS to rest.ably.io (honours HTTPS_PROXY / HTTP_PROXY if set)."""
    if _PROXY_HOST:
        conn = http.client.HTTPSConnection(_PROXY_HOST, _PROXY_PORT, timeout=timeout)
        conn.set_tunnel("rest.ably.io", 443,
                        headers={"Proxy-Authorization": "Basic " + _PROXY_AUTH})
    else:
        conn = http.client.HTTPSConnection("rest.ably.io", 443, timeout=timeout)
    conn.request(method, path,
                 body=json.dumps(body) if body is not None else None,
                 headers={"Host": "rest.ably.io",
                          "Authorization": "Basic " + _ABLY_AUTH,
                          "Content-Type": "application/json"})
    r = conn.getresponse()
    data = r.read()
    conn.close()
    return r.status, data


def open_sse(path, timeout=SSE_TIMEOUT):
    """Open the Ably SSE long-lived stream (via proxy if one is configured).

    Raises OSError with status+body on non-200 so callers can detect 40112."""
    if _PROXY_HOST:
        conn = http.client.HTTPSConnection(_PROXY_HOST, _PROXY_PORT, timeout=timeout)
        conn.set_tunnel("rest.ably.io", 443,
                        headers={"Proxy-Authorization": "Basic " + _PROXY_AUTH})
    else:
        conn = http.client.HTTPSConnection("rest.ably.io", 443, timeout=timeout)
    conn.request("GET", path, headers={"Host": "rest.ably.io",
                                        "Authorization": "Basic " + _ABLY_AUTH,
                                        "Accept": "text/event-stream"})
    r = conn.getresponse()
    if r.status != 200:
        body = r.read(300)
        conn.close()
        raise OSError(f"SSE open -> HTTP {r.status}: {body}")
    return conn, r


def publish(channel, data):
    st, _ = ably_request(
        "POST", f"/channels/{channel}/messages",
        [{"name": "m", "data": data}])
    return st


def encode_parts(envelope):
    """gzip + base64 an envelope and split it into <= CHUNK char pieces."""
    raw = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
    b64 = base64.b64encode(gzip.compress(raw, 6)).decode("ascii")
    parts = [b64[i:i + CHUNK] for i in range(0, len(b64), CHUNK)]
    return parts or [""]


def decode_parts(parts):
    b64 = "".join(parts)
    return json.loads(gzip.decompress(base64.b64decode(b64)))


def collect_v2(obj):
    """Accumulate one v2 chunk; return the envelope once it is complete."""
    rid, i, n, d = obj.get("id"), obj.get("i"), obj.get("n"), obj.get("d")
    if not rid or not isinstance(i, int) or not isinstance(n, int):
        return None
    with _chunks_lock:
        slot = _chunks.setdefault(rid, {"n": n, "parts": {}})
        slot["parts"][i] = d or ""
        if len(slot["parts"]) < slot["n"]:
            return None
        parts = [slot["parts"].get(k, "") for k in range(slot["n"])]
        _chunks.pop(rid, None)
    try:
        return decode_parts(parts)
    except (OSError, ValueError, TypeError) as e:
        log(f"v2 decode failed for {rid}: {e}")
        return None


def _is_quota_error(text):
    return "40112" in text or "message limits exceeded" in text


def handle_event(text):
    """Parse one SSE event payload (a JSON envelope) into _responses."""
    try:
        envelope = json.loads(text)
    except (ValueError, TypeError):
        return
    msgs = envelope.get("messages") if isinstance(envelope, dict) else None
    if msgs is None:
        msgs = [envelope] if isinstance(envelope, dict) else []
    for msg in msgs:
        if not isinstance(msg, dict):
            continue
        try:
            obj = json.loads(msg.get("data", "{}"))
        except (ValueError, TypeError):
            continue
        if obj.get("__hb"):
            if not _bridge_seen[0]:
                log("bridge v2 heartbeat seen; chunked mode enabled")
            _bridge_seen[0] = time.time()
            continue
        if obj.get("__s"):
            _stream_msg(obj)
            continue
        if obj.get("__v") == 2:
            res = collect_v2(obj)
            if res:
                with _resp_lock:
                    _responses[res.get("id")] = res
            continue
        rid = obj.get("id")
        if rid:
            with _resp_lock:
                _responses[rid] = obj


def response_poller():
    """Background thread: SSE-subscribe to dsh-resp, deliver into _responses.

    Never exits (all exceptions caught), supervisor restarts it if it ever
    dies anyway. Reconnects with Last-Event-ID so no message is lost or
    re-processed. 40112 quota blocks are retried every 300s.
    """
    last_event_id = None
    errors = 0
    while True:
        conn = resp = None
        try:
            q = f"/sse?channels={urllib.parse.quote(CH_RESP)}&v=1.2"
            if last_event_id:
                q += f"&lastEventId={urllib.parse.quote(last_event_id)}"
            conn, resp = open_sse(q)
            errors = 0
            if _quota_blocked[0]:
                _quota_blocked[0] = False
                log("quota restored; sse resumed")
            log(f"{CH_RESP}: SSE stream open")
            event_type = None
            data_lines = []
            for raw in resp:
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if not line:
                    if event_type is not None or data_lines:
                        text = "\n".join(data_lines)
                        try:
                            handle_event(text)
                        except Exception as e:
                            log(f"event handler error: {e}")
                    event_type, data_lines = None, []
                    continue
                if line.startswith(":"):
                    continue  # keepalive comment
                if line.startswith("event:"):
                    event_type = line[6:].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[5:].lstrip())
                elif line.startswith("id:"):
                    new_id = line[3:].strip()
                    if new_id:
                        last_event_id = new_id
        except BaseException as e:  # noqa: BLE001 — must never die (v3 lesson)
            msg = str(e)
            if _is_quota_error(msg):
                if not _quota_blocked[0]:
                    _quota_blocked[0] = True
                    log("quota-blocked (40112, message limits exceeded); "
                        f"retrying every {QUOTA_RETRY:.0f}s")
                time.sleep(QUOTA_RETRY)
                continue
            log(f"sse error ({type(e).__name__}): {msg[:200]}")
            time.sleep(min(30.0, 1.5 * (errors := errors + 1)))
            continue
        finally:
            try:
                if conn:
                    conn.close()
            except OSError:
                pass
        time.sleep(min(30.0, 1.5 * errors))


def poller_supervisor():
    """v3 (2026-11-18 incident): watch the poller; restart if it dies.

    The SSE loop catches BaseException, and this supervisor is belt+braces.
    """
    global _poller_thread
    while True:
        time.sleep(30)
        if _poller_thread is None or not _poller_thread.is_alive():
            log("POLLER DIED — supervisor restarting it")
            _poller_thread = threading.Thread(target=response_poller, daemon=True)
            _poller_thread.start()


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        log(f"{self.address_string()} {fmt % args}")

    def _fail(self, status, message):
        msg = json.dumps({"error": {"message": message,
                                     "type": "client_error"}}).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(msg)))
        self.end_headers()
        self.wfile.write(msg)

    def _proxy(self, method):
        length = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(length) if length else b""
        rid = uuid.uuid4().hex[:12]
        headers = {k: v for k, v in self.headers.items()}
        # `thinking` is stripped here (gateway bug #1) before chunking.
        if raw and len(raw) >= GZIP_MIN:
            try:
                obj = json.loads(raw)
            except (ValueError, TypeError):
                obj = None
            if isinstance(obj, dict):
                obj.pop("thinking", None)
                norm = json.dumps(obj, separators=(",", ":")).encode("utf-8")
                # 2026-12-28 (v4.2): guarded gzip. The gateway rejects bodies
                # whose decompressed size is >200x their wire size ("Request
                # body expands more than 200 times when decoded", HTTP 413).
                # Measured: 30.8x passes, 282.5x fails. Compress only when the
                # ratio stays <= 50x (4x headroom); otherwise send plain JSON
                # through the v2 chunked protocol (always safe).
                comp = gzip.compress(norm, 6)
                ratio = len(norm) / max(1, len(comp))
                if ratio <= 50.0:
                    raw = comp
                    headers["content-encoding"] = "gzip"
                    log(f"gzip request body {len(norm)}B -> {len(comp)}B "
                        f"({ratio:.1f}x)")
                else:
                    raw = norm
                    log(f"gzip skipped: ratio {ratio:.1f}x > 50x (would risk 413)")
        envelope = {
            "id": rid,
            "method": method,
            "path": self.path,
            "headers": headers,
            "body_b64": base64.b64encode(raw).decode() if raw else None,
            # v4.3: ask the bridge to stream SSE responses back as __s messages
            # (incremental). Old bridges ignore this extra field.
            "stream": 1,
        }
        use_v2 = (time.time() - _bridge_seen[0]) < HB_TTL

        # v4.3: register the streaming inbox BEFORE publishing the request,
        # so no __s message can arrive before the slot exists.
        slot = _StreamSlot()
        with _streams_lock:
            _streams[rid] = slot
        try:
            self._send_request_and_relay(rid, slot, method, envelope, use_v2, raw, headers)
        finally:
            with _streams_lock:
                _streams.pop(rid, None)

    def _send_request_and_relay(self, rid, slot, method, envelope, use_v2, raw, headers):
        """Publish the request (v2 parallel or v1), then relay the response."""
        if use_v2:
            parts = encode_parts(envelope)
            n = len(parts)
            # Parallel chunk publish (2026-12-28): sequential REST publishes
            # cost ~530ms each; a 139-chunk request burned ~75s of TTFT on
            # upload alone. 8 concurrent workers measured ~105ms/chunk
            # (5x faster). Order-independent: chunks carry (i, n) and the
            # bridge reassembles by index.
            failed = None
            if n > 1:
                with ThreadPoolExecutor(max_workers=min(PARALLEL_CHUNKS, n)) as ex:
                    futs = {ex.submit(publish, CH_REQ, json.dumps(
                        {"__v": 2, "id": rid, "i": i, "n": n, "d": part},
                        separators=(",", ":"))): i for i, part in enumerate(parts)}
                    for fut in as_completed(futs):
                        try:
                            st = fut.result()
                        except OSError as e:
                            failed = failed or f"publish error {e}"
                            continue
                        if st not in (200, 201):
                            failed = failed or st
            else:
                st = publish(CH_REQ, json.dumps(
                    {"__v": 2, "id": rid, "i": 0, "n": 1, "d": parts[0]},
                    separators=(",", ":")))
                if st not in (200, 201):
                    failed = st
            if failed is not None:
                if failed == 401:
                    self._fail(502, "ably publish refused (quota blocked? see client log)")
                else:
                    self._fail(502, f"ably publish failed: {failed}")
                return
            log(f"sent {rid} ({len(raw)}B request, {n} chunk(s))")
        else:
            data = json.dumps(envelope, separators=(",", ":"))
            if len(data) > V1_MAX:
                log(f"request {rid} is {len(data)}B but bridge v2 heartbeat "
                    f"not seen; sending v1 anyway (may 413)")
            st = publish(CH_REQ, data)
            if st not in (200, 201):
                if st == 401:
                    self._fail(502, "ably publish refused (quota blocked? see client log)")
                else:
                    self._fail(502, f"ably publish failed: {st}")
                return

        deadline = time.time() + REQUEST_TIMEOUT
        result = None
        started = False
        final = False
        while time.time() < deadline:
            with _resp_lock:
                result = _responses.pop(rid, None)
            if result is not None:
                break
            try:
                cur = slot.q.get(timeout=0.3)
            except queue_mod.Empty:
                continue
            deadline = time.time() + REQUEST_TIMEOUT  # idle timeout, progress resets it
            ci = cur.get("i", slot.next_i)
            if ci < slot.next_i:
                continue  # late duplicate (SSE reconnect replay) — already written
            slot.pending[ci] = cur
            while slot.next_i in slot.pending:
                nxt = slot.pending.pop(slot.next_i)
                slot.next_i += 1
                if nxt.get("e"):
                    final = True
                    continue
                if not started and (nxt.get("st") is not None or nxt.get("d")):
                    hdrs = nxt.get("h") or {}
                    ctype = (hdrs.get("content-type") or hdrs.get("Content-Type")
                             or "text/event-stream")
                    self.send_response(nxt.get("st", 200))
                    self.send_header("content-type", ctype)
                    self.send_header("cache-control", "no-cache")
                    self.send_header("transfer-encoding", "chunked")
                    self.end_headers()
                    started = True
                d = nxt.get("d")
                if d and method != "HEAD":
                    data = base64.b64decode(d)
                    if nxt.get("z"):
                        data = gzip.decompress(data)
                    if data:
                        self.wfile.write(("%x\r\n" % len(data)).encode()
                                         + data + b"\r\n")
                        self.wfile.flush()
            if final:
                break

        if result is not None:
            # Full-response path: legacy bridge (no __s), or a non-SSE reply
            # (JSON error / models list) that the bridge published as __v2.
            body = base64.b64decode(result.get("body_b64") or "")
            self.send_response(result.get("status", 502))
            headers = result.get("headers") or {}
            ctype = (headers.get("Content-Type") or headers.get("content-type")
                     or "application/json")
            self.send_header("content-type", ctype)
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            if method != "HEAD":
                self.wfile.write(body)
            return

        if not started:
            if final:
                log(f"stream ended without data ({rid})")
                self._fail(502, "bridge stream ended without data")
            else:
                log(f"timeout waiting for bridge ({rid})")
                self._fail(504, "timeout waiting for ZBook bridge")
            return

        try:
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
        except OSError as e:
            log(f"client write error {rid}: {e}")
        if final:
            log(f"stream complete {rid}")
        else:
            self.close_connection = True
            log(f"stream cut after headers (deadline) {rid}")

    def do_POST(self):
        self._proxy("POST")

    def do_GET(self):
        self._proxy("GET")

    def do_HEAD(self):
        self._proxy("HEAD")


def main():
    try:
        st, _ = ably_request("GET", "/time")
        if st != 200:
            log(f"FATAL: ably /time -> {st}")
            return
        log("ably reachable")
    except OSError as e:
        log(f"FATAL: cannot reach ably: {e}")
        return

    global _poller_thread
    _poller_thread = threading.Thread(target=response_poller, daemon=True)
    _poller_thread.start()
    threading.Thread(target=poller_supervisor, daemon=True).start()

    server = http.server.ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
    log(f"dsh_ably_client v4 listening on http://{LISTEN_HOST}:{LISTEN_PORT} "
        f"(SSE response subscription; chunked mode auto-enables when the v2 "
        f"bridge heartbeat is seen; poller is crash-proof + supervised)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
