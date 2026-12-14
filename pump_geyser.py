#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = [
#     "grpcio>=1.60.0",
# ]
# ///
"""
Pump.fun create / create_v2 实时识别单文件脚本
支持双模式:
  1. Yellowstone gRPC (Geyser) 模式 (例如 https://solana-yellowstone-grpc.publicnode.com:443 + x-token)
  2. PublicNode / Solana WebSocket 免 Token 直连模式 (直接支持 https://solana.publicnode.com/ 或 wss://solana-rpc.publicnode.com，纯标准库零依赖即可运行)

输出字段:
  - 类型 (create / create_v2)
  - 新币 mint
  - 名字 (name)
  - ticker (symbol)
  - URI (uri)
  - 签名 (signature)
  - slot
"""

from __future__ import annotations

import argparse
import base64
import collections
import json
import os
import queue
import socket
import ssl
import struct
import sys
import time
from dataclasses import dataclass
from typing import Iterator
from urllib.parse import urlparse

# ============================================================================
# Pump.fun 常量定义 (核对自官方最新 IDL: 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P)
# ============================================================================

PUMP_PROGRAM_ID_STR = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMP_PROGRAM_ID = bytes([
    1, 86, 224, 246, 147, 102, 90, 207, 68, 219, 21, 104, 191, 23, 91, 170,
    81, 137, 203, 151, 245, 210, 255, 59, 101, 93, 43, 182, 253, 109, 24, 176,
])

# Pump.fun mint_authority PDA (seeds=["mint-authority"])，仅在 create 与 create_v2 指令中出现
PUMP_MINT_AUTHORITY_STR = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"

# Token-2022 Program ID (create_v2 使用 Token-2022)
TOKEN_2022_PROGRAM_ID = bytes([
    6, 221, 246, 225, 238, 117, 143, 222, 24, 66, 93, 188, 228, 108, 205, 218,
    182, 26, 252, 77, 131, 185, 13, 39, 254, 189, 249, 40, 216, 161, 139, 252,
])

# sha256("global:create")[:8]
CREATE_DISCRIMINATOR = bytes([24, 30, 200, 40, 5, 28, 7, 119])

# sha256("global:create_v2")[:8]
CREATE_V2_DISCRIMINATOR = bytes([214, 144, 76, 236, 95, 139, 49, 180])

# sha256("event:CreateEvent")[:8]
CREATE_EVENT_DISCRIMINATOR = bytes([27, 114, 169, 77, 222, 235, 99, 118])

# 官方 IDL 中 create 与 create_v2 的第 0 个账户均为新币 mint
MINT_ACCOUNT_INDEX_IN_IX = 0

COMMITMENT_MAP = {
    "processed": 0,
    "confirmed": 1,
    "finalized": 2,
}

PUBLICNODE_WS_URL = "wss://solana-rpc.publicnode.com"
PUBLICNODE_GEYSER_URL = "https://solana-yellowstone-grpc.publicnode.com:443"

_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


@dataclass(slots=True)
class PumpCreateEvent:
    kind: str       # "create" | "create_v2"
    slot: int
    signature: str
    mint: str
    name: str
    ticker: str
    uri: str


# ============================================================================
# Base58 编码 & 去重缓存
# ============================================================================

def b58encode(data: bytes) -> str:
    if not data:
        return ""
    leading_zeros = len(data) - len(data.lstrip(b"\x00"))
    num = int.from_bytes(data, "big")
    chars: list[str] = []
    while num > 0:
        num, rem = divmod(num, 58)
        chars.append(_B58_ALPHABET[rem])
    return ("1" * leading_zeros) + "".join(reversed(chars))


class SignatureDeduplicator:
    """环形去重器，过滤多上游负载均衡节点重复推送的同一笔交易"""

    def __init__(self, maxlen: int = 2048) -> None:
        self._queue: collections.deque[str] = collections.deque()
        self._set: set[str] = set()
        self._maxlen = maxlen

    def is_new(self, sig: str) -> bool:
        if sig in self._set:
            return False
        if len(self._queue) >= self._maxlen:
            oldest = self._queue.popleft()
            self._set.discard(oldest)
        self._queue.append(sig)
        self._set.add(sig)
        return True


def print_event(ev: PumpCreateEvent, json_output: bool) -> None:
    if json_output:
        print(
            json.dumps(
                {
                    "type": ev.kind,
                    "slot": ev.slot,
                    "signature": ev.signature,
                    "mint": ev.mint,
                    "name": ev.name,
                    "ticker": ev.ticker,
                    "uri": ev.uri,
                },
                ensure_ascii=False,
            ),
            flush=True,
        )
    else:
        print(
            f"[{ev.kind}] slot: {ev.slot}\n"
            f"  mint      : {ev.mint}\n"
            f"  name      : {ev.name}\n"
            f"  ticker    : {ev.ticker}\n"
            f"  uri       : {ev.uri}\n"
            f"  signature : {ev.signature}\n",
            flush=True,
        )


# ============================================================================
# 轻量 Protobuf Wire 编解码器 (对应 geyser.proto & solana-storage.proto)
# ============================================================================

def _encode_varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while value > 0x7F:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value & 0x7F)
    return bytes(out)


def _encode_tag(field_number: int, wire_type: int) -> bytes:
    return _encode_varint((field_number << 3) | wire_type)


def _encode_len_field(field_number: int, payload: bytes) -> bytes:
    return _encode_tag(field_number, 2) + _encode_varint(len(payload)) + payload


def _encode_varint_field(field_number: int, value: int) -> bytes:
    return _encode_tag(field_number, 0) + _encode_varint(value)


def encode_subscribe_request(commitment: int = 0) -> bytes:
    tx_filter = (
        _encode_varint_field(1, 0)  # optional bool vote = false
        + _encode_varint_field(2, 0)  # optional bool failed = false
        + _encode_len_field(3, PUMP_PROGRAM_ID_STR.encode("utf-8"))
    )
    map_entry = (
        _encode_len_field(1, b"pump_fun")
        + _encode_len_field(2, tx_filter)
    )
    return (
        _encode_len_field(3, map_entry)
        + _encode_varint_field(6, commitment)
    )


def encode_pong_request(ping_id: int = 1) -> bytes:
    return _encode_len_field(9, _encode_varint_field(1, ping_id))


def _iter_proto_fields(buf: memoryview) -> Iterator[tuple[int, int, int | memoryview]]:
    pos = 0
    n = len(buf)
    while pos < n:
        key = 0
        shift = 0
        while True:
            if pos >= n:
                raise ValueError("Truncated protobuf key")
            b = buf[pos]
            pos += 1
            key |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7

        field_num = key >> 3
        wire_type = key & 0x07

        if wire_type == 0:
            val = 0
            shift = 0
            while True:
                if pos >= n:
                    raise ValueError("Truncated protobuf varint")
                b = buf[pos]
                pos += 1
                val |= (b & 0x7F) << shift
                if not (b & 0x80):
                    break
                shift += 7
            yield field_num, 0, val
        elif wire_type == 2:
            length = 0
            shift = 0
            while True:
                if pos >= n:
                    raise ValueError("Truncated protobuf length")
                b = buf[pos]
                pos += 1
                length |= (b & 0x7F) << shift
                if not (b & 0x80):
                    break
                shift += 7
            end = pos + length
            if end > n:
                raise ValueError("Truncated protobuf length-delimited payload")
            yield field_num, 2, buf[pos:end]
            pos = end
        elif wire_type == 1:
            end = pos + 8
            if end > n:
                raise ValueError("Truncated protobuf 64-bit field")
            yield field_num, 1, buf[pos:end]
            pos = end
        elif wire_type == 5:
            end = pos + 4
            if end > n:
                raise ValueError("Truncated protobuf 32-bit field")
            yield field_num, 5, buf[pos:end]
            pos = end
        else:
            raise ValueError(f"Unsupported protobuf wire_type={wire_type}")


# ============================================================================
# 解析器 A: Yellowstone gRPC (Geyser) 交易二进制解析
# ============================================================================

def _decode_borsh_three_strings(payload: memoryview | bytes, start: int = 0) -> tuple[str, str, str, int] | None:
    pos = start
    n = len(payload)
    strings: list[str] = []
    for _ in range(3):
        if pos + 4 > n:
            return None
        (str_len,) = struct.unpack_from("<I", payload, pos)
        pos += 4
        if pos + str_len > n:
            return None
        raw = bytes(payload[pos : pos + str_len])
        pos += str_len
        try:
            s = raw.decode("utf-8").rstrip("\x00")
        except UnicodeDecodeError:
            return None
        strings.append(s)
    return strings[0], strings[1], strings[2], pos


def _parse_compiled_ix(ix_buf: memoryview) -> tuple[int, bytes, memoryview]:
    program_id_index = 0
    accounts = b""
    data = memoryview(b"")
    for fnum, wtype, val in _iter_proto_fields(ix_buf):
        if fnum == 1 and wtype == 0:
            program_id_index = int(val)
        elif fnum == 2 and wtype == 2:
            accounts = bytes(val)  # type: ignore[arg-type]
        elif fnum == 3 and wtype == 2:
            data = val  # type: ignore[assignment]
    return program_id_index, accounts, data


def parse_subscribe_update(raw_update: bytes) -> tuple[bool, list[PumpCreateEvent]]:
    is_ping = False
    tx_update_buf: memoryview | None = None

    for fnum, wtype, val in _iter_proto_fields(memoryview(raw_update)):
        if fnum == 6 and wtype == 2:
            is_ping = True
        elif fnum == 4 and wtype == 2:
            tx_update_buf = val  # type: ignore[assignment]

    if tx_update_buf is None:
        return is_ping, []

    slot = 0
    tx_info_buf: memoryview | None = None
    for fnum, wtype, val in _iter_proto_fields(tx_update_buf):
        if fnum == 1 and wtype == 2:
            tx_info_buf = val  # type: ignore[assignment]
        elif fnum == 2 and wtype == 0:
            slot = int(val)

    if tx_info_buf is None:
        return is_ping, []

    return is_ping, parse_transaction_info(slot, tx_info_buf)


def parse_transaction_info(slot: int, tx_info_buf: memoryview) -> list[PumpCreateEvent]:
    sig_bytes = b""
    is_vote = False
    tx_buf: memoryview | None = None
    meta_buf: memoryview | None = None

    for fnum, wtype, val in _iter_proto_fields(tx_info_buf):
        if fnum == 1 and wtype == 2:
            sig_bytes = bytes(val)  # type: ignore[arg-type]
        elif fnum == 2 and wtype == 0:
            is_vote = bool(val)
        elif fnum == 3 and wtype == 2:
            tx_buf = val  # type: ignore[assignment]
        elif fnum == 4 and wtype == 2:
            meta_buf = val  # type: ignore[assignment]

    if is_vote or tx_buf is None:
        return []

    loaded_writable: list[bytes] = []
    loaded_readonly: list[bytes] = []
    inner_ix_groups: dict[int, list[memoryview]] = {}

    if meta_buf is not None:
        raw_inner_groups: list[memoryview] = []
        for fnum, wtype, val in _iter_proto_fields(meta_buf):
            if fnum == 1 and wtype == 2:
                return []
            elif fnum == 5 and wtype == 2:
                raw_inner_groups.append(val)  # type: ignore[arg-type]
            elif fnum == 12 and wtype == 2:
                loaded_writable.append(bytes(val))  # type: ignore[arg-type]
            elif fnum == 13 and wtype == 2:
                loaded_readonly.append(bytes(val))  # type: ignore[arg-type]

        for group_buf in raw_inner_groups:
            group_idx = 0
            group_ixs: list[memoryview] = []
            for gfnum, gwtype, gval in _iter_proto_fields(group_buf):
                if gfnum == 1 and gwtype == 0:
                    group_idx = int(gval)
                elif gfnum == 2 and gwtype == 2:
                    group_ixs.append(gval)  # type: ignore[arg-type]
            if group_ixs:
                inner_ix_groups.setdefault(group_idx, []).extend(group_ixs)

    fallback_sig = b""
    msg_buf: memoryview | None = None
    for fnum, wtype, val in _iter_proto_fields(tx_buf):
        if fnum == 1 and wtype == 2 and not fallback_sig:
            fallback_sig = bytes(val)  # type: ignore[arg-type]
        elif fnum == 2 and wtype == 2:
            msg_buf = val  # type: ignore[assignment]

    if msg_buf is None:
        return []

    if not sig_bytes:
        sig_bytes = fallback_sig

    account_keys: list[bytes] = []
    top_ix_bufs: list[memoryview] = []
    for fnum, wtype, val in _iter_proto_fields(msg_buf):
        if fnum == 2 and wtype == 2:
            account_keys.append(bytes(val))  # type: ignore[arg-type]
        elif fnum == 4 and wtype == 2:
            top_ix_bufs.append(val)  # type: ignore[arg-type]

    all_accounts = account_keys + loaded_writable + loaded_readonly
    total_accounts = len(all_accounts)

    events: list[PumpCreateEvent] = []
    cached_sig: str | None = None

    def try_extract(ix_view: memoryview) -> None:
        nonlocal cached_sig
        prog_idx, ix_accounts, ix_data = _parse_compiled_ix(ix_view)
        if prog_idx >= total_accounts or all_accounts[prog_idx] != PUMP_PROGRAM_ID:
            return
        if len(ix_data) < 8:
            return

        disc = bytes(ix_data[:8])
        if disc == CREATE_DISCRIMINATOR:
            kind = "create"
        elif disc == CREATE_V2_DISCRIMINATOR:
            kind = "create_v2"
        else:
            return

        if len(ix_accounts) <= MINT_ACCOUNT_INDEX_IN_IX:
            return
        mint_idx = ix_accounts[MINT_ACCOUNT_INDEX_IN_IX]
        if mint_idx >= total_accounts:
            return
        mint_bytes = all_accounts[mint_idx]
        if len(mint_bytes) != 32:
            return

        decoded = _decode_borsh_three_strings(ix_data, 8)
        if decoded is None:
            return
        name, ticker, uri, _ = decoded

        if cached_sig is None:
            cached_sig = b58encode(sig_bytes)

        events.append(
            PumpCreateEvent(
                kind=kind,
                slot=slot,
                signature=cached_sig,
                mint=b58encode(mint_bytes),
                name=name,
                ticker=ticker,
                uri=uri,
            )
        )

    for top_idx, top_ix_buf in enumerate(top_ix_bufs):
        try_extract(top_ix_buf)
        for inner_ix_buf in inner_ix_groups.get(top_idx, ()):
            try_extract(inner_ix_buf)

    return events


# ============================================================================
# 解析器 B: WebSocket logsSubscribe 实时日志事件解析 (零额外 getTransaction 请求)
# ============================================================================

def parse_logs_notification(slot: int, signature: str, logs: list[str]) -> list[PumpCreateEvent]:
    """
    直接从 Solana `logsSubscribe` 的日志流中还原 Pump.fun `create` 与 `create_v2`:
      - 跟踪调用栈中的 `Program log: Instruction: Create` / `CreateV2`
      - 解码 `Program data: <base64>` 中的 Anchor `CreateEvent` (含 name, symbol, uri, mint, token_program)
    """
    events: list[PumpCreateEvent] = []
    pump_ix_stack: list[str | None] = []
    invoke_prefix = f"Program {PUMP_PROGRAM_ID_STR} invoke ["
    end_prefix_ok = f"Program {PUMP_PROGRAM_ID_STR} success"
    end_prefix_fail = f"Program {PUMP_PROGRAM_ID_STR} failed"

    for line in logs:
        if line.startswith(invoke_prefix):
            pump_ix_stack.append(None)
        elif line.startswith(end_prefix_ok) or line.startswith(end_prefix_fail):
            if pump_ix_stack:
                pump_ix_stack.pop()
        elif pump_ix_stack and line == "Program log: Instruction: Create":
            pump_ix_stack[-1] = "create"
        elif pump_ix_stack and line == "Program log: Instruction: CreateV2":
            pump_ix_stack[-1] = "create_v2"
        elif line.startswith("Program data: "):
            b64_str = line[14:].strip()
            try:
                raw = base64.b64decode(b64_str)
            except Exception:
                continue
            if len(raw) < 8 + 12 + 32 or raw[:8] != CREATE_EVENT_DISCRIMINATOR:
                continue

            decoded = _decode_borsh_three_strings(raw, 8)
            if decoded is None:
                continue
            name, ticker, uri, pos = decoded
            if pos + 32 > len(raw):
                continue
            mint_bytes = raw[pos : pos + 32]

            # 优先取当前 Pump 调用帧记录的指令名；若缺失则根据 CreateEvent.token_program 判断
            kind: str | None = None
            for frame_kind in reversed(pump_ix_stack):
                if frame_kind is not None:
                    kind = frame_kind
                    break
            if kind is None:
                if pos + 200 <= len(raw) and raw[pos + 168 : pos + 200] == TOKEN_2022_PROGRAM_ID:
                    kind = "create_v2"
                else:
                    kind = "create"

            events.append(
                PumpCreateEvent(
                    kind=kind,
                    slot=slot,
                    signature=signature,
                    mint=b58encode(mint_bytes),
                    name=name,
                    ticker=ticker,
                    uri=uri,
                )
            )

    return events


# ============================================================================
# 纯标准库 WebSocket 客户端 (用于 https://solana.publicnode.com 免 Token 直连)
# ============================================================================

class StdlibWebSocket:
    """轻量 RFC 6455 WebSocket 客户端 (仅使用 Python 标准库 socket + ssl)"""

    def __init__(self, url: str, extra_headers: dict[str, str] | None = None, timeout: float = 20.0) -> None:
        parsed = urlparse(url)
        use_tls = parsed.scheme.lower() in ("wss", "https")
        host = parsed.hostname or ""
        port = parsed.port or (443 if use_tls else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        raw_sock = socket.create_connection((host, port), timeout=timeout)
        raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if use_tls:
            ctx = ssl.create_default_context()
            self._sock: socket.socket = ctx.wrap_socket(raw_sock, server_hostname=host)
        else:
            self._sock = raw_sock

        ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
        host_hdr = f"{host}:{port}" if parsed.port else host
        headers = [
            f"GET {path} HTTP/1.1",
            f"Host: {host_hdr}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {ws_key}",
            "Sec-WebSocket-Version: 13",
            "User-Agent: pump-detector/1.0",
        ]
        if extra_headers:
            for k, v in extra_headers.items():
                headers.append(f"{k}: {v}")
        handshake = "\r\n".join(headers) + "\r\n\r\n"
        self._sock.sendall(handshake.encode("utf-8"))

        resp_buf = bytearray()
        while b"\r\n\r\n" not in resp_buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                self.close()
                raise ConnectionError("WebSocket 握手连接被服务端关闭")
            resp_buf.extend(chunk)

        header_bytes, leftover = bytes(resp_buf).split(b"\r\n\r\n", 1)
        status_line = header_bytes.splitlines()[0].decode("latin1", errors="replace")
        if " 101 " not in status_line:
            self.close()
            raise ConnectionError(f"WebSocket 握手失败: {status_line}")

        self._buf = bytearray(leftover)
        self._sock.settimeout(30.0)

    def _recv_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self._sock.recv(16384)
            if not chunk:
                raise EOFError("WebSocket 连接已断开")
            self._buf.extend(chunk)
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        mask = os.urandom(4)
        out = bytearray([0x80 | (opcode & 0x0F)])
        n = len(payload)
        if n < 126:
            out.append(0x80 | n)
        elif n < 65536:
            out.append(0x80 | 126)
            out.extend(struct.pack("!H", n))
        else:
            out.append(0x80 | 127)
            out.extend(struct.pack("!Q", n))
        out.extend(mask)
        if payload:
            masked = bytearray(payload)
            for i in range(n):
                masked[i] ^= mask[i & 3]
            out.extend(masked)
        self._sock.sendall(out)

    def send_text(self, text: str) -> None:
        self._send_frame(0x1, text.encode("utf-8"))

    def send_ping(self) -> None:
        self._send_frame(0x9, b"ping")

    def recv_text(self) -> str:
        fragments: list[bytes] = []
        while True:
            b0, b1 = self._recv_exact(2)
            fin = bool(b0 & 0x80)
            opcode = b0 & 0x0F
            masked = bool(b1 & 0x80)
            length = b1 & 0x7F
            if length == 126:
                (length,) = struct.unpack("!H", self._recv_exact(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", self._recv_exact(8))
            mask_key = self._recv_exact(4) if masked else b""
            payload = self._recv_exact(length) if length else b""
            if masked and payload:
                arr = bytearray(payload)
                for i in range(length):
                    arr[i] ^= mask_key[i & 3]
                payload = bytes(arr)

            if opcode == 0x8:  # Close
                raise EOFError("服务端关闭了 WebSocket 连接")
            elif opcode == 0x9:  # Ping -> Pong
                self._send_frame(0xA, payload)
                continue
            elif opcode == 0xA:  # Pong
                continue
            elif opcode in (0x1, 0x2):
                fragments = [payload]
                if fin:
                    return b"".join(fragments).decode("utf-8", errors="replace")
            elif opcode == 0x0:
                fragments.append(payload)
                if fin:
                    return b"".join(fragments).decode("utf-8", errors="replace")

    def close(self) -> None:
        try:
            self._sock.close()
        except Exception:
            pass


def run_ws_stream(
    ws_url: str,
    x_token: str | None,
    commitment_name: str,
    json_output: bool,
) -> None:
    dedup = SignatureDeduplicator(maxlen=4096)
    headers: dict[str, str] = {}
    if x_token and x_token.strip():
        headers["x-token"] = x_token.strip()

    backoff = 0.5
    max_backoff = 15.0

    while True:
        print(
            f"[INFO] 正在连接 Solana WebSocket 流: {ws_url} (commitment={commitment_name})",
            file=sys.stderr,
        )
        ws: StdlibWebSocket | None = None
        try:
            ws = StdlibWebSocket(ws_url, extra_headers=headers)
            sub_msg = json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "logsSubscribe",
                    "params": [
                        {"mentions": [PUMP_MINT_AUTHORITY_STR]},
                        {"commitment": commitment_name},
                    ],
                }
            )
            ws.send_text(sub_msg)

            while True:
                try:
                    raw_text = ws.recv_text()
                except TimeoutError:
                    ws.send_ping()
                    continue

                backoff = 0.5
                msg = json.loads(raw_text)
                if "result" in msg and msg.get("id") == 1:
                    print(
                        f"[INFO] WebSocket 订阅成功 (sub_id={msg['result']})，实时监听 Pump.fun create / create_v2 新币...",
                        file=sys.stderr,
                    )
                    continue

                if msg.get("method") != "logsNotification":
                    continue

                result = msg.get("params", {}).get("result", {})
                value = result.get("value", {})
                if value.get("err") is not None:
                    continue

                sig = value.get("signature", "")
                if not sig or not dedup.is_new(sig):
                    continue

                slot = int(result.get("context", {}).get("slot", 0))
                logs = value.get("logs") or []
                for ev in parse_logs_notification(slot, sig, logs):
                    print_event(ev, json_output)

        except KeyboardInterrupt:
            print("\n[INFO] 收到 Ctrl+C，正在退出...", file=sys.stderr)
            if ws is not None:
                ws.close()
            return
        except Exception as err:
            print(f"[WARN] WebSocket 连接断开 ({err})，{backoff:.1f}s 后重连...", file=sys.stderr)
        finally:
            if ws is not None:
                ws.close()

        try:
            time.sleep(backoff)
        except KeyboardInterrupt:
            print("\n[INFO] 已退出。", file=sys.stderr)
            return
        backoff = min(backoff * 2, max_backoff)


# ============================================================================
# Yellowstone gRPC (Geyser) 客户端与流式重连循环
# ============================================================================

def parse_grpc_endpoint(endpoint: str) -> tuple[str, bool]:
    endpoint = endpoint.strip()
    if "://" not in endpoint:
        host_port = endpoint.rstrip("/")
        use_tls = host_port.endswith(":443")
        return host_port, use_tls

    parsed = urlparse(endpoint)
    use_tls = parsed.scheme.lower() in ("https", "grpcs")
    host = parsed.hostname or ""
    port = parsed.port or (443 if use_tls else 80)
    return f"{host}:{port}", use_tls


def run_geyser_stream(
    endpoint: str,
    x_token: str | None,
    commitment_name: str,
    json_output: bool,
) -> None:
    try:
        import grpc  # type: ignore[import-untyped]
    except ImportError:
        print(
            "错误: Geyser gRPC 模式需要安装 grpcio (`pip install grpcio` 或 `uv run pump_geyser.py`)。",
            file=sys.stderr,
        )
        sys.exit(1)

    target, use_tls = parse_grpc_endpoint(endpoint)
    commitment = COMMITMENT_MAP[commitment_name]
    dedup = SignatureDeduplicator(maxlen=4096)
    metadata: list[tuple[str, str]] = []
    if x_token and x_token.strip():
        metadata.append(("x-token", x_token.strip()))

    options = [
        ("grpc.max_receive_message_length", 64 * 1024 * 1024),
        ("grpc.keepalive_time_ms", 15_000),
        ("grpc.keepalive_timeout_ms", 10_000),
        ("grpc.keepalive_permit_without_calls", 1),
    ]

    backoff = 0.5
    max_backoff = 15.0

    while True:
        req_queue: queue.Queue[bytes | None] = queue.Queue()
        req_queue.put(encode_subscribe_request(commitment))

        def request_iter() -> Iterator[bytes]:
            while True:
                item = req_queue.get()
                if item is None:
                    return
                yield item

        channel = (
            grpc.secure_channel(target, grpc.ssl_channel_credentials(), options=options)
            if use_tls
            else grpc.insecure_channel(target, options=options)
        )

        print(
            f"[INFO] 正在连接 Yellowstone gRPC Geyser: {target} (tls={use_tls}, commitment={commitment_name})",
            file=sys.stderr,
        )

        call = None
        try:
            subscribe_rpc = channel.stream_stream(
                "/geyser.Geyser/Subscribe",
                request_serializer=lambda x: x,
                response_deserializer=lambda x: x,
            )
            call = subscribe_rpc(request_iter(), metadata=metadata)
            print(
                f"[INFO] Geyser 订阅请求已发送，监听 Pump.fun ({PUMP_PROGRAM_ID_STR}) create / create_v2...",
                file=sys.stderr,
            )

            for raw_msg in call:
                backoff = 0.5
                is_ping, events = parse_subscribe_update(raw_msg)
                if is_ping:
                    req_queue.put(encode_pong_request(1))
                for ev in events:
                    if dedup.is_new(f"{ev.signature}:{ev.mint}"):
                        print_event(ev, json_output)

            print(f"[WARN] Geyser 数据流已关闭，{backoff:.1f}s 后重连...", file=sys.stderr)
        except KeyboardInterrupt:
            print("\n[INFO] 收到 Ctrl+C，正在退出...", file=sys.stderr)
            req_queue.put(None)
            if call is not None:
                call.cancel()
            channel.close()
            return
        except grpc.RpcError as rpc_err:
            code = rpc_err.code()
            details = rpc_err.details() or str(rpc_err)
            if code in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED):
                print(
                    f"[ERROR] Geyser 鉴权失败 ({code.name}): {details}\n"
                    f"提示: PublicNode 的 Yellowstone gRPC 需要免费申请 Allnodes Token (--x-token)；\n"
                    f"若无 Token，可直接省略 --mode geyser 使用 https://solana.publicnode.com 免 Token 模式运行！",
                    file=sys.stderr,
                )
                req_queue.put(None)
                channel.close()
                sys.exit(1)
            print(
                f"[WARN] Geyser 连接中断 ({code.name}: {details})，{backoff:.1f}s 后重连...",
                file=sys.stderr,
            )
        finally:
            req_queue.put(None)
            channel.close()

        try:
            time.sleep(backoff)
        except KeyboardInterrupt:
            print("\n[INFO] 已退出。", file=sys.stderr)
            return
        backoff = min(backoff * 2, max_backoff)


def resolve_transport(mode: str, endpoint: str | None, x_token: str | None) -> tuple[str, str]:
    """
    智能识别连接协议与 PublicNode 域名映射:
      - 若传入 https://solana.publicnode.com/ :
          * 有 x-token 且未强制 ws -> 自动映射到 https://solana-yellowstone-grpc.publicnode.com:443 (Geyser)
          * 无 x-token -> 自动映射到 wss://solana-rpc.publicnode.com (免 Token 实时流)
      - 若未传 endpoint:
          * 有 x-token -> 默认使用 PublicNode Yellowstone gRPC
          * 无 x-token -> 默认使用 PublicNode 免 Token WebSocket 流
    """
    has_token = bool(x_token and x_token.strip())
    raw_ep = (endpoint or "").strip()

    if not raw_ep:
        if mode == "geyser" or (mode == "auto" and has_token):
            return "geyser", PUBLICNODE_GEYSER_URL
        return "ws", PUBLICNODE_WS_URL

    lower_ep = raw_ep.lower()
    parsed = urlparse(raw_ep if "://" in raw_ep else f"https://{raw_ep}")
    host = (parsed.hostname or "").lower()

    # 用户直接粘贴了 https://solana.publicnode.com/ 主站地址或 solana-rpc.publicnode.com
    if host in ("solana.publicnode.com", "www.solana.publicnode.com"):
        if mode == "geyser" or (mode == "auto" and has_token):
            return "geyser", PUBLICNODE_GEYSER_URL
        return "ws", PUBLICNODE_WS_URL

    if host == "solana-rpc.publicnode.com":
        if mode == "geyser":
            return "geyser", PUBLICNODE_GEYSER_URL
        path_suffix = parsed.path if parsed.path and parsed.path != "/" else ""
        return "ws", f"{PUBLICNODE_WS_URL}{path_suffix}"

    if host == "solana-yellowstone-grpc.publicnode.com" and not has_token and mode == "auto":
        print(
            "[INFO] 检测到 PublicNode Geyser 未提供 --x-token，自动切换至 PublicNode 免 Token 实时流 (wss://solana-rpc.publicnode.com)",
            file=sys.stderr,
        )
        return "ws", PUBLICNODE_WS_URL

    if mode == "ws" or lower_ep.startswith(("ws://", "wss://")):
        return "ws", raw_ep

    return "geyser", raw_ep


# ============================================================================
# .env 加载与内置自检测试 (--self-test)
# ============================================================================

def load_dotenv_if_exists(path: str = ".env") -> None:
    if not os.path.isfile(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip("'").strip('"')
            if k and k not in os.environ:
                os.environ[k] = v


def run_self_tests() -> None:
    assert b58encode(PUMP_PROGRAM_ID) == PUMP_PROGRAM_ID_STR

    def borsh_str(s: str) -> bytes:
        raw = s.encode("utf-8")
        return struct.pack("<I", len(raw)) + raw

    mint_v1 = bytes([11]) * 32
    mint_v2 = bytes([22]) * 32
    creator = bytes([33]) * 32
    router_prog = bytes([44]) * 32
    sig = bytes([99]) * 64

    # 1. 验证 Geyser Protobuf 解析 (顶层 create + CPI & ALT create_v2)
    ix_v1_data = (
        CREATE_DISCRIMINATOR
        + borsh_str("Classic Coin")
        + borsh_str("CLAS")
        + borsh_str("https://ipfs.io/ipfs/classic")
        + creator
    )
    ix_v2_data = (
        CREATE_V2_DISCRIMINATOR
        + borsh_str("V2 Rocket 🚀")
        + borsh_str("V2RK")
        + borsh_str("https://arweave.net/v2.json")
        + creator
        + b"\x01"
    )
    anchor_event_cpi = bytes([228, 69, 165, 46, 81, 203, 154, 29]) + CREATE_EVENT_DISCRIMINATOR

    top_ix_0 = (
        _encode_varint_field(1, 1)
        + _encode_len_field(2, bytes([2, 0]))
        + _encode_len_field(3, ix_v1_data)
    )
    top_ix_1_router = (
        _encode_varint_field(1, 0)
        + _encode_len_field(2, bytes([3]))
        + _encode_len_field(3, b"\x01\x02")
    )
    inner_ix_v2 = (
        _encode_varint_field(1, 4)
        + _encode_len_field(2, bytes([3]))
        + _encode_len_field(3, ix_v2_data)
    )
    inner_ix_event = (
        _encode_varint_field(1, 4)
        + _encode_len_field(2, bytes([3]))
        + _encode_len_field(3, anchor_event_cpi)
    )
    inner_group = (
        _encode_varint_field(1, 1)
        + _encode_len_field(2, inner_ix_v2)
        + _encode_len_field(2, inner_ix_event)
    )

    msg = (
        _encode_len_field(2, router_prog)
        + _encode_len_field(2, PUMP_PROGRAM_ID)
        + _encode_len_field(2, mint_v1)
        + _encode_len_field(4, top_ix_0)
        + _encode_len_field(4, top_ix_1_router)
    )
    tx = _encode_len_field(1, sig) + _encode_len_field(2, msg)
    meta = (
        _encode_len_field(5, inner_group)
        + _encode_len_field(12, mint_v2)
        + _encode_len_field(13, PUMP_PROGRAM_ID)
    )
    tx_info = (
        _encode_len_field(1, sig)
        + _encode_varint_field(2, 0)
        + _encode_len_field(3, tx)
        + _encode_len_field(4, meta)
    )
    tx_update = _encode_len_field(1, tx_info) + _encode_varint_field(2, 401_234_567)
    sub_update = _encode_len_field(4, tx_update) + _encode_len_field(6, b"")

    is_ping, events = parse_subscribe_update(sub_update)
    assert is_ping is True and len(events) == 2
    assert events[0].kind == "create" and events[0].mint == b58encode(mint_v1)
    assert events[1].kind == "create_v2" and events[1].mint == b58encode(mint_v2)

    # 2. 验证真实主网 logsSubscribe CreateEvent 解码
    real_logs = [
        "Program 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P invoke [1]",
        "Program log: Instruction: CreateV2",
        "Program data: G3KpTd7rY3YOAAAASW5zY3JpYmUuY29kZXMIAAAASU5TQ1JJQkUtAAAAaHR0cHM6Ly9qN20uaW8vbWV0YWRhdGEvZjZjY2RmNmJiZDg3NGJkZS5qc29uyeeL96aRqWt1CYb3nNwPI3SsQCofv/XsSqeW5XtmWI9vO5MyMJwXfy5IQJt+kvCCqLdhROdCGuHSOZ3iHVpeNTrJPjDcPW6NUBOz6AcdaF79re7xGZ3j8JX9Gu3LxTTsOsk+MNw9bo1QE7PoBx1oXv2t7vEZnePwlf0a7cvFNOzNhx9rAAAAAAAQ2EfjzwMAAKwj/AYAAAAAeMX7UdECAACAxqR+jQMABt324e51j94YQl285GzN2rYa/E2DuQ0n/r35KNihi/wAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAKwj/AYAAAAAAAAAAAAAAAAA",
        "Program 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P success",
    ]
    ws_events = parse_logs_notification(481303939, "3279RBe8V3Msk", real_logs)
    assert len(ws_events) == 1
    assert ws_events[0].kind == "create_v2"
    assert ws_events[0].mint == "Eb9jFEDcR5V6J9NZW1uwddpM1w9DjPX6ekviDEJXpump"
    assert ws_events[0].name == "Inscribe.codes"
    assert ws_events[0].ticker == "INSCRIBE"

    # 3. 验证 PublicNode URL 映射
    assert resolve_transport("auto", "https://solana.publicnode.com/", None) == ("ws", PUBLICNODE_WS_URL)
    assert resolve_transport("auto", "https://solana.publicnode.com/", "my-token") == ("geyser", PUBLICNODE_GEYSER_URL)

    print("SELF-TEST OK: Geyser gRPC + PublicNode WebSocket 双模式自检全部通过！")


def main() -> None:
    load_dotenv_if_exists()

    parser = argparse.ArgumentParser(
        description="实时识别 Pump.fun create 与 create_v2 新币交易 (支持 Yellowstone gRPC Geyser 与 PublicNode 免 Token 直连)"
    )
    parser.add_argument(
        "-e",
        "--endpoint",
        default=os.environ.get("GEYSER_ENDPOINT"),
        help="节点地址，支持 Geyser gRPC 地址、wss:// 地址，或直接传 https://solana.publicnode.com/",
    )
    parser.add_argument(
        "-t",
        "--x-token",
        default=os.environ.get("GEYSER_X_TOKEN"),
        help="Geyser x-token 鉴权头 (可选；无 Token 时自动使用 PublicNode 免费实时流)",
    )
    parser.add_argument(
        "-m",
        "--mode",
        choices=("auto", "geyser", "ws"),
        default="auto",
        help="连接协议模式: auto (默认自动判断) | geyser (强制 Yellowstone gRPC) | ws (WebSocket)",
    )
    parser.add_argument(
        "-c",
        "--commitment",
        choices=("processed", "confirmed", "finalized"),
        default=os.environ.get("GEYSER_COMMITMENT", "processed").lower(),
        help="订阅确认级别 (默认: processed)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="以单行 JSON (JSONL) 格式输出",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="运行内置解析器自检测试并退出",
    )

    args = parser.parse_args()
    if args.self_test:
        run_self_tests()
        return

    transport, resolved_endpoint = resolve_transport(args.mode, args.endpoint, args.x_token)
    if transport == "ws":
        run_ws_stream(
            ws_url=resolved_endpoint,
            x_token=args.x_token,
            commitment_name=args.commitment,
            json_output=args.json,
        )
    else:
        run_geyser_stream(
            endpoint=resolved_endpoint,
            x_token=args.x_token,
            commitment_name=args.commitment,
            json_output=args.json,
        )


if __name__ == "__main__":
    main()
