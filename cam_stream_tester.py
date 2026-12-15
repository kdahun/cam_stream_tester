"""카메라 영상·이미지 송수신 테스트 프로그램.

한 프로그램이 여섯 가지 일을 탭으로 나눠 한다: 영상 송신 · 영상 수신 · 이미지 송신 · 이미지 수신 · VDES 송신 · VDES 수신.
두 개 이상 띄워 하나는 송신, 하나는 수신으로 쓴다. 프로토콜은 영상·이미지 네 탭이 MQTT · TCP · UDP 유니캐스트,
VDES 두 탭은 TCP · UDP 멀티캐스트.

VDES 탭은 VDES short 메시지 한도(기본 670B)에 맞춰 프레임 하나를 메시지 하나로 보낸다:
컬러 WebP 로 인코딩하되 한도를 넘으면 품질을 낮추고, 품질 0 으로도 넘으면 해상도를 한 단계
내려(224x168 → 96x72 사다리) 어떤 장면이든 한도 이하를 보장한다. 기본 1 fps.

의존: requirements.txt(Pillow 화면 표시, opencv-python 카메라). Windows · macOS 에서 같은 코드로 돈다.
OpenCV 가 없으면 "테스트 패턴" 소스로 영상을 만들어 보낸다. MQTT 는 외부 라이브러리 없이
MQTT 3.1.1 QoS 0 만 구현한 최소 클라이언트(MiniMQTT)를 쓴다.

메시지 형식(모든 프로토콜 공통, 빅엔디언):
  영상 프레임   0‥3 "CAMJ" · 4‥7 Seq uint32 · 8‥15 TsMs uint64(Unix ms) · 16‥ JPEG
  VDES 프레임  0‥3 "CAMW" · 4‥7 Seq uint32 · 8‥15 TsMs uint64 · 16‥ WebP  (전체 ≤ 한도, 멀티캐스트는 데이터그램 하나)
  이미지        0‥3 "IMGF" · 4‥7 Seq uint32 · 8‥15 TsMs uint64 · 16‥17 NameLen uint16 · 파일 이름(UTF-8) · 파일 바이트 그대로
  TCP  : 길이 4B(uint32, 메시지 길이) + 메시지. 송신·수신 모두 서버/클라이언트 선택.
  UDP  : 메시지를 1400B 조각으로 나눠 조각마다 12B 헤더 "CAMU" + Seq uint32 + Idx uint16 + Total uint16.
  MQTT : 메시지 하나가 publish 하나.
"""
from __future__ import annotations

import io
import json
import os
import platform
import queue
import socket
import struct
import subprocess
import threading
import time
import tkinter as tk
from tkinter import ttk, scrolledtext, filedialog
from typing import Callable, Optional

try:
    from PIL import Image, ImageDraw, ImageTk
except ImportError:  # pragma: no cover
    raise SystemExit("Pillow 가 필요하다: pip install -r requirements.txt")

HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(HERE, "cam_stream_tester_config.json")
RECEIVED_DIR = os.path.join(HERE, "received")

FRAME_MAGIC = b"CAMJ"
FRAME_HDR = struct.Struct(">4sIQ")  # magic, seq, ts_ms  (16B)
IMAGE_MAGIC = b"IMGF"
IMAGE_HDR = struct.Struct(">4sIQH")  # magic, seq, ts_ms, name_len  (18B)
UDP_MAGIC = b"CAMU"
UDP_HDR = struct.Struct(">4sIHH")  # magic, seq, idx, total (12B)
UDP_CHUNK = 1400
TCP_LEN = struct.Struct(">I")
WEBP_MAGIC = b"CAMW"  # VDES 프레임: FRAME_HDR 와 같은 꼴, 내용만 WebP
VDES_LADDER = [(224, 168), (192, 144), (160, 120), (128, 96), (96, 72)]  # 자동 강하 해상도 사다리

MQTT_DEFAULT = {"mqtt_broker": "127.0.0.1:1883", "mqtt_user": "", "mqtt_pass": ""}
DEFAULT_CONFIG = {
    "video_tx": {**MQTT_DEFAULT, "proto": "mqtt", "source": "pattern", "camera": "0", "video_file": "",
                 "width": 640, "height": 480, "fps": 10, "quality": 70, "mqtt_topic": "cam/stream",
                 "tcp_mode": "client", "tcp_remote": "127.0.0.1:9301", "tcp_port": 9301, "udp_remote": "127.0.0.1:9302"},
    "video_rx": {**MQTT_DEFAULT, "proto": "mqtt", "mqtt_topic": "cam/stream",
                 "tcp_mode": "server", "tcp_remote": "127.0.0.1:9301", "tcp_port": 9301, "udp_port": 9302},
    "image_tx": {**MQTT_DEFAULT, "proto": "mqtt", "mqtt_topic": "cam/image", "file": "",
                 "tcp_mode": "client", "tcp_remote": "127.0.0.1:9311", "tcp_port": 9311, "udp_remote": "127.0.0.1:9312"},
    "image_rx": {**MQTT_DEFAULT, "proto": "mqtt", "mqtt_topic": "cam/image", "autosave": "0",
                 "tcp_mode": "server", "tcp_remote": "127.0.0.1:9311", "tcp_port": 9311, "udp_port": 9312},
    "vdes_tx": {"proto": "mcast", "source": "pattern", "camera": "0", "video_file": "", "fps": 1, "limit": 670, "max_res": "224x168",
                "tcp_mode": "client", "tcp_remote": "127.0.0.1:9321", "tcp_port": 9321,
                "mcast_group": "239.192.0.1:9400", "mcast_ttl": 1, "mcast_iface": ""},
    "vdes_rx": {"proto": "mcast", "tcp_mode": "server", "tcp_remote": "127.0.0.1:9321", "tcp_port": 9321,
                "mcast_group": "239.192.0.1:9400", "mcast_ttl": 1, "mcast_iface": ""},
}


def now_ms() -> int:
    return int(time.time() * 1000)


def parse_hostport(s: str) -> tuple[str, int]:
    host, _, port = s.strip().rpartition(":")
    if not host or not port.isdigit():
        raise ValueError(f"주소는 host:port 꼴이어야 한다: {s!r}")
    return host, int(port)


def pack_frame(seq: int, payload: bytes, magic: bytes = FRAME_MAGIC) -> bytes:
    return FRAME_HDR.pack(magic, seq & 0xFFFFFFFF, now_ms()) + payload


def unpack_frame(msg: bytes) -> tuple[int, int, bytes]:
    """(seq, ts_ms, 이미지 바이트). CAMJ(JPEG)·CAMW(WebP) 둘 다 받는다. 형식이 아니면 ValueError."""
    if len(msg) < FRAME_HDR.size:
        raise ValueError(f"메시지 {len(msg)}B 가 헤더 {FRAME_HDR.size}B 보다 짧다")
    magic, seq, ts = FRAME_HDR.unpack_from(msg)
    if magic not in (FRAME_MAGIC, WEBP_MAGIC):
        raise ValueError(f"Magic 이 {magic!r} — CAMJ/CAMW 가 아니다")
    return seq, ts, msg[FRAME_HDR.size:]


def pack_image(seq: int, name: str, data: bytes) -> bytes:
    nb = os.path.basename(name).encode("utf-8")[:65535]
    return IMAGE_HDR.pack(IMAGE_MAGIC, seq & 0xFFFFFFFF, now_ms(), len(nb)) + nb + data


def unpack_image(msg: bytes) -> tuple[int, int, str, bytes]:
    """(seq, ts_ms, name, data). 형식이 아니면 ValueError."""
    if len(msg) < IMAGE_HDR.size:
        raise ValueError(f"메시지 {len(msg)}B 가 헤더 {IMAGE_HDR.size}B 보다 짧다")
    magic, seq, ts, n = IMAGE_HDR.unpack_from(msg)
    if magic != IMAGE_MAGIC:
        raise ValueError(f"Magic 이 {magic!r} — IMGF 가 아니다")
    off = IMAGE_HDR.size
    name = msg[off:off + n].decode("utf-8", errors="replace")
    return seq, ts, name, msg[off + n:]


# ─── VDES 인코딩 ─────────────────────────────────────────────────────────────────

def _webp_bytes(img: Image.Image, q: int) -> bytes:
    buf = io.BytesIO()
    img.save(buf, "WEBP", quality=q, method=6)
    return buf.getvalue()


def encode_webp_under(img: Image.Image, budget: int, start_idx: int = 0) -> Optional[tuple[tuple[int, int], int, bytes]]:
    """budget 바이트 이하가 되는 가장 좋은 WebP 를 찾는다: ((w, h), 품질, 바이트).

    VDES_LADDER[start_idx:] 의 해상도마다 품질 0‥80(5 단위)을 이진 탐색해 들어가는 최대 품질을 쓰고,
    품질 0 으로도 안 들어가면 다음(더 작은) 해상도로 내려간다. 끝까지 안 되면 None."""
    for w, h in VDES_LADDER[start_idx:]:
        im = img.resize((w, h), Image.LANCZOS)
        data = _webp_bytes(im, 0)
        if len(data) > budget:
            continue
        best_q, best = 0, data
        lo, hi = 1, 16
        while lo <= hi:
            mid = (lo + hi) // 2
            d = _webp_bytes(im, mid * 5)
            if len(d) <= budget:
                best_q, best = mid * 5, d
                lo = mid + 1
            else:
                hi = mid - 1
        return (w, h), best_q, best
    return None


# ─── 카메라 찾기 ───────────────────────────────────────────────────────────────

def os_camera_names() -> list[str]:
    """OS 가 아는 카메라 이름. 순서가 OpenCV 번호와 같다는 보장은 없다 — 참고용."""
    try:
        sysname = platform.system()
        if sysname == "Windows":
            cmd = ["powershell", "-NoProfile", "-Command",
                   "Get-PnpDevice -Class Camera,Image -Status OK | Select-Object -ExpandProperty FriendlyName"]
        elif sysname == "Darwin":
            cmd = ["system_profiler", "SPCameraDataType"]
        else:
            cmd = ["sh", "-c", "cat /sys/class/video4linux/*/name 2>/dev/null"]
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=10, encoding="utf-8", errors="replace").stdout
        if sysname == "Darwin":  # 들여쓰기 한 단계에 "이름:" 꼴로 나온다
            return [ln.strip().rstrip(":") for ln in out.splitlines() if ln.startswith("    ") and ln.strip().endswith(":")]
        return [ln.strip() for ln in out.splitlines() if ln.strip()]
    except (OSError, subprocess.SubprocessError):
        return []


def probe_cameras(max_index: int = 6) -> list[tuple[int, int, int]]:
    """OpenCV 로 0‥max_index-1 번을 열어 본다. 열린 것만 (번호, 가로, 세로). OpenCV 가 없으면 ImportError."""
    import cv2
    found = []
    for i in range(max_index):
        cap = cv2.VideoCapture(i, cv2.CAP_DSHOW) if platform.system() == "Windows" else cv2.VideoCapture(i)
        try:
            if cap.isOpened():
                ok, frame = cap.read()
                if ok and frame is not None:
                    found.append((i, int(frame.shape[1]), int(frame.shape[0])))
        finally:
            cap.release()
    return found


# ─── 영상 소스 ─────────────────────────────────────────────────────────────────

class PatternSource:
    """OpenCV·카메라 없이 쓰는 테스트 패턴. 움직이는 사각형과 시각·번호 글자."""

    def __init__(self, width: int, height: int, quality: int):
        self.w, self.h, self.q = width, height, quality
        self.n = 0

    def read(self) -> bytes:
        self.n += 1
        img = Image.new("RGB", (self.w, self.h), (20, 30, 60))
        d = ImageDraw.Draw(img)
        for y in range(0, self.h, 8):  # 세로 그라데이션 띠
            c = int(40 + 120 * y / self.h)
            d.rectangle([0, y, self.w, y + 8], fill=(c // 3, c // 2, c))
        x = (self.n * 7) % max(1, self.w - 80)
        y = (self.n * 3) % max(1, self.h - 80)
        d.rectangle([x, y, x + 80, y + 80], fill=(240, 160, 40), outline=(255, 255, 255))
        d.text((10, 10), time.strftime("%H:%M:%S") + f"  #{self.n}", fill=(255, 255, 255))
        d.text((10, self.h - 20), f"test pattern {self.w}x{self.h}", fill=(200, 200, 200))
        buf = io.BytesIO()
        img.save(buf, "JPEG", quality=self.q)
        return buf.getvalue()

    def close(self) -> None:
        pass


class CameraSource:
    """OpenCV 로 카메라를 연다. 없으면 ImportError, 못 열면 RuntimeError."""

    def __init__(self, index: int, width: int, height: int, quality: int):
        import cv2  # 지연 import — 없어도 프로그램은 뜬다
        self.cv2 = cv2
        # Windows 는 DirectShow 가 빨리 열린다. macOS 는 기본(AVFoundation) — 터미널에 카메라 권한을 줘야 한다
        cap = cv2.VideoCapture(index, cv2.CAP_DSHOW) if platform.system() == "Windows" else cv2.VideoCapture(index)
        if not cap.isOpened():
            raise RuntimeError(f"카메라 {index} 를 열 수 없다")
        cap.set(cv2.CAP_PROP_FRAME_WIDTH, width)
        cap.set(cv2.CAP_PROP_FRAME_HEIGHT, height)
        self.cap, self.q = cap, quality

    def read(self) -> bytes:
        ok, frame = self.cap.read()
        if not ok:
            raise RuntimeError("카메라에서 프레임을 읽지 못했다")
        ok, buf = self.cv2.imencode(".jpg", frame, [self.cv2.IMWRITE_JPEG_QUALITY, self.q])
        if not ok:
            raise RuntimeError("JPEG 인코딩 실패")
        return buf.tobytes()

    def close(self) -> None:
        self.cap.release()


# ─── 최소 MQTT 클라이언트 (3.1.1, QoS 0) ─────────────────────────────────────────

class VideoFileSource:
    """OpenCV 로 영상 파일을 연다. read() 는 실제 흐른 시간에 맞는 프레임을 뽑아 JPEG 로 돌려준다.

    송신 fps 가 파일 fps 보다 낮으면 중간 프레임은 건너뛰고, 끝에 닿으면 처음부터 반복한다.
    OpenCV 가 없으면 ImportError, 못 열면 RuntimeError."""

    def __init__(self, path: str, quality: int):
        import cv2
        self.cv2 = cv2
        if not path or not os.path.isfile(path):
            raise RuntimeError(f"영상 파일이 없다: {path!r}")
        cap = cv2.VideoCapture(path)
        if not cap.isOpened():
            raise RuntimeError(f"영상 파일을 열 수 없다: {path}")
        self.cap, self.q = cap, quality
        self.fps = cap.get(cv2.CAP_PROP_FPS) or 30.0
        self.total = int(cap.get(cv2.CAP_PROP_FRAME_COUNT))
        self.t0 = time.monotonic()

    def read(self) -> bytes:
        cv2 = self.cv2
        if self.total > 0:  # 재생 시각에 맞는 프레임으로 건너뛴다(끝나면 처음부터)
            idx = int((time.monotonic() - self.t0) * self.fps) % self.total
            self.cap.set(cv2.CAP_PROP_POS_FRAMES, idx)
        ok, frame = self.cap.read()
        if not ok:
            self.cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
            ok, frame = self.cap.read()
        if not ok:
            raise RuntimeError("영상 파일에서 프레임을 읽지 못했다")
        ok, buf = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, self.q])
        if not ok:
            raise RuntimeError("JPEG 인코딩 실패")
        return buf.tobytes()

    def close(self) -> None:
        self.cap.release()


class MiniMQTT:
    """CONNECT · SUBSCRIBE · PUBLISH(QoS 0) · PINGREQ · DISCONNECT 만 있다. 재접속은 쓰는 쪽이 한다."""

    def __init__(self, broker: str, client_id: str, user: str = "", password: str = "", keepalive: int = 30,
                 on_message: Optional[Callable[[str, bytes], None]] = None,
                 on_close: Optional[Callable[[str], None]] = None):
        self.host, self.port = parse_hostport(broker)
        self.client_id, self.user, self.password, self.keepalive = client_id, user, password, keepalive
        self.on_message, self.on_close = on_message, on_close
        self.sock: Optional[socket.socket] = None
        self.lock = threading.Lock()
        self.alive = False

    @staticmethod
    def _str(s: str) -> bytes:
        b = s.encode()
        return struct.pack(">H", len(b)) + b

    @staticmethod
    def _varint(n: int) -> bytes:
        out = bytearray()
        while True:
            d, n = n % 128, n // 128
            if n:
                d |= 0x80
            out.append(d)
            if not n:
                return bytes(out)

    def _packet(self, kind: int, body: bytes) -> bytes:
        return bytes([kind]) + self._varint(len(body)) + body

    def connect(self) -> None:
        s = socket.create_connection((self.host, self.port), timeout=5)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        flags = 0x02  # clean session
        payload = self._str(self.client_id)
        if self.user:
            flags |= 0x80
            payload += self._str(self.user)
            if self.password:
                flags |= 0x40
                payload += self._str(self.password)
        body = self._str("MQTT") + bytes([4, flags]) + struct.pack(">H", self.keepalive) + payload
        s.sendall(self._packet(0x10, body))
        kind, data = self._read_packet(s)
        if kind != 0x20 or len(data) < 2 or data[1] != 0:
            s.close()
            rc = data[1] if len(data) >= 2 else -1
            raise ConnectionError(f"CONNACK 실패 (kind=0x{kind:02x} rc={rc})")
        s.settimeout(None)
        self.sock, self.alive = s, True
        threading.Thread(target=self._reader, daemon=True).start()
        threading.Thread(target=self._pinger, daemon=True).start()

    def subscribe(self, topic: str) -> None:
        body = struct.pack(">H", 1) + self._str(topic) + b"\x00"
        self._send(self._packet(0x82, body))

    def publish(self, topic: str, payload: bytes) -> None:
        self._send(self._packet(0x30, self._str(topic) + payload))

    def close(self) -> None:
        if self.alive:
            self.alive = False
            try:
                self._send(b"\xe0\x00")
            except OSError:
                pass
        if self.sock:
            try:
                self.sock.close()
            except OSError:
                pass

    def _send(self, b: bytes) -> None:
        if not self.sock:
            raise ConnectionError("MQTT 연결이 없다")
        with self.lock:
            self.sock.sendall(b)

    @staticmethod
    def _read_exact(s: socket.socket, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            chunk = s.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("브로커가 연결을 닫았다")
            buf += chunk
        return bytes(buf)

    def _read_packet(self, s: socket.socket) -> tuple[int, bytes]:
        kind = self._read_exact(s, 1)[0]
        n, mult = 0, 1
        while True:
            d = self._read_exact(s, 1)[0]
            n += (d & 0x7F) * mult
            if not d & 0x80:
                break
            mult *= 128
        return kind, self._read_exact(s, n) if n else b""

    def _reader(self) -> None:
        why = "닫음"
        try:
            while self.alive:
                kind, data = self._read_packet(self.sock)
                if kind & 0xF0 == 0x30:  # PUBLISH
                    qos = (kind >> 1) & 3
                    tlen = struct.unpack_from(">H", data)[0]
                    topic = data[2:2 + tlen].decode(errors="replace")
                    off = 2 + tlen + (2 if qos else 0)
                    if self.on_message:
                        self.on_message(topic, data[off:])
                # SUBACK(0x90)·PINGRESP(0xD0)는 확인만 하고 버린다
        except (OSError, ConnectionError) as e:
            why = str(e)
        finally:
            was = self.alive
            self.alive = False
            if was and self.on_close:
                self.on_close(why)

    def _pinger(self) -> None:
        while self.alive:
            time.sleep(max(1, self.keepalive // 2))
            if self.alive:
                try:
                    self._send(b"\xc0\x00")
                except OSError:
                    return


# ─── 송신기 / 수신기 (프로토콜별) ─────────────────────────────────────────────────

Log = Callable[[str], None]
OnFrame = Callable[[bytes], None]  # 수신기가 완성된 메시지를 넘기는 콜백


class MqttTx:
    def __init__(self, cfg: dict, log: Log):
        self.topic = cfg["mqtt_topic"]
        self.c = MiniMQTT(cfg["mqtt_broker"], f"camtx-{os.getpid()}-{int(time.time()) % 10000}",
                          cfg.get("mqtt_user", ""), cfg.get("mqtt_pass", ""),
                          on_close=lambda why: log(f"[송신 MQTT] 연결 끊김: {why}"))
        self.c.connect()
        log(f"[송신 MQTT] {cfg['mqtt_broker']} 접속, 토픽 {self.topic}")

    def send(self, msg: bytes) -> None:
        self.c.publish(self.topic, msg)

    def close(self) -> None:
        self.c.close()


class MqttRx:
    def __init__(self, cfg: dict, log: Log, on_frame: OnFrame):
        self.c = MiniMQTT(cfg["mqtt_broker"], f"camrx-{os.getpid()}-{int(time.time()) % 10000}",
                          cfg.get("mqtt_user", ""), cfg.get("mqtt_pass", ""),
                          on_message=lambda t, p: on_frame(p),
                          on_close=lambda why: log(f"[수신 MQTT] 연결 끊김: {why}"))
        self.c.connect()
        self.c.subscribe(cfg["mqtt_topic"])
        log(f"[수신 MQTT] {cfg['mqtt_broker']} 접속, 토픽 {cfg['mqtt_topic']} 구독")

    def close(self) -> None:
        self.c.close()


class TcpLink:
    """TCP 서버/클라이언트 공용. 보낼 때는 모든 연결에 길이+메시지, 받을 때는 길이로 잘라 on_frame.

    length_prefix=False 면 길이 없이 메시지만 보낸다 — GW 의 mass-media TCP 입구는 받은 바이트를
    해석 없이 통째로 원문으로 삼으므로, 길이를 붙이면 그 4바이트까지 VDES 로 나간다. 받기는 항상
    길이로 자른다(GW 의 roc-media TCP 출구는 항상 [길이 4B][원문]으로 보낸다)."""

    def __init__(self, cfg: dict, label: str, log: Log, on_frame: Optional[OnFrame] = None,
                 length_prefix: bool = True):
        self.label, self.log, self.on_frame = label, log, on_frame
        self.length_prefix = length_prefix
        self.conns: dict[socket.socket, str] = {}
        self.lock = threading.Lock()
        self.alive = True
        self.listener: Optional[socket.socket] = None
        if cfg["tcp_mode"] == "server":
            port = int(cfg["tcp_port"])
            ls = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            ls.bind(("", port))
            ls.listen(4)
            self.listener = ls
            threading.Thread(target=self._accept, daemon=True).start()
            log(f"[{label} TCP] 포트 {port} 에서 접속 대기")
        else:
            host, port = parse_hostport(cfg["tcp_remote"])
            s = socket.create_connection((host, port), timeout=5)
            s.settimeout(None)
            self._add(s, f"{host}:{port}")
            log(f"[{label} TCP] {host}:{port} 접속")

    def _add(self, s: socket.socket, peer: str) -> None:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with self.lock:
            self.conns[s] = peer
        threading.Thread(target=self._reader, args=(s, peer), daemon=True).start()

    def _accept(self) -> None:
        while self.alive:
            try:
                s, addr = self.listener.accept()
            except OSError:
                return
            self.log(f"[{self.label} TCP] {addr[0]}:{addr[1]} 접속됨")
            self._add(s, f"{addr[0]}:{addr[1]}")

    def _reader(self, s: socket.socket, peer: str) -> None:
        buf = bytearray()
        try:
            while self.alive:
                chunk = s.recv(65536)
                if not chunk:
                    break
                buf += chunk
                while len(buf) >= 4:
                    n = TCP_LEN.unpack_from(buf)[0]
                    if n > 50_000_000:
                        raise ValueError(f"길이 {n} 이 비정상 — 스트림이 어긋났다")
                    if len(buf) < 4 + n:
                        break
                    msg = bytes(buf[4:4 + n])
                    del buf[:4 + n]
                    if self.on_frame:
                        self.on_frame(msg)
        except (OSError, ValueError) as e:
            if self.alive:
                self.log(f"[{self.label} TCP] {peer}: {e}")
        finally:
            with self.lock:
                self.conns.pop(s, None)
            try:
                s.close()
            except OSError:
                pass
            if self.alive:
                self.log(f"[{self.label} TCP] {peer} 끊김")

    def send(self, msg: bytes) -> None:
        data = TCP_LEN.pack(len(msg)) + msg if self.length_prefix else msg
        with self.lock:
            targets = list(self.conns)
        if not targets:
            raise ConnectionError("연결된 상대가 없다")
        for s in targets:
            try:
                s.sendall(data)
            except OSError as e:
                self.log(f"[{self.label} TCP] 보내기 실패: {e}")

    def close(self) -> None:
        self.alive = False
        if self.listener:
            try:
                self.listener.close()
            except OSError:
                pass
        with self.lock:
            socks = list(self.conns)
            self.conns.clear()
        for s in socks:
            try:
                s.close()
            except OSError:
                pass


class UdpTx:
    def __init__(self, cfg: dict, log: Log):
        self.addr = parse_hostport(cfg["udp_remote"])
        self.s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.seq = 0
        log(f"[송신 UDP] {self.addr[0]}:{self.addr[1]} 로 보냄 (조각 {UDP_CHUNK}B)")

    def send(self, msg: bytes) -> None:
        self.seq = (self.seq + 1) & 0xFFFFFFFF
        total = max(1, (len(msg) + UDP_CHUNK - 1) // UDP_CHUNK)
        if total > 0xFFFF:
            raise ValueError(f"메시지 {len(msg)}B 는 UDP 조각 수 한도를 넘는다")
        for i in range(total):
            part = msg[i * UDP_CHUNK:(i + 1) * UDP_CHUNK]
            self.s.sendto(UDP_HDR.pack(UDP_MAGIC, self.seq, i, total) + part, self.addr)

    def close(self) -> None:
        self.s.close()


class UdpRx:
    """조각을 Seq 로 모아 Total 개가 되면 on_frame. 오래된 Seq 는 버린다."""

    def __init__(self, cfg: dict, log: Log, on_frame: OnFrame):
        self.log, self.on_frame = log, on_frame
        port = int(cfg["udp_port"])
        self.s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:  # macOS 는 커널 한도(kern.ipc.maxsockbuf)가 작아 실패할 수 있다. 실패해도 동작한다
            self.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
        except OSError:
            pass
        self.s.bind(("", port))
        self.s.settimeout(0.5)
        self.alive = True
        self.groups: dict[int, dict] = {}
        self.incomplete = 0
        threading.Thread(target=self._loop, daemon=True).start()
        log(f"[수신 UDP] 포트 {port} 에서 받음")

    def _loop(self) -> None:
        while self.alive:
            try:
                d, addr = self.s.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return
            if len(d) < UDP_HDR.size or d[:4] != UDP_MAGIC:
                continue
            _, seq, idx, total = UDP_HDR.unpack_from(d)
            g = self.groups.get(seq)
            if g is None:
                g = self.groups[seq] = {"total": total, "parts": {}, "t": time.monotonic()}
            g["parts"][idx] = d[UDP_HDR.size:]
            if len(g["parts"]) == g["total"]:
                msg = b"".join(g["parts"][i] for i in range(g["total"]))
                del self.groups[seq]
                self.on_frame(msg)
            # 2초 지난 미완성 그룹 정리
            if len(self.groups) > 8:
                cut = time.monotonic() - 2
                old = [k for k, v in self.groups.items() if v["t"] < cut]
                for k in old:
                    del self.groups[k]
                    self.incomplete += 1

    def close(self) -> None:
        self.alive = False
        self.s.close()


class VdesTcpRx(TcpLink):
    """TcpLink 수신과 같지만, 쓰레기가 섞여 와도 연결을 끊지 않는다.

    길이 프레이밍을 그대로 믿는 대신 CAMJ/CAMW 매직을 찾아 그 앞 4B 를 길이로 검증하고,
    들어맞지 않는 바이트는 버린 뒤 다음 매직에서 재동기화한다. 쓰레기 사이의 정상
    [길이 4B][프레임] 메시지만 꺼내므로, 잡음이 계속 섞이는 스트림에서도 수신이 이어진다."""

    MAX_MSG = 65535  # 이보다 큰 길이 값은 가짜 매직으로 본다 (VDES 메시지는 ≤ 한도)

    def __init__(self, cfg: dict, label: str, log: Log, on_frame: OnFrame):
        self.skipped = 0  # 버린 쓰레기 바이트 누적
        self._drop_logged = 0
        super().__init__(cfg, label, log, on_frame)

    def _reader(self, s: socket.socket, peer: str) -> None:
        buf = bytearray()
        try:
            while self.alive:
                chunk = s.recv(65536)
                if not chunk:
                    break
                buf += chunk
                while True:
                    msg = self._extract(buf)
                    if msg is None:
                        break
                    if self.on_frame:
                        self.on_frame(msg)
        except OSError as e:
            if self.alive:
                self.log(f"[{self.label} TCP] {peer}: {e}")
        finally:
            with self.lock:
                self.conns.pop(s, None)
            try:
                s.close()
            except OSError:
                pass
            if self.alive:
                self.log(f"[{self.label} TCP] {peer} 끊김")

    def _drop(self, n: int) -> None:
        if n <= 0:
            return
        self.skipped += n
        self._drop_logged += 1
        if self._drop_logged <= 3:
            self.log(f"[{self.label} TCP] 쓰레기 {n}B 건너뜀 (누적 {self.skipped:,}B — 이후는 상태 줄에만)")

    def _extract(self, buf: bytearray) -> Optional[bytes]:
        """버퍼에서 메시지 하나를 꺼낸다. 아직 안 모였으면 None. 쓰레기는 버리고 센다."""
        i = 4
        while True:
            cands = [x for x in (buf.find(FRAME_MAGIC, i), buf.find(WEBP_MAGIC, i)) if x >= 0]
            if not cands:
                drop = len(buf) - 8  # 꼬리에 길이 4B + 매직 4B 가 걸쳐 있을 수 있어 8B 는 남긴다
                if drop > 0:
                    del buf[:drop]
                    self._drop(drop)
                return None
            p = min(cands)
            n = int.from_bytes(buf[p - 4:p], "big") if p >= 4 else -1
            if FRAME_HDR.size <= n <= self.MAX_MSG:
                if len(buf) < p + n:  # 메시지 완성 대기 — 앞의 쓰레기만 정리
                    if p > 4:
                        del buf[:p - 4]
                        self._drop(p - 4)
                    return None
                msg = bytes(buf[p:p + n])
                self._drop(p - 4)
                del buf[:p + n]
                return msg
            i = p + 1  # 길이가 안 맞는 가짜 매직 — 다음 후보에서 다시


class McastTx:
    """UDP 멀티캐스트 송신. 메시지 하나 = 데이터그램 하나 — 조각을 내지 않으므로 VDES 한도 안의 작은 메시지용."""

    def __init__(self, cfg: dict, log: Log):
        self.addr = parse_hostport(cfg["mcast_group"])
        self.s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        ttl = int(str(cfg.get("mcast_ttl", "1")).strip() or 1)
        self.s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, struct.pack("B", ttl))
        iface = str(cfg.get("mcast_iface", "")).strip()
        if iface:
            self.s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(iface))
        log(f"[송신 멀티캐스트] 그룹 {self.addr[0]}:{self.addr[1]} TTL {ttl}" + (f" 인터페이스 {iface}" if iface else ""))

    def send(self, msg: bytes) -> None:
        self.s.sendto(msg, self.addr)

    def close(self) -> None:
        self.s.close()


class McastRx:
    """UDP 멀티캐스트 수신. 그룹에 가입하고 데이터그램 하나를 메시지 하나로 on_frame 에 넘긴다."""

    def __init__(self, cfg: dict, log: Log, on_frame: OnFrame):
        group, port = parse_hostport(cfg["mcast_group"])
        iface = str(cfg.get("mcast_iface", "")).strip()
        self.on_frame = on_frame
        self.s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.s.bind(("", port))
        self.s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP,
                          socket.inet_aton(group) + socket.inet_aton(iface or "0.0.0.0"))
        self.s.settimeout(0.5)
        self.alive = True
        threading.Thread(target=self._loop, daemon=True).start()
        log(f"[수신 멀티캐스트] 그룹 {group}:{port} 가입" + (f" 인터페이스 {iface}" if iface else ""))

    def _loop(self) -> None:
        while self.alive:
            try:
                d, _ = self.s.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return
            self.on_frame(d)

    def close(self) -> None:
        self.alive = False
        self.s.close()


# ─── 프로토콜별 송신기·수신기 만들기 ───────────────────────────────────────────────

def make_tx(cfg: dict, label: str, log: Log):
    proto = cfg["proto"]
    if proto == "mqtt":
        return MqttTx(cfg, log)
    if proto == "tcp":
        return TcpLink(cfg, label, log)
    return UdpTx(cfg, log)


def make_rx(cfg: dict, label: str, log: Log, on_msg: OnFrame):
    proto = cfg["proto"]
    if proto == "mqtt":
        return MqttRx(cfg, log, on_msg)
    if proto == "tcp":
        return TcpLink(cfg, label, log, on_msg)
    return UdpRx(cfg, log, on_msg)


# ─── 화면 ────────────────────────────────────────────────────────────────────────

PROTOS = [("mqtt", "MQTT"), ("tcp", "TCP"), ("udp", "UDP 유니캐스트")]
VDES_PROTOS = [("tcp", "TCP"), ("mcast", "UDP 멀티캐스트")]
PREVIEW = (560, 400)
IMAGE_TYPES = [("이미지", "*.jpg *.jpeg *.png *.gif *.bmp *.webp *.tif *.tiff"), ("모든 파일", "*.*")]
VIDEO_TYPES = [("영상", "*.mp4 *.avi *.mov *.mkv *.webm *.wmv"), ("모든 파일", "*.*")]


class Tab:
    """탭 하나의 공통 부분: 프로토콜 라디오, 프로토콜별 입력 칸, 미리보기, 상태 줄."""

    def __init__(self, app: "App", nb: ttk.Notebook, title: str, cfg: dict, label: str, protos=PROTOS):
        self.app, self.cfg, self.label = app, cfg, label
        self.frame = ttk.Frame(nb, padding=8)
        nb.add(self.frame, text=title)
        self.vars: dict[str, tk.Variable] = {}
        keys = [k for k, _ in protos]
        proto = cfg.get("proto", keys[0])
        self.proto = tk.StringVar(value=proto if proto in keys else keys[0])
        self.top = ttk.Frame(self.frame)  # 탭별 고유 칸(소스·파일)이 들어간다
        self.top.pack(fill="x")
        row = ttk.Frame(self.frame)
        row.pack(fill="x", pady=(6, 0))
        ttk.Label(row, text="프로토콜").pack(side="left")
        for key, text in protos:
            ttk.Radiobutton(row, text=text, value=key, variable=self.proto, command=self._show_proto).pack(side="left", padx=4)
        self.box = ttk.Frame(self.frame)
        self.box.pack(fill="x", pady=4)
        self.proto_frames = {k: ttk.Frame(self.box) for k in keys}
        if "mqtt" in self.proto_frames:
            self.mqtt_fields(self.proto_frames["mqtt"])
        if "tcp" in self.proto_frames:
            self.tcp_fields(self.proto_frames["tcp"])
        if "mcast" in self.proto_frames:
            self.mcast_fields(self.proto_frames["mcast"])
        self.btns = ttk.Frame(self.frame)
        self.btns.pack(fill="x", pady=4)
        self.running = False

    def var(self, key: str, default="") -> tk.StringVar:
        if key not in self.vars:
            self.vars[key] = tk.StringVar(value=str(self.cfg.get(key, default)))
        return self.vars[key]

    def entry(self, parent, text: str, key: str, width=18, row=0, col=0, **kw):
        ttk.Label(parent, text=text).grid(row=row, column=col, sticky="e", padx=(0, 4), pady=2)
        e = ttk.Entry(parent, textvariable=self.var(key), width=width, **kw)
        e.grid(row=row, column=col + 1, sticky="w", pady=2, padx=(0, 10))
        return e

    def mqtt_fields(self, f: ttk.Frame) -> None:
        self.entry(f, "브로커", "mqtt_broker", 20, 0, 0)
        self.entry(f, "토픽", "mqtt_topic", 20, 0, 2)
        self.entry(f, "사용자", "mqtt_user", 12, 1, 0)
        self.entry(f, "비밀번호", "mqtt_pass", 12, 1, 2, show="*")

    def tcp_fields(self, f: ttk.Frame) -> None:
        mode = self.var("tcp_mode", "client")
        ttk.Radiobutton(f, text="클라이언트(상대에 접속)", value="client", variable=mode).grid(row=0, column=0, columnspan=2, sticky="w")
        ttk.Radiobutton(f, text="서버(접속 대기)", value="server", variable=mode).grid(row=0, column=2, columnspan=2, sticky="w")
        self.entry(f, "상대 주소", "tcp_remote", 20, 1, 0)
        self.entry(f, "대기 포트", "tcp_port", 8, 1, 2)

    def mcast_fields(self, f: ttk.Frame) -> None:
        self.entry(f, "그룹 주소", "mcast_group", 18, 0, 0)
        self.entry(f, "TTL(송신)", "mcast_ttl", 4, 0, 2)
        self.entry(f, "인터페이스 IP(빈칸=기본)", "mcast_iface", 14, 1, 0)

    def _show_proto(self) -> None:
        for f in self.proto_frames.values():
            f.pack_forget()
        self.proto_frames[self.proto.get()].pack(fill="x", anchor="w")

    def finish(self) -> None:
        """하위 클래스가 고유 칸을 다 만든 뒤 부른다 — 미리보기와 상태 줄을 맨 아래에 둔다."""
        self._show_proto()
        self.preview = ttk.Label(self.frame, anchor="center", relief="sunken", background="#202020")
        self.preview.pack(fill="both", expand=True, pady=4)
        self.status = ttk.Label(self.frame, text="정지", foreground="gray")
        self.status.pack(anchor="w")
        self._img = None

    def collect(self) -> dict:
        out = {k: v.get() for k, v in self.vars.items()}
        out["proto"] = self.proto.get()
        return out

    def show(self, data: bytes) -> Optional[Image.Image]:
        try:
            im = Image.open(io.BytesIO(data))
            im.load()
            # 미리보기 영역에 비율을 지키며 꽉 차게 — 작은 프레임(VDES)은 확대, 큰 프레임은 축소
            w, h = self.preview.winfo_width() - 4, self.preview.winfo_height() - 4
            if w < 50 or h < 50:  # 아직 배치 전이면 기본 크기
                w, h = PREVIEW
            scale = min(w / im.width, h / im.height)
            shown = im.resize((max(1, round(im.width * scale)), max(1, round(im.height * scale))), Image.LANCZOS)
            self._img = ImageTk.PhotoImage(shown)
            self.preview.configure(image=self._img)
            return im
        except Exception as e:  # 깨진 데이터
            self.status.configure(text=f"표시 실패: {e}", foreground="red")
            return None

    def set_state(self, running: bool, text: str) -> None:
        self.running = running
        self.status.configure(text=text, foreground="green" if running else "gray")

    def tick(self) -> None:
        pass

    def stop(self) -> None:
        pass


# ─── 영상 송신 ───────────────────────────────────────────────────────────────────

class VideoFileUI:
    """'영상 파일' 소스 라디오·경로 칸·열기 버튼이 있는 송신 탭의 공통 코드. self.source 가 있어야 한다."""

    def video_file_row(self, f: ttk.Frame, row: int) -> None:
        ttk.Radiobutton(f, text="영상 파일", value="file", variable=self.source).grid(row=row, column=0, sticky="w")
        ttk.Entry(f, textvariable=self.var("video_file"), width=42).grid(row=row, column=1, columnspan=2, sticky="w", pady=2)
        ttk.Button(f, text="열기…", command=self.pick_video).grid(row=row, column=3, sticky="w")

    def pick_video(self) -> None:
        p = filedialog.askopenfilename(title="보낼 영상 파일", filetypes=VIDEO_TYPES)
        if p:
            self.var("video_file").set(p)
            self.source.set("file")

    def file_source(self, cfg: dict, quality: int) -> VideoFileSource:
        try:
            return VideoFileSource(cfg.get("video_file", "").strip(), quality)
        except ImportError:
            raise RuntimeError("영상 파일 재생에는 OpenCV 가 필요하다: pip install -r requirements.txt")


class CamFind:
    """카메라 콤보(self.cam)·찾기 버튼(self.find_btn)이 있는 탭의 카메라 탐색 공통 코드."""

    def find_cameras(self) -> None:
        self.find_btn.configure(state="disabled", text="찾는 중…")
        self.app.log("[카메라] 0‥5 번을 열어 본다. 몇 초 걸린다.")
        threading.Thread(target=self._find, daemon=True).start()

    def _find(self) -> None:
        names = os_camera_names()
        try:
            found = probe_cameras()
        except ImportError:
            found = None
        self.app.q.put(("cameras", (self, found, names)))

    def cameras_found(self, found, names) -> None:
        self.find_btn.configure(state="normal", text="카메라 찾기")
        if names:
            self.app.log("[카메라] OS 가 아는 장치: " + " / ".join(names) + "  (번호 순서와 같다는 보장은 없다)")
        if found is None:
            self.app.log("[카메라] OpenCV 가 없어 번호를 확인하지 못했다. 설치: pip install -r requirements.txt")
            return
        if not found:
            self.app.log("[카메라] OpenCV 로 열리는 카메라가 없다.")
            self.cam.configure(values=[])
            return
        vals = [f"{i} — {w}x{h}" for i, w, h in found]
        self.cam.configure(values=vals)
        self.cam.set(vals[0])
        self.app.log("[카메라] 열리는 번호: " + ", ".join(vals))


class VideoTx(VideoFileUI, CamFind, Tab):
    def __init__(self, app, nb, cfg):
        super().__init__(app, nb, "영상 송신", cfg, "영상 송신")
        f = self.top
        self.source = self.var("source", "pattern")
        ttk.Radiobutton(f, text="테스트 패턴", value="pattern", variable=self.source).grid(row=0, column=0, sticky="w")
        ttk.Radiobutton(f, text="카메라", value="camera", variable=self.source).grid(row=0, column=1, sticky="w")
        self.cam = ttk.Combobox(f, textvariable=self.var("camera", "0"), width=28, values=[str(self.cfg.get("camera", "0"))])
        self.cam.grid(row=0, column=2, sticky="w", padx=4)
        self.find_btn = ttk.Button(f, text="카메라 찾기", command=self.find_cameras)
        self.find_btn.grid(row=0, column=3, sticky="w")
        self.entry(f, "가로", "width", 6, 1, 0)
        self.entry(f, "세로", "height", 6, 1, 2)
        g = ttk.Frame(f)
        g.grid(row=1, column=4, columnspan=4, sticky="w")
        self.entry(g, "fps", "fps", 4, 0, 0)
        self.entry(g, "JPEG 품질", "quality", 4, 0, 2)
        self.video_file_row(f, 2)
        self.btn = ttk.Button(self.btns, text="송신 시작", command=self.toggle)
        self.btn.pack(side="left")
        self.finish()
        self.tx = self.src_obj = None
        self.seq = self.sent = self.bytes = 0
        self.t0 = 0.0

    def toggle(self) -> None:
        self.stop() if self.running else self.start()

    def start(self) -> None:
        cfg = self.collect()
        log = self.app.log
        try:
            w, h, q = int(cfg["width"]), int(cfg["height"]), int(cfg["quality"])
            self.fps = max(1, float(cfg["fps"]))
            if cfg["source"] == "camera":
                idx = int(str(cfg["camera"]).split("—")[0].strip() or 0)
                try:
                    self.src_obj = CameraSource(idx, w, h, q)
                except ImportError:
                    log("[영상 송신] OpenCV 가 없다. 설치: pip install -r requirements.txt  (지금은 테스트 패턴을 쓴다)")
                    self.src_obj = PatternSource(w, h, q)
            elif cfg["source"] == "file":
                self.src_obj = self.file_source(cfg, q)  # 가로·세로 칸은 쓰지 않고 파일 해상도 그대로 보낸다
            else:
                self.src_obj = PatternSource(w, h, q)
            self.tx = make_tx(cfg, self.label, log)
        except Exception as e:
            log(f"[영상 송신] 시작 실패: {e}")
            self._cleanup()
            return
        self.sent = self.bytes = 0
        self.t0 = time.monotonic()
        self.btn.configure(text="송신 정지")
        self.set_state(True, "송신 중")
        threading.Thread(target=self._loop, daemon=True).start()

    def _loop(self) -> None:
        interval = 1.0 / self.fps
        next_t = time.monotonic()
        while self.running:
            try:
                jpeg = self.src_obj.read()
                self.seq += 1
                msg = pack_frame(self.seq, jpeg)
                self.tx.send(msg)
                self.sent += 1
                self.bytes += len(msg)
                self.app.q.put(("video_tx", jpeg))
            except Exception as e:
                self.app.q.put(("log", f"[영상 송신] {e}"))
                time.sleep(0.5)
            next_t += interval
            delay = next_t - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            else:
                next_t = time.monotonic()
        self._cleanup()

    def _cleanup(self) -> None:
        for o in (self.tx, self.src_obj):
            if o:
                try:
                    o.close()
                except Exception:
                    pass
        self.tx = self.src_obj = None

    def stop(self) -> None:
        if not self.running:
            return
        self.set_state(False, "정지")
        self.btn.configure(text="송신 시작")
        self.app.log(f"[영상 송신] 정지. 보낸 프레임 {self.sent}, {self.bytes:,}B")

    def tick(self) -> None:
        if self.running:
            el = max(0.001, time.monotonic() - self.t0)
            self.status.configure(text=f"송신 중  {self.sent} 프레임  {self.sent / el:.1f} fps  {self.bytes / el / 1024:.0f} KB/s")


# ─── 영상 수신 ───────────────────────────────────────────────────────────────────

class VideoRx(Tab):
    QKIND = "video_rx"  # 미리보기 큐의 종류이자 App.tabs 의 키

    def __init__(self, app, nb, cfg):
        super().__init__(app, nb, "영상 수신", cfg, "영상 수신")
        self.udp_fields()
        self.btn = ttk.Button(self.btns, text="수신 시작", command=self.toggle)
        self.btn.pack(side="left")
        self.finish()
        self.rx = None
        self.got = self.bytes = self.bad = self.lost = self.latency = 0
        self.last_seq = None
        self.t0 = 0.0

    def udp_fields(self) -> None:
        self.entry(self.proto_frames["udp"], "받는 포트", "udp_port", 8, 0, 0)

    def toggle(self) -> None:
        self.stop() if self.running else self.start()

    def _make(self, cfg: dict):
        return make_rx(cfg, self.label, self.app.log, self._on_msg)

    def start(self) -> None:
        cfg = self.collect()
        try:
            self.rx = self._make(cfg)
        except Exception as e:
            self.app.log(f"[{self.label}] 시작 실패: {e}")
            self.rx = None
            return
        self.got = self.bytes = self.bad = self.lost = 0
        self.last_seq = None
        self.t0 = time.monotonic()
        self.btn.configure(text="수신 정지")
        self.set_state(True, "수신 대기")

    def _on_msg(self, msg: bytes) -> None:
        """수신 스레드에서 불린다. 헤더만 풀고 화면 표시는 UI 스레드로 넘긴다."""
        try:
            seq, ts, jpeg = unpack_frame(msg)
        except ValueError as e:
            self.bad += 1
            if self.bad <= 3:
                self.app.q.put(("log", f"[{self.label}] 영상 프레임이 아님: {e}"))
            return
        if self.last_seq is not None and seq > self.last_seq + 1:
            self.lost += seq - self.last_seq - 1
        self.last_seq = seq
        self.got += 1
        self.bytes += len(msg)
        self.latency = now_ms() - ts
        self.app.q.put((self.QKIND, jpeg))

    def stop(self) -> None:
        if not self.running:
            return
        self.set_state(False, "정지")
        if self.rx:
            try:
                self.rx.close()
            except Exception:
                pass
            self.rx = None
        self.btn.configure(text="수신 시작")
        self.app.log(f"[{self.label}] 정지. 받은 프레임 {self.got}, {self.bytes:,}B, 빠짐 {self.lost}, 형식 아님 {self.bad}")

    def tick(self) -> None:
        if self.running:
            el = max(0.001, time.monotonic() - self.t0)
            self.status.configure(
                text=f"수신 중  {self.got} 프레임  {self.got / el:.1f} fps  {self.bytes / el / 1024:.0f} KB/s"
                     f"  지연 {self.latency} ms  빠짐 {self.lost}")


# ─── 이미지 송신 ─────────────────────────────────────────────────────────────────

class ImageTx(Tab):
    def __init__(self, app, nb, cfg):
        super().__init__(app, nb, "이미지 송신", cfg, "이미지 송신")
        f = self.top
        self.entry(f, "파일", "file", 48, 0, 0)
        ttk.Button(f, text="열기…", command=self.pick).grid(row=0, column=2, sticky="w")
        self.info = ttk.Label(f, text="", foreground="gray")
        self.info.grid(row=1, column=0, columnspan=3, sticky="w")
        self.conn_btn = ttk.Button(self.btns, text="연결", command=self.toggle)
        self.conn_btn.pack(side="left")
        self.send_btn = ttk.Button(self.btns, text="보내기", command=self.send, state="disabled")
        self.send_btn.pack(side="left", padx=6)
        self.finish()
        self.tx = None
        self.data = b""
        self.seq = 0
        if self.cfg.get("file"):
            self.load(self.cfg["file"], quiet=True)

    def pick(self) -> None:
        p = filedialog.askopenfilename(title="보낼 이미지", filetypes=IMAGE_TYPES)
        if p:
            self.var("file").set(p)
            self.load(p)

    def load(self, path: str, quiet=False) -> None:
        try:
            with open(path, "rb") as fh:
                self.data = fh.read()
            im = self.show(self.data)
            desc = f"{im.format} {im.width}x{im.height}" if im else "이미지로 열리지 않음(바이트는 그대로 보낸다)"
            self.info.configure(text=f"{os.path.basename(path)}  {len(self.data):,}B  {desc}")
            if not quiet:
                self.app.log(f"[이미지 송신] 파일 읽음: {path} ({len(self.data):,}B)")
        except OSError as e:
            self.data = b""
            self.info.configure(text=f"읽기 실패: {e}")
            if not quiet:
                self.app.log(f"[이미지 송신] 파일 읽기 실패: {e}")

    def toggle(self) -> None:
        self.stop() if self.running else self.start()

    def start(self) -> None:
        cfg = self.collect()
        try:
            self.tx = make_tx(cfg, self.label, self.app.log)
        except Exception as e:
            self.app.log(f"[이미지 송신] 연결 실패: {e}")
            self.tx = None
            return
        self.conn_btn.configure(text="끊기")
        self.send_btn.configure(state="normal")
        self.set_state(True, "연결됨 — 보내기를 누르면 파일을 한 번 보낸다")

    def send(self) -> None:
        path = self.var("file").get()
        if path and not self.data:
            self.load(path)
        if not self.data:
            self.app.log("[이미지 송신] 보낼 파일이 없다. 열기… 로 고른다")
            return
        self.seq += 1
        msg = pack_image(self.seq, path, self.data)
        try:
            self.tx.send(msg)
        except Exception as e:
            self.app.log(f"[이미지 송신] 보내기 실패: {e}")
            return
        self.app.log(f"[이미지 송신] #{self.seq} {os.path.basename(path)} {len(msg):,}B 보냄 ({self.proto.get().upper()})")
        self.status.configure(text=f"연결됨 — 보낸 횟수 {self.seq}", foreground="green")

    def stop(self) -> None:
        if not self.running:
            return
        self.set_state(False, "정지")
        if self.tx:
            try:
                self.tx.close()
            except Exception:
                pass
            self.tx = None
        self.conn_btn.configure(text="연결")
        self.send_btn.configure(state="disabled")
        self.app.log("[이미지 송신] 끊음")


# ─── 이미지 수신 ─────────────────────────────────────────────────────────────────

class ImageRx(VideoRx):
    def __init__(self, app, nb, cfg):
        Tab.__init__(self, app, nb, "이미지 수신", cfg, "이미지 수신")
        self.udp_fields()
        self.btn = ttk.Button(self.btns, text="수신 시작", command=self.toggle)
        self.btn.pack(side="left")
        ttk.Button(self.btns, text="마지막 이미지 저장…", command=self.save_last).pack(side="left", padx=6)
        self.autosave = tk.BooleanVar(value=str(self.cfg.get("autosave", "0")) == "1")
        ttk.Checkbutton(self.btns, text=f"받는 대로 received 폴더에 저장", variable=self.autosave).pack(side="left")
        self.finish()
        self.rx = None
        self.got = self.bytes = self.bad = self.lost = self.latency = 0
        self.last_seq = None
        self.last: Optional[tuple[str, bytes]] = None
        self.t0 = 0.0

    def collect(self) -> dict:
        out = super().collect()
        out["autosave"] = "1" if self.autosave.get() else "0"
        return out

    def _on_msg(self, msg: bytes) -> None:
        try:
            seq, ts, name, data = unpack_image(msg)
        except ValueError as e:
            self.bad += 1
            if self.bad <= 3:
                self.app.q.put(("log", f"[이미지 수신] 이미지 메시지가 아님: {e}"))
            return
        self.got += 1
        self.bytes += len(msg)
        self.latency = now_ms() - ts
        self.app.q.put(("image_rx", (seq, name, data)))

    def image_in(self, seq: int, name: str, data: bytes) -> None:
        self.last = (name, data)
        im = self.show(data)
        desc = f"{im.format} {im.width}x{im.height}" if im else "이미지로 열리지 않음"
        self.app.log(f"[이미지 수신] #{seq} {name} {len(data):,}B {desc} 지연 {self.latency} ms")
        if self.autosave.get():
            self._save(os.path.join(RECEIVED_DIR, f"{time.strftime('%Y%m%d_%H%M%S')}_{seq}_{name or 'image.bin'}"), data)

    def _save(self, path: str, data: bytes) -> None:
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as fh:
                fh.write(data)
            self.app.log(f"[이미지 수신] 저장: {path}")
        except OSError as e:
            self.app.log(f"[이미지 수신] 저장 실패: {e}")

    def save_last(self) -> None:
        if not self.last:
            self.app.log("[이미지 수신] 아직 받은 이미지가 없다")
            return
        name, data = self.last
        p = filedialog.asksaveasfilename(title="받은 이미지 저장", initialfile=name or "image.bin")
        if p:
            self._save(p, data)

    def tick(self) -> None:
        if self.running:
            self.status.configure(text=f"수신 중  받은 이미지 {self.got}  {self.bytes:,}B  형식 아님 {self.bad}")

    def stop(self) -> None:
        if not self.running:
            return
        self.set_state(False, "정지")
        if self.rx:
            try:
                self.rx.close()
            except Exception:
                pass
            self.rx = None
        self.btn.configure(text="수신 시작")
        self.app.log(f"[이미지 수신] 정지. 받은 이미지 {self.got}, {self.bytes:,}B, 형식 아님 {self.bad}")


# ─── VDES 송신 ───────────────────────────────────────────────────────────────────

class VdesTx(VideoFileUI, CamFind, Tab):
    """영상을 VDES short 메시지 한도(기본 670B) 이하의 WebP 메시지 하나로 만들어 낮은 fps(기본 1)로 보낸다.

    선택한 최대 해상도에서 품질을 자동으로 낮추고, 품질 0 으로도 한도를 넘으면 해상도 사다리를
    한 단계 내려가므로 어떤 장면이든 메시지가 한도를 넘지 않는다. 프레임 = 메시지 1:1 이라
    멀티캐스트에서 조각 재조립이 없고, 메시지 하나를 잃어도 그 프레임만 빠진다."""

    def __init__(self, app, nb, cfg):
        super().__init__(app, nb, "VDES 송신", cfg, "VDES 송신", protos=VDES_PROTOS)
        f = self.top
        self.source = self.var("source", "pattern")
        ttk.Radiobutton(f, text="테스트 패턴", value="pattern", variable=self.source).grid(row=0, column=0, sticky="w")
        ttk.Radiobutton(f, text="카메라", value="camera", variable=self.source).grid(row=0, column=1, sticky="w")
        self.cam = ttk.Combobox(f, textvariable=self.var("camera", "0"), width=28, values=[str(self.cfg.get("camera", "0"))])
        self.cam.grid(row=0, column=2, sticky="w", padx=4)
        self.find_btn = ttk.Button(f, text="카메라 찾기", command=self.find_cameras)
        self.find_btn.grid(row=0, column=3, sticky="w")
        self.video_file_row(f, 1)
        ttk.Label(f, text="최대 해상도").grid(row=2, column=0, sticky="e", padx=(0, 4), pady=2)
        self.res = ttk.Combobox(f, textvariable=self.var("max_res", "224x168"), width=9, state="readonly",
                                values=[f"{w}x{h}" for w, h in VDES_LADDER])
        self.res.grid(row=2, column=1, sticky="w")
        g = ttk.Frame(f)
        g.grid(row=2, column=2, columnspan=2, sticky="w")
        self.entry(g, "fps", "fps", 5, 0, 0)
        self.entry(g, "메시지 한도(B)", "limit", 6, 0, 2)
        self.lenhdr = tk.BooleanVar(value=str(self.cfg.get("tcp_lenhdr", "0")) == "1")
        ttk.Checkbutton(g, text="TCP 길이 헤더 (테스터 직결용 — GW 로 보낼 때는 끈다)",
                        variable=self.lenhdr).grid(row=0, column=4, sticky="w", padx=(10, 0))
        self.btn = ttk.Button(self.btns, text="송신 시작", command=self.toggle)
        self.btn.pack(side="left")
        self.finish()
        self.tx = self.src_obj = None
        self.seq = self.sent = self.bytes = self.skipped = 0
        self.last_desc = ""
        self.t0 = 0.0

    def collect(self) -> dict:
        out = super().collect()
        out["tcp_lenhdr"] = "1" if self.lenhdr.get() else "0"
        return out

    def toggle(self) -> None:
        self.stop() if self.running else self.start()

    def start(self) -> None:
        cfg = self.collect()
        log = self.app.log
        try:
            _webp_bytes(Image.new("RGB", (8, 8)), 50)  # Pillow 에 WebP 가 빠졌으면 여기서 바로 알린다
            self.fps = max(0.05, float(cfg["fps"]))
            self.limit = int(cfg["limit"])
            if self.limit <= FRAME_HDR.size:
                raise ValueError(f"한도 {self.limit}B 가 헤더 {FRAME_HDR.size}B 이하다")
            sizes = [f"{w}x{h}" for w, h in VDES_LADDER]
            self.res_idx = sizes.index(cfg["max_res"]) if cfg.get("max_res") in sizes else 0
            if cfg["source"] == "camera":
                idx = int(str(cfg["camera"]).split("—")[0].strip() or 0)
                try:
                    self.src_obj = CameraSource(idx, 640, 480, 85)
                except ImportError:
                    log("[VDES 송신] OpenCV 가 없다. 설치: pip install -r requirements.txt  (지금은 테스트 패턴을 쓴다)")
                    self.src_obj = PatternSource(640, 480, 85)
            elif cfg["source"] == "file":
                self.src_obj = self.file_source(cfg, 85)
            else:
                self.src_obj = PatternSource(640, 480, 85)
            self.tx = (TcpLink(cfg, self.label, log, length_prefix=cfg["tcp_lenhdr"] == "1")
                       if cfg["proto"] == "tcp" else McastTx(cfg, log))
        except Exception as e:
            log(f"[VDES 송신] 시작 실패: {e}")
            self._cleanup()
            return
        self.sent = self.bytes = self.skipped = 0
        self.t0 = time.monotonic()
        self.btn.configure(text="송신 정지")
        self.set_state(True, "송신 중")
        threading.Thread(target=self._loop, daemon=True).start()

    def _loop(self) -> None:
        interval = 1.0 / self.fps
        budget = self.limit - FRAME_HDR.size
        next_t = time.monotonic()
        while self.running:
            try:
                img = Image.open(io.BytesIO(self.src_obj.read())).convert("RGB")
                enc = encode_webp_under(img, budget, self.res_idx)
                if enc is None:
                    self.skipped += 1
                    self.app.q.put(("log", f"[VDES 송신] 한도 {self.limit}B 안에 인코딩하지 못해 프레임을 건너뜀"))
                else:
                    (w, h), q, data = enc
                    self.seq += 1
                    msg = pack_frame(self.seq, data, WEBP_MAGIC)
                    self.tx.send(msg)
                    self.sent += 1
                    self.bytes += len(msg)
                    self.last_desc = f"{w}x{h} q{q} {len(msg)}B"
                    self.app.q.put(("log", f"[VDES 송신] #{self.seq} {w}x{h} q{q} 이미지 {len(data)}B + 헤더 {FRAME_HDR.size}B = 메시지 {len(msg)}B"))
                    self.app.q.put(("vdes_tx", data))
            except Exception as e:
                self.app.q.put(("log", f"[VDES 송신] {e}"))
                time.sleep(0.5)
            next_t += interval
            delay = next_t - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            else:
                next_t = time.monotonic()
        self._cleanup()

    def _cleanup(self) -> None:
        for o in (self.tx, self.src_obj):
            if o:
                try:
                    o.close()
                except Exception:
                    pass
        self.tx = self.src_obj = None

    def stop(self) -> None:
        if not self.running:
            return
        self.set_state(False, "정지")
        self.btn.configure(text="송신 시작")
        self.app.log(f"[VDES 송신] 정지. 보낸 프레임 {self.sent}, {self.bytes:,}B, 건너뜀 {self.skipped}")

    def tick(self) -> None:
        if self.running:
            el = max(0.001, time.monotonic() - self.t0)
            text = f"송신 중  {self.sent} 프레임  {self.sent / el:.2f} fps  마지막 {self.last_desc}"
            if self.skipped:
                text += f"  건너뜀 {self.skipped}"
            self.status.configure(text=text)


# ─── VDES 수신 ───────────────────────────────────────────────────────────────────

class VdesRx(VideoRx):
    """VDES 메시지(WebP 프레임)를 TCP 나 UDP 멀티캐스트로 받아 그린다. 통계·표시는 VideoRx 와 같다."""

    QKIND = "vdes_rx"

    def __init__(self, app, nb, cfg):
        Tab.__init__(self, app, nb, "VDES 수신", cfg, "VDES 수신", protos=VDES_PROTOS)
        self.btn = ttk.Button(self.btns, text="수신 시작", command=self.toggle)
        self.btn.pack(side="left")
        self.finish()
        self.rx = None
        self.got = self.bytes = self.bad = self.lost = self.latency = 0
        self.last_seq = None
        self.t0 = 0.0

    def _make(self, cfg: dict):
        if cfg["proto"] == "tcp":
            return VdesTcpRx(cfg, self.label, self.app.log, self._on_msg)
        return McastRx(cfg, self.app.log, self._on_msg)

    def _on_msg(self, msg: bytes) -> None:
        """VideoRx 와 같되, 깨진 이미지는 디코딩 검증으로 걸러 정상 프레임만 표출·집계하고
        프레임마다 해상도·크기를 로그에 남긴다 (fps 가 낮아 부담 없다)."""
        try:
            seq, ts, data = unpack_frame(msg)
        except ValueError as e:
            self.bad += 1
            if self.bad <= 3:
                self.app.q.put(("log", f"[{self.label}] 영상 프레임이 아님: {e} (이후는 상태 줄에만 센다)"))
            return
        try:  # 매직은 맞아도 내용이 깨졌으면 여기서 버린다 — 화면에는 정상 프레임만 간다
            im = Image.open(io.BytesIO(data))
            im.load()
            w, h = im.size
        except Exception:
            self.bad += 1
            if self.bad <= 3:
                self.app.q.put(("log", f"[{self.label}] #{seq} 이미지가 깨져 버림 ({len(data)}B)"))
            return
        if self.last_seq is not None and seq > self.last_seq + 1:
            self.lost += seq - self.last_seq - 1
        self.last_seq = seq
        self.got += 1
        self.bytes += len(msg)
        self.latency = now_ms() - ts
        self.app.q.put(("log", f"[VDES 수신] #{seq} {w}x{h} 이미지 {len(data)}B, 메시지 {len(msg)}B, 지연 {self.latency} ms"))
        self.app.q.put((self.QKIND, data))

    def tick(self) -> None:
        if self.running:
            el = max(0.001, time.monotonic() - self.t0)
            text = (f"수신 중  {self.got} 프레임  {self.got / el:.2f} fps  지연 {self.latency} ms"
                    f"  빠짐 {self.lost}  버림 {self.bad}")
            junk = getattr(self.rx, "skipped", 0)
            if junk:
                text += f"  쓰레기 {junk:,}B"
            self.status.configure(text=text)


# ─── 앱 ─────────────────────────────────────────────────────────────────────────

class App:
    def __init__(self, root: tk.Tk):
        self.root = root
        root.title("영상·이미지 송수신 테스트 — MQTT · TCP · UDP")
        self.q: queue.Queue = queue.Queue()
        cfg = self._load()
        nb = ttk.Notebook(root)
        nb.pack(fill="both", expand=True, padx=6, pady=6)
        self.tabs = {
            "video_tx": VideoTx(self, nb, cfg["video_tx"]),
            "video_rx": VideoRx(self, nb, cfg["video_rx"]),
            "image_tx": ImageTx(self, nb, cfg["image_tx"]),
            "image_rx": ImageRx(self, nb, cfg["image_rx"]),
            "vdes_tx": VdesTx(self, nb, cfg["vdes_tx"]),
            "vdes_rx": VdesRx(self, nb, cfg["vdes_rx"]),
        }
        bottom = ttk.Frame(root, padding=(6, 0, 6, 6))
        bottom.pack(fill="both")
        bar = ttk.Frame(bottom)
        bar.pack(fill="x")
        ttk.Label(bar, text="로그").pack(side="left")
        ttk.Button(bar, text="지우기", command=lambda: self.logbox.delete("1.0", "end")).pack(side="right")
        mono = {"Windows": "Consolas", "Darwin": "Menlo"}.get(platform.system(), "DejaVu Sans Mono")
        self.logbox = scrolledtext.ScrolledText(bottom, height=8, font=(mono, 9))
        self.logbox.pack(fill="both")
        root.protocol("WM_DELETE_WINDOW", self.on_close)
        self.log("준비. 두 개 이상 띄워 한쪽은 송신 탭, 한쪽은 수신 탭을 쓴다. 한 창에서 여러 탭을 동시에 켜도 된다.")
        self._poll()

    def log(self, s: str) -> None:
        if threading.current_thread() is not threading.main_thread():
            self.q.put(("log", s))
            return
        self.logbox.insert("end", time.strftime("%H:%M:%S ") + s + "\n")
        self.logbox.see("end")

    def _poll(self) -> None:
        last = {}
        try:
            for _ in range(300):
                kind, v = self.q.get_nowait()
                if kind == "log":
                    self.log(v)
                elif kind == "cameras":
                    tab, found, names = v
                    tab.cameras_found(found, names)
                elif kind == "image_rx":
                    self.tabs["image_rx"].image_in(*v)
                else:  # video_tx · video_rx · vdes_tx · vdes_rx 는 마지막 프레임만 그린다
                    last[kind] = v
        except queue.Empty:
            pass
        for kind, jpeg in last.items():
            self.tabs[kind].show(jpeg)
        for t in self.tabs.values():
            t.tick()
        self.root.after(50, self._poll)

    def _load(self) -> dict:
        cfg = json.loads(json.dumps(DEFAULT_CONFIG))
        try:
            with open(CONFIG_PATH, encoding="utf-8") as f:
                saved = json.load(f)
            for key in cfg:
                cfg[key].update(saved.get(key, {}))
        except (OSError, ValueError):
            pass
        return cfg

    def on_close(self) -> None:
        for t in self.tabs.values():
            t.stop()
        try:
            with open(CONFIG_PATH, "w", encoding="utf-8") as f:
                json.dump({k: t.collect() for k, t in self.tabs.items()}, f, ensure_ascii=False, indent=2)
        except OSError:
            pass
        self.root.destroy()


if __name__ == "__main__":
    root = tk.Tk()
    root.geometry("860x760")
    App(root)
    root.mainloop()
