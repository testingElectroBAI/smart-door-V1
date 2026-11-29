#!/usr/bin/env python3
"""Smart Door dashboard: SEQPACKET ingest -> MJPEG + SSE alerts + recorder + pan servo.
Deps: flask (required), python-periphery (optional, pan servo), pillow (optional, night vision).
"""
import bisect
import glob
import hmac
import io
import json
import os
import queue
import re
import shutil
import socket
import struct
import subprocess
import threading
import time
from collections import OrderedDict, deque

from flask import Flask, Response, abort, jsonify, request

try:
    from periphery import PWM
except ImportError:
    PWM = None

try:
    from PIL import Image, ImageOps
except ImportError:
    Image = None

# ---------------------------------------------------------------- config
SOCK_PATH      = os.environ.get("YOLO_SOCK") or os.environ.get("SOCK_PATH") or "/tmp/yolo_frames.sock"
HOST           = os.environ.get("HOST", "0.0.0.0")
PORT           = int(os.environ.get("PORT", "8090"))
CONFIRM_FRAMES = int(os.environ.get("CONFIRM_FRAMES", "3"))     # consecutive frames to raise
CLEAR_AFTER_S  = float(os.environ.get("CLEAR_AFTER_S", "2.0"))  # absence time to clear
FEED_TIMEOUT_S = float(os.environ.get("FEED_TIMEOUT_S", "3.0"))
HISTORY_MAX    = 200
RECV_MAX       = 4 * 1024 * 1024
nv = {"on": False}   # virtual night vision: frames are negated before the live stream AND the recorder see them

# Board temperature: hottest /sys/class/thermal zone, sampled every second and pushed over SSE.
TEMP_PATH      = os.environ.get("TEMP_PATH", "")                # optional: one specific sysfs temp file
temp = {"c": None}

# Optional HTTP Basic auth. Set both to enable. Plain HTTP: a speed bump, not encryption.
AUTH_USER      = os.environ.get("AUTH_USER", "")
AUTH_PASS      = os.environ.get("AUTH_PASS", "")

# Recording
REC_DIR        = os.environ.get("REC_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "recordings")
AUTO_RECORD    = os.environ.get("AUTO_RECORD", "1") == "1"      # record on detections (toggle in UI too)
AUTO_CLASSES   = {c.strip() for c in os.environ.get("AUTO_CLASSES", "person,dog,cat").split(",") if c.strip()}
PRE_ROLL_S     = float(os.environ.get("PRE_ROLL_S", "5"))       # footage kept from before a detection
POST_ROLL_S    = float(os.environ.get("POST_ROLL_S", "8"))      # keep recording this long after it clears
MAX_SEG_S      = float(os.environ.get("MAX_SEG_S", "7200"))     # split long recordings into files (2 h)
SEG_BYTES_MAX  = 3_500_000_000                                  # ...or at 3.5 GB: AVI export uses 32-bit sizes (4 GB hard limit)
GAP_SPLIT_S    = float(os.environ.get("GAP_SPLIT_S", "5"))      # feed gap / clock jump -> new file
MAX_STORAGE_GB = float(os.environ.get("MAX_STORAGE_GB", "10"))  # oldest unlocked recordings go first
MIN_FREE_GB    = float(os.environ.get("MIN_FREE_GB", "1"))
KEEP_DAYS      = float(os.environ.get("KEEP_DAYS", "0"))        # 0 = no age limit

# USB SSD fallback: used while the internal store is full (MAX_STORAGE_GB / MIN_FREE_GB) or while the
# "Save to USB drive" switch is on (PREFER_USB, changeable live from the UI).
# FALLBACK_MOUNT: unset/"auto" = detect a mounted drive that has a <FALLBACK_NAME> folder in its root
# (under /mnt, /media or /run/media); a path = use that mount point; "off" = disabled.
# Nothing is ever written unless the drive is a REAL mount, so an unplugged SSD can't fill the internal disk.
FALLBACK_MOUNT  = os.environ.get("FALLBACK_MOUNT", "")
FALLBACK_NAME   = os.environ.get("FALLBACK_NAME", "fallback_recordings")
FALLBACK_MAX_GB = float(os.environ.get("FALLBACK_MAX_GB", "0"))  # 0 = limited only by MIN_FREE_GB
FB_ROOTS        = ("/mnt/", "/media/", "/run/media/")
PREFER_USB      = os.environ.get("PREFER_USB", "0") == "1"       # start with the "Save to USB drive" switch on (the UI changes it live)
FB_DEFAULT_MNT  = "/mnt/ssd"                                     # fstab mount point tried once at startup

# Pan servo config. Defaults match Radxa's own documented PWM example for the
# Cubie A7Z: physical pin 19 (PD12) = PWM1-2 = periphery PWM(chip=10, channel=2).
# This pin must be routed via `sudo rsetup` -> Overlays -> Manage overlays ->
# "Enable PWM1-2", then reboot, before /sys/class/pwm exposes it.
PAN_PWM_CHIP   = int(os.environ.get("PAN_PWM_CHIP", "10"))
PAN_PWM_CH     = int(os.environ.get("PAN_PWM_CH", "2"))
PAN_FREQ_HZ    = float(os.environ.get("PAN_FREQ_HZ", "50"))     # standard analog-servo rate
PAN_MIN_US     = float(os.environ.get("PAN_MIN_US", "500"))     # pulse width at PAN_MIN_DEG
PAN_MAX_US     = float(os.environ.get("PAN_MAX_US", "2500"))    # pulse width at PAN_MAX_DEG
PAN_MIN_DEG    = float(os.environ.get("PAN_MIN_DEG", "0"))
PAN_MAX_DEG    = float(os.environ.get("PAN_MAX_DEG", "180"))
PAN_INVERT     = os.environ.get("PAN_INVERT", "0") == "1"       # flip direction without rewiring

# ---------------------------------------------------------------- protocol
MAGIC, VERSION = 0x414C4F59, 1
HDR = struct.Struct("<IBBHII")   # magic, ver, n_alerts, mask, jpeg_len, frame_id (16 B)
ENT = struct.Struct("<BB")       # alert_id, conf_pct
NAMES = {0: "person", 1: "dog", 2: "cat"}
assert HDR.size == 16


def parse_packet(buf):
    """-> (jpeg_bytes, {name: conf_pct}) or None if malformed."""
    # Legacy producer: bare JPEG (starts with FFD8), no metadata -> video only, no alerts.
    if len(buf) >= 2 and buf[0] == 0xFF and buf[1] == 0xD8:
        return bytes(buf), {}
    if len(buf) < HDR.size:
        return None
    magic, ver, n, _mask, jlen, _fid = HDR.unpack_from(buf, 0)
    if magic != MAGIC or ver != VERSION:
        return None
    end = HDR.size + n * ENT.size
    if end + jlen != len(buf):
        return None
    dets = {}
    for i in range(n):
        cid, conf = ENT.unpack_from(buf, HDR.size + i * ENT.size)
        name = NAMES.get(cid)
        if name and conf > dets.get(name, -1):
            dets[name] = conf
    return bytes(buf[end:end + jlen]), dets


# ---------------------------------------------------------------- shared state
class FrameHub:
    """Latest-frame mailbox. Writers publish, many MJPEG readers wait for new ids."""

    def __init__(self):
        self._cond = threading.Condition()
        self._jpeg, self._id = None, 0

    def publish(self, jpeg):
        with self._cond:
            self._jpeg, self._id = jpeg, self._id + 1
            self._cond.notify_all()

    def wait_next(self, last_id, timeout=5.0):
        with self._cond:
            self._cond.wait_for(lambda: self._id != last_id, timeout)
            return self._id, self._jpeg   # on timeout: stale frame (doubles as disconnect probe)


class _Client:
    __slots__ = ("q", "dead")

    def __init__(self):
        self.q = queue.Queue(maxsize=256)
        self.dead = False


class AlertEngine:
    """Debounced per-class alert state machine + SSE fan-out. All state under one lock."""

    def __init__(self):
        self._lock = threading.Lock()
        self._clients = set()
        self._history = deque(maxlen=HISTORY_MAX)
        self._active = {}                      # name -> {since,last_seen,conf}
        self._streak = {n: 0 for n in NAMES.values()}
        self._feed_ok = False
        self._last_frame = 0.0
        self._seq = 0
        self.listeners = []                    # fn(alert_payload); runs UNDER the lock, keep it fast
        self.rec_status = None                 # fn() -> dict, included in the SSE hello snapshot

    # -- internals (caller holds lock)
    def _emit(self, event, payload):
        self._seq += 1
        payload["id"] = self._seq
        if event == "alert":
            self._history.append(payload)
        for c in list(self._clients):
            try:
                c.q.put_nowait((event, payload))
            except queue.Full:                 # slow consumer: drop it; it will resync on reconnect
                c.dead = True
                self._clients.discard(c)
        if event == "alert":
            for fn in self.listeners:
                try:
                    fn(payload)
                except Exception as e:
                    print(f"[engine] listener error: {e!r}", flush=True)

    def _snapshot(self):
        return {
            "feed_ok": self._feed_ok,
            "nv": nv["on"],
            "temp": temp["c"],
            "active": [{"cls": n, "since": a["since"], "conf": a["conf"]} for n, a in self._active.items()],
            "history": list(self._history)[-50:],
            "rec": self.rec_status() if self.rec_status else None,
        }

    # -- ingest side
    def observe(self, dets):
        now = time.time()
        with self._lock:
            self._last_frame = now
            if not self._feed_ok:
                self._feed_ok = True
                self._emit("feed", {"ok": True, "ts": now})
            for n in NAMES.values():
                if n in dets:
                    self._streak[n] += 1
                    a = self._active.get(n)
                    if a:
                        a["last_seen"], a["conf"] = now, dets[n]
                    elif self._streak[n] >= CONFIRM_FRAMES:
                        self._active[n] = {"since": now, "last_seen": now, "conf": dets[n]}
                        self._emit("alert", {"cls": n, "state": "enter", "conf": dets[n], "ts": now})
                else:
                    self._streak[n] = 0

    def tick(self):
        now = time.time()
        with self._lock:
            for n, a in list(self._active.items()):
                if now - a["last_seen"] >= CLEAR_AFTER_S:
                    del self._active[n]
                    self._emit("alert", {"cls": n, "state": "exit", "ts": now,
                                         "duration": round(now - a["since"], 1)})
            if self._feed_ok and now - self._last_frame > FEED_TIMEOUT_S:
                self._feed_ok = False
                self._streak = {n: 0 for n in NAMES.values()}
                self._emit("feed", {"ok": False, "ts": now})

    def broadcast(self, event, payload):
        """Push a non-alert event (e.g. recorder status) to every SSE client."""
        with self._lock:
            self._emit(event, dict(payload))

    # -- SSE side
    def register(self):
        c = _Client()
        with self._lock:                       # atomic: snapshot + subscribe, no missed events
            self._clients.add(c)
            return c, self._snapshot()

    def unregister(self, c):
        with self._lock:
            self._clients.discard(c)

    def status(self):
        with self._lock:
            s = self._snapshot()
            s.pop("history")
            return s


class Servo:
    """Pan servo over hardware PWM (periphery). Converts degrees -> duty cycle.

    Fails soft: if the overlay/hardware isn't available, __init__ logs why and
    leaves the servo in a disabled state instead of raising, so a missing
    servo never takes down the camera dashboard.
    """

    def __init__(self, chip, channel, freq_hz, min_us, max_us, min_deg, max_deg, invert=False):
        self.period_us = 1_000_000.0 / freq_hz
        self.min_us, self.max_us = min_us, max_us
        self.min_deg, self.max_deg = min_deg, max_deg
        self.invert = invert
        self._lock = threading.Lock()
        self._angle = (min_deg + max_deg) / 2
        self._pwm = None
        try:
            pwm = PWM(chip, channel)
            pwm.frequency = freq_hz
            self._pwm = pwm
            self._write_angle(self._angle)
            pwm.enable()
            print(f"[servo] ready on PWM{chip}.{channel} @ {freq_hz:g}Hz", flush=True)
        except Exception as e:
            print(f"[servo] unavailable ({e}) -- pan control disabled. "
                  f"Enable the matching overlay in `sudo rsetup` (Overlays -> "
                  f"Manage overlays) and reboot, and check /sys/class/pwm "
                  f"permissions.", flush=True)

    def _write_angle(self, deg):
        frac = (deg - self.min_deg) / (self.max_deg - self.min_deg)
        if self.invert:
            frac = 1 - frac
        pulse_us = self.min_us + frac * (self.max_us - self.min_us)
        self._pwm.duty_cycle = max(0.0, min(1.0, pulse_us / self.period_us))

    def set_angle(self, deg):
        deg = max(self.min_deg, min(self.max_deg, deg))
        with self._lock:
            self._angle = deg
            if self._pwm is not None:
                try:
                    self._write_angle(deg)
                except Exception as e:
                    print(f"[servo] write failed: {e}", flush=True)
        return deg

    def angle(self):
        with self._lock:
            return self._angle

    def status(self):
        return {"ok": self._pwm is not None, "angle": round(self.angle(), 1),
                "min": self.min_deg, "max": self.max_deg}


# ================================================================ recording
# File = 1 KiB JSON header block, then [ts f64][jpeg_len u32][det_mask u8][jpeg] per frame.
# One self-contained file per recording: crash-safe (append-only), index rebuilt by scanning.
# Name:  YYYY-MM-DD_HH-MM-SS_<auto|manual>[_person-dog-cat]_<1m05s>[__label].rec
REC_MAGIC, REC_HDR = b"SDREC1\n", 1024
FRM = struct.Struct("<dIB")
CLS_BIT = {n: 1 << i for i, n in NAMES.items()}          # person=1 dog=2 cat=4
ID_RE = re.compile(r"[A-Za-z0-9_.\-]+")


_fb = [0.0, None, False]                         # last check (monotonic), mount found, logged yet


def _detect_fb():
    mode = FALLBACK_MOUNT.strip()
    if mode.lower() == "off":
        return None
    if mode and mode.lower() != "auto":
        return mode if os.path.ismount(mode) else None
    try:
        with open("/proc/mounts") as f:
            mps = sorted(ln.split()[1].replace("\\040", " ") for ln in f if len(ln.split()) > 1)
    except OSError:
        return None
    for mp in mps:
        if mp.startswith(FB_ROOTS) and os.path.isdir(os.path.join(mp, FALLBACK_NAME)):
            return mp
    return None


def fb_mount(fresh=False):
    """Mount point of the USB fallback drive or None. Cached 2 s; anything that WRITES passes fresh=True."""
    now = time.monotonic()
    if fresh or now - _fb[0] >= 2.0:
        found = _detect_fb()
        _fb[0] = now
        if found != _fb[1] or not _fb[2]:
            _fb[1], _fb[2] = found, True
            if found:
                print(f"[fallback] USB drive {found}/{FALLBACK_NAME} ready (used when internal storage is full or the USB switch is on)", flush=True)
            elif FALLBACK_MOUNT.strip().lower() == "off":
                print("[fallback] disabled (FALLBACK_MOUNT=off)", flush=True)
            else:
                print(f"[fallback] no USB fallback drive (mount a drive that has a '{FALLBACK_NAME}' folder in its root)", flush=True)
    return _fb[1]


def mount_fallback_once():
    """Startup only: the SSD has an fstab entry but isn't mounted (plugged in after boot) -> try to mount it."""
    mode = FALLBACK_MOUNT.strip()
    if mode.lower() == "off":
        return
    mp = mode if mode and mode.lower() != "auto" else FB_DEFAULT_MNT
    if os.path.ismount(mp):
        return
    try:
        with open("/etc/fstab") as f:
            if not any(len(ln.split()) > 1 and ln.split()[1] == mp for ln in f if not ln.lstrip().startswith("#")):
                return
    except OSError:
        return
    for cmd in (["mount", mp], ["sudo", "-n", "mount", mp]):
        try:
            subprocess.run(cmd, capture_output=True, timeout=20)
        except (OSError, subprocess.SubprocessError):
            continue
        if os.path.ismount(mp):
            print(f"[fallback] mounted {mp}", flush=True)
            return
    print(f"[fallback] {mp} is in fstab but could not be mounted (drive unplugged?). Try: sudo mount {mp}", flush=True)


def fb_dir(create=False):
    """USB fallback folder, or None. Writers pass create=True, which re-checks the mount right now."""
    mp = fb_mount(fresh=create)
    if not mp:
        return None
    d = os.path.join(mp, FALLBACK_NAME)
    if create:
        try:
            os.makedirs(d, exist_ok=True)
        except OSError:
            return None
    return d if os.path.isdir(d) else None


def fb_writable():
    d = fb_dir(create=True)
    return d if d and os.access(d, os.W_OK) else None


def all_dirs():
    fb = fb_dir()
    return [REC_DIR] + ([fb] if fb else [])


def dir_used(d):
    try:
        return sum(e.stat().st_size for e in os.scandir(d) if e.name.endswith(".rec"))
    except OSError:
        return 0


def is_full(used, free, cap_gb):
    return (cap_gb > 0 and used > cap_gb * 1e9) or free < MIN_FREE_GB * 1e9


def mask_names(m):
    return [n for n, b in CLS_BIT.items() if m & b]


def fmt_dur(sec):
    s = int(round(sec))
    h, r = divmod(s, 3600)
    m, s = divmod(r, 60)
    return f"{h}h{m:02d}m{s:02d}s" if h else f"{m}m{s:02d}s"


def slugify(label):
    return re.sub(r"[^a-z0-9]+", "-", label.lower()).strip("-")[:40].strip("-")


def build_name(start_ts, trigger, classes, dur=None):
    parts = [time.strftime("%Y-%m-%d_%H-%M-%S", time.localtime(start_ts)), trigger]
    if classes:
        parts.append("-".join(classes))
    parts.append("recording" if dur is None else fmt_dur(dur))
    return "_".join(parts)


def unique_stem(directory, stem):
    dirs = {directory, *all_dirs()}              # ids are bare stems: unique across internal + USB
    cand, i = stem, 2
    while any(os.path.exists(os.path.join(d, cand + ".rec")) for d in dirs):
        cand, i = f"{stem}-{i}", i + 1
    return cand


def _pack_header(meta):
    raw = REC_MAGIC + json.dumps(meta, separators=(",", ":")).encode()
    if len(raw) >= REC_HDR:
        raise ValueError("header too large")
    return raw.ljust(REC_HDR - 1, b" ") + b"\n"


def read_header(path):
    try:
        with open(path, "rb") as f:
            blk = f.read(REC_HDR)
        if len(blk) < REC_HDR or not blk.startswith(REC_MAGIC):
            return None
        return json.loads(blk[len(REC_MAGIC):].decode())
    except (OSError, ValueError):
        return None


def update_header(path, **changes):
    meta = read_header(path)
    if meta is None:
        raise ValueError("not a recording")
    meta.update(changes)
    with open(path, "r+b") as f:
        f.write(_pack_header(meta))
        f.flush()
        os.fsync(f.fileno())


def seal_file(tmp, meta):
    """Write the final header and rename <...>_recording.rec to its descriptive name."""
    d = os.path.dirname(tmp)
    update_header(tmp, **meta)
    final = os.path.join(d, unique_stem(d, build_name(meta["start"], meta["trigger"],
                                                      meta["classes"], meta["duration"])) + ".rec")
    os.rename(tmp, final)
    return final


def jpeg_size(b):
    """(width, height) from the first SOF marker, or (0, 0)."""
    i, n = 2, len(b)
    while i + 9 < n:
        if b[i] != 0xFF:
            i += 1
            continue
        m = b[i + 1]
        if m == 0xFF:
            i += 1
        elif m == 0xD8 or m == 0x01 or 0xD0 <= m <= 0xD7:
            i += 2
        elif 0xC0 <= m <= 0xCF and m not in (0xC4, 0xC8, 0xCC):
            return (b[i + 7] << 8) | b[i + 8], (b[i + 5] << 8) | b[i + 6]
        else:
            i += 2 + ((b[i + 2] << 8) | b[i + 3])
    return 0, 0


class FrameIndex:
    """Incremental scan of a .rec file; also follows a file that is still being written."""

    def __init__(self, path):
        self.path = path
        self.ts, self.off, self.ln, self.mask = [], [], [], bytearray()   # mask is appended LAST
        self.pos = REC_HDR

    def refresh(self):
        try:
            size = os.path.getsize(self.path)
            if self.pos + FRM.size > size:
                return
            with open(self.path, "rb") as f:
                f.seek(self.pos)
                while True:
                    raw = f.read(FRM.size)
                    if len(raw) < FRM.size:
                        break
                    ts, ln, m = FRM.unpack(raw)
                    body = self.pos + FRM.size
                    if ln > RECV_MAX or body + ln > size:     # partial tail or corruption: stop here
                        break
                    self.ts.append(ts)
                    self.off.append(body)
                    self.ln.append(ln)
                    self.mask.append(m)
                    self.pos = body + ln
                    f.seek(self.pos)
        except OSError:
            pass


_idx_cache, _idx_lock = OrderedDict(), threading.Lock()


def get_index(path):
    with _idx_lock:
        ix = _idx_cache.get(path)
        if ix is None:
            ix = _idx_cache[path] = FrameIndex(path)
            while len(_idx_cache) > 12:
                _idx_cache.popitem(last=False)
        else:
            _idx_cache.move_to_end(path)
        ix.refresh()
        return ix


def drop_index(path):
    with _idx_lock:
        _idx_cache.pop(path, None)


class Session:
    def __init__(self, trigger, hold):
        self.trigger, self.hold = trigger, hold
        self.t0 = time.time()
        self.first_ts = self.last_ts = None      # feed side (recorder lock)
        self.dropped = self.nbytes = 0
        self.tmp = self.f = None                 # writer thread only from here down
        self.frames = self.umask = 0
        self.w_first = self.w_last = None
        self.width = self.height = 0
        self.flushed = time.monotonic()
        self.failed = self.done = False


class Recorder:
    """Decides when to record (lock) and writes frames to disk (writer thread).

    Lock order: engine lock -> recorder lock. The recorder never calls the engine while
    holding its own lock; status pushes come from the writer thread via on_change.
    """
    MAX_PENDING = 400                            # frames queued for disk before we start dropping

    def __init__(self, directory):
        self.dir = directory
        os.makedirs(self.dir, exist_ok=True)
        self._lock = threading.Lock()
        self._q = queue.Queue()
        self._pre = deque()                      # (ts, jpeg, mask) ring for pre-roll
        self._sess = None
        self._active = set()                     # classes currently in an alert (engine view)
        self._empty_since = None
        self._last_prune = time.monotonic()
        self.auto_enabled = AUTO_RECORD
        self.prefer_usb = PREFER_USB
        self.error = None
        self.on_change = None

    # ---- decisions (all take the lock)
    def feed(self, ts, jpeg, dets):
        mask = 0
        for n in dets:
            mask |= CLS_BIT.get(n, 0)
        with self._lock:
            pre = self._pre
            if pre and ts < pre[-1][0]:          # clock stepped backwards
                pre.clear()
            pre.append((ts, jpeg, mask))
            while ts - pre[0][0] > PRE_ROLL_S:
                pre.popleft()
            s = self._sess
            if s is None:
                return
            if s.last_ts is not None and (ts < s.last_ts or ts - s.last_ts > GAP_SPLIT_S
                                          or ts - s.first_ts >= MAX_SEG_S or s.nbytes >= SEG_BYTES_MAX):
                s = self._rollover(s)
            self._put(s, ts, jpeg, mask)

    def on_alert(self, ev):                      # called under the engine lock
        if ev["cls"] not in AUTO_CLASSES:
            return
        with self._lock:
            if ev["state"] == "enter":
                self._active.add(ev["cls"])
                self._empty_since = None
                if self.auto_enabled and self._sess is None:
                    self._start_locked("auto", hold=False, preroll=True)
            else:
                self._active.discard(ev["cls"])
                if not self._active:
                    self._empty_since = ev["ts"]

    def tick(self):
        now = time.time()
        with self._lock:
            s = self._sess
            if (s and s.trigger == "auto" and not s.hold and not self._active
                    and self._empty_since is not None and now - self._empty_since >= POST_ROLL_S):
                self._stop_locked()
        if time.monotonic() - self._last_prune > 60:
            self._last_prune = time.monotonic()
            self._q.put(("prune",))

    def start_manual(self):
        with self._lock:
            s = self._sess
            if s is None:
                self._start_locked("manual", hold=True, preroll=False)
            else:                                # user takes over an auto recording
                s.trigger, s.hold = "manual", True
        return self.status()

    def stop(self):
        with self._lock:
            self._stop_locked()
        return self.status()

    def set_dest(self, usb):
        """Switch where NEW recordings go (internal or USB). A file being written keeps its folder."""
        with self._lock:
            self.prefer_usb = bool(usb)
        self._notify()                           # lock released first: status() takes it again, then the SSE push
        return self.status()

    def set_auto(self, enabled):
        with self._lock:
            self.auto_enabled = bool(enabled)
            s = self._sess
            if not enabled and s and s.trigger == "auto" and not s.hold:
                self._stop_locked()
            elif enabled and s is None and self._active:
                self._start_locked("auto", hold=False, preroll=True)
        return self.status()

    def status(self):
        with self._lock:
            s = self._sess
            st = {"recording": s is not None, "auto": self.auto_enabled, "error": self.error,
                  "prefer_usb": self.prefer_usb,
                  "usb": None if FALLBACK_MOUNT.strip().lower() == "off" else bool(_fb[1])}   # None = feature off; cached, no disk I/O under the lock
            if s is not None:
                st.update(trigger=s.trigger, hold=s.hold, elapsed=round(time.time() - s.t0, 1),
                          id=os.path.basename(s.tmp)[:-4] if s.tmp else None,
                          dest=("usb" if os.path.dirname(s.tmp) != self.dir else "internal") if s.tmp else None)
            return st

    # ---- helpers (caller holds the lock)
    def _put(self, s, ts, jpeg, mask):
        if self._q.qsize() >= self.MAX_PENDING:  # disk can't keep up: drop rather than stall ingest
            s.dropped += 1
            return
        self._q.put(("w", s, ts, jpeg, mask))
        s.nbytes += len(jpeg)
        if s.first_ts is None:
            s.first_ts = ts
        s.last_ts = ts

    def _start_locked(self, trigger, hold, preroll):
        s = self._sess = Session(trigger, hold)
        self._q.put(("open", s))
        if preroll:
            for ts, jpeg, mask in self._pre:
                self._put(s, ts, jpeg, mask)

    def _stop_locked(self):
        s, self._sess = self._sess, None
        self._pre.clear()
        if s:
            self._q.put(("close", s))

    def _rollover(self, s):
        new = self._sess = Session(s.trigger, s.hold)
        self._q.put(("close", s))
        self._q.put(("open", new))
        return new

    # ---- writer thread
    def start(self):
        threading.Thread(target=self._writer, daemon=True, name="rec-writer").start()

    def _writer(self):
        while True:
            op = self._q.get()
            try:
                if op[0] == "w":
                    self._do_write(*op[1:])
                elif op[0] == "open":
                    self._do_open(op[1])
                elif op[0] == "close":
                    self._finish(op[1])
                    self.prune()
                    self._notify()
                elif op[0] == "prune":
                    self.prune()
                    self._respill()
            except Exception as e:                # the writer must never die
                print(f"[rec] writer error: {e!r}", flush=True)

    def _notify(self):
        cb = self.on_change
        if cb:
            try:
                cb(self.status())
            except Exception as e:
                print(f"[rec] notify error: {e!r}", flush=True)

    def pick_dir(self):
        """Internal store, unless the "Save to USB drive" switch is on or internal is full, and the USB drive
        is mounted, writable and has room. The switch only decides where the NEXT file goes."""
        if self.prefer_usb or is_full(dir_used(self.dir), shutil.disk_usage(self.dir).free, MAX_STORAGE_GB):
            fb = fb_writable()
            if fb and not is_full(dir_used(fb), shutil.disk_usage(fb).free, FALLBACK_MAX_GB):
                return fb
        return self.dir

    def _respill(self):
        """A long segment can outgrow the free space it started with. Internal now full and the USB can
        take over -> start a new file there, instead of writing on until the disk errors out."""
        with self._lock:
            s = self._sess
        if (s and s.tmp and os.path.dirname(s.tmp) == self.dir
                and is_full(dir_used(self.dir), shutil.disk_usage(self.dir).free, MAX_STORAGE_GB)
                and self.pick_dir() != self.dir):
            with self._lock:
                if self._sess is s:
                    self._rollover(s)

    def _do_open(self, s):
        try:
            d = self.pick_dir()
            stem = unique_stem(d, build_name(s.t0, s.trigger, [], None))
            s.tmp = os.path.join(d, stem + ".rec")
            s.f = open(s.tmp, "wb", buffering=1 << 16)
            s.f.write(_pack_header({"v": 1, "state": "recording", "start": round(s.t0, 3),
                                    "trigger": s.trigger}))
            s.f.flush()
        except OSError as e:
            return self._fail(s, e)
        self.error = None
        print(f"[rec] started {os.path.basename(s.tmp)}" + (" (USB fallback)" if d != self.dir else ""), flush=True)
        self._notify()

    def _do_write(self, s, ts, jpeg, mask):
        if s.failed or s.f is None:
            return
        try:
            s.f.write(FRM.pack(ts, len(jpeg), mask))
            s.f.write(jpeg)
            if time.monotonic() - s.flushed >= 1.0:   # bound what a power cut can lose
                s.f.flush()
                s.flushed = time.monotonic()
        except OSError as e:
            return self._fail(s, e)
        if s.w_first is None:
            s.w_first = ts
            s.width, s.height = jpeg_size(jpeg)
        s.w_last = ts
        s.frames += 1
        s.umask |= mask

    def _fail(self, s, e):
        print(f"[rec] write failed: {e!r}", flush=True)
        s.failed = True
        with self._lock:
            self.error = f"{type(e).__name__}: {e}"
            if self._sess is s:
                self._sess = None
                self._pre.clear()
        self._finish(s)                           # keep whatever was written
        self._notify()

    def _finish(self, s):
        if s.done:
            return
        s.done = True
        f, s.f = s.f, None
        try:
            if f:
                f.close()
        except OSError:
            pass
        if not s.tmp or not os.path.exists(s.tmp):
            return
        try:
            if s.frames == 0:
                os.unlink(s.tmp)
                return
            dur = max(0.0, s.w_last - s.w_first)
            final = seal_file(s.tmp, {
                "state": "done", "start": round(s.w_first, 3), "end": round(s.w_last, 3),
                "duration": round(dur, 2), "frames": s.frames, "bytes": os.path.getsize(s.tmp),
                "trigger": s.trigger, "classes": mask_names(s.umask), "label": "", "locked": False,
                "w": s.width, "h": s.height, "dropped": s.dropped})
            print(f"[rec] saved {os.path.basename(final)} ({s.frames} frames)", flush=True)
        except (OSError, ValueError) as e:
            print(f"[rec] could not finalize {s.tmp}: {e!r}", flush=True)

    # ---- housekeeping
    def prune(self):
        """Delete UNLOCKED recordings that are too old, then oldest-first while storage is full.
        Internal full + USB fallback usable -> delete nothing: new files spill to the USB instead.
        """
        caps = {self.dir: MAX_STORAGE_GB}
        fbd = fb_dir()
        if fbd:
            caps[fbd] = FALLBACK_MAX_GB
        files, used, free = [], {}, {}
        for d in caps:
            used[d], free[d] = 0, shutil.disk_usage(d).free
            for e in os.scandir(d):
                if not e.name.endswith(".rec"):
                    continue
                h = read_header(e.path)
                if h is None:
                    continue
                st = e.stat()
                used[d] += st.st_size
                if h.get("state") != "recording":
                    files.append((e.name, e.path, d, st.st_size, bool(h.get("locked")),
                                  h.get("start") or st.st_mtime))
        files.sort()                             # names start with the timestamp: oldest first, across both folders
        now = time.time()

        def rm(f):
            try:
                os.unlink(f[1])
            except OSError:
                return False
            drop_index(f[1])
            used[f[2]] -= f[3]
            free[f[2]] += f[3]
            print(f"[rec] pruned {os.path.basename(f[1])}", flush=True)
            return True

        rest = [f for f in files
                if f[4] or not (KEEP_DAYS > 0 and now - f[5] > KEEP_DAYS * 86400) or not rm(f)]
        can_spill = bool(fb_writable())
        for f in rest:
            full = {d for d in caps if is_full(used[d], free[d], caps[d])}
            if self.dir not in full:
                break                            # internal has room: new files go there
            if can_spill and fbd not in full:
                break                            # internal full, USB has room: keep everything
            if not f[4] and f[2] in full:
                rm(f)

    def recover(self):
        """Finish files left half-written by a crash / power cut."""
        entries = [e for d in all_dirs() for e in os.scandir(d)]
        for e in sorted(entries, key=lambda x: x.name):
            h = read_header(e.path) if e.name.endswith(".rec") else None
            if not h or h.get("state") != "recording":
                continue
            ix = FrameIndex(e.path)
            ix.refresh()
            try:
                if not ix.ts:
                    os.unlink(e.path)
                    continue
                with open(e.path, "r+b") as f:
                    f.truncate(ix.pos)                  # drop a torn last frame
                    f.seek(ix.off[0])
                    w, hh = jpeg_size(f.read(ix.ln[0]))
                um = 0
                for b in ix.mask:
                    um |= b
                final = seal_file(e.path, {
                    "state": "done", "start": round(ix.ts[0], 3), "end": round(ix.ts[-1], 3),
                    "duration": round(ix.ts[-1] - ix.ts[0], 2), "frames": len(ix.ts), "bytes": ix.pos,
                    "trigger": h.get("trigger", "manual"), "classes": mask_names(um), "label": "",
                    "locked": False, "w": w, "h": hh, "recovered": True})
                print(f"[rec] recovered {os.path.basename(final)}", flush=True)
            except (OSError, ValueError) as err:
                print(f"[rec] recovery failed for {e.name}: {err!r}", flush=True)
        self.prune()


# ---------------------------------------------------------------- library operations
def rec_path(rid):
    if not ID_RE.fullmatch(rid) or rid.startswith("."):
        return None
    for d in all_dirs():
        p = os.path.join(d, rid + ".rec")
        if os.path.isfile(p):
            return p
    return None


def list_recordings():
    fd = fb_dir()
    out, stores = [], {}
    for d in [REC_DIR] + ([fd] if fd else []):
        used = 0
        for e in os.scandir(d):
            h = read_header(e.path) if e.name.endswith(".rec") else None
            if h is None:
                continue
            size = e.stat().st_size
            used += size
            out.append({"id": e.name[:-4], "start": h.get("start"), "duration": h.get("duration"),
                        "frames": h.get("frames"), "bytes": size, "trigger": h.get("trigger", "manual"),
                        "classes": h.get("classes", []), "label": h.get("label", ""),
                        "locked": bool(h.get("locked")), "recording": h.get("state") == "recording",
                        "where": "internal" if d == REC_DIR else "usb"})
        du = shutil.disk_usage(d)
        stores[d] = {"used": used, "free": du.free, "total": du.total}
    out.sort(key=lambda r: r["id"], reverse=True)       # names start with the timestamp
    fb = None
    if FALLBACK_MOUNT.strip().lower() != "off":
        fb = {"mounted": bool(fd)}
        if fd:
            fb.update(stores[fd], cap=int(FALLBACK_MAX_GB * 1e9))
    return out, {**stores[REC_DIR], "cap": int(MAX_STORAGE_GB * 1e9), "fallback": fb}


def delete_rec(rid, force=False):
    """-> (ok, reason)"""
    p = rec_path(rid)
    if p is None:
        return False, "missing"
    h = read_header(p) or {}
    if h.get("state") == "recording":
        return False, "recording"
    if h.get("locked") and not force:
        return False, "locked"
    try:
        os.unlink(p)
    except OSError as e:
        return False, str(e)
    drop_index(p)
    return True, ""


def set_locked(rid, locked):
    p = rec_path(rid)
    if p is None:
        return False
    try:
        update_header(p, locked=bool(locked))
        return True
    except (OSError, ValueError):
        return False


def rename_rec(rid, label):
    """Set the label (shown in the UI and appended to the file name as __slug). -> new id"""
    p = rec_path(rid)
    h = read_header(p) if p else None
    if h is None:
        raise FileNotFoundError(rid)
    if h.get("state") == "recording":
        raise PermissionError("still recording")
    label = label.strip()[:60]
    slug = slugify(label)
    base = rid.split("__", 1)[0]
    new = base + (f"__{slug}" if slug else "")
    update_header(p, label=label)
    if new != rid:
        d = os.path.dirname(p)                           # stays in whichever folder it lives in
        new = unique_stem(d, new)
        os.rename(p, os.path.join(d, new + ".rec"))
        drop_index(p)
    return new


def avi_stream(path, ix, meta):
    """MJPEG-in-AVI export (plays in VLC/ffmpeg/Windows). -> (content_length, generator)"""
    n = len(ix.mask)
    w, h = meta.get("w") or 0, meta.get("h") or 0
    if not (w and h):
        with open(path, "rb") as f:
            f.seek(ix.off[0])
            w, h = jpeg_size(f.read(ix.ln[0]))
    w, h = w or 640, h or 480
    dur = ix.ts[n - 1] - ix.ts[0]
    fps = min(120.0, max(0.5, (n - 1) / dur)) if n > 1 and dur > 0 else 15.0
    lens = ix.ln[:n]
    maxf, total = max(lens), sum(lens)

    def ck(tag, data):
        return tag + struct.pack("<I", len(data)) + data

    def lst(kind, payload):
        return b"LIST" + struct.pack("<I", 4 + len(payload)) + kind + payload

    avih = struct.pack("<14I", int(1e6 / fps), int(total / max(dur, 1.0)), 0, 0x10, n, 0, 1,
                       maxf, w, h, 0, 0, 0, 0)
    strh = struct.pack("<4s4sIHHIIIIIIIIhhhh", b"vids", b"MJPG", 0, 0, 0, 0, 1000, int(fps * 1000),
                       0, n, maxf, 0xFFFFFFFF, 0, 0, 0, w, h)
    strf = struct.pack("<IiiHH4sIiiII", 40, w, h, 1, 24, b"MJPG", w * h * 3, 0, 0, 0, 0)
    hdrl = lst(b"hdrl", ck(b"avih", avih) + lst(b"strl", ck(b"strh", strh) + ck(b"strf", strf)))
    idx, off = bytearray(), 4                       # idx1 offsets count from the 'movi' tag
    for ln in lens:
        idx += struct.pack("<4sIII", b"00dc", 0x10, off, ln)
        off += 8 + ln + (ln & 1)
    movi_size = off
    riff_size = 4 + len(hdrl) + 8 + movi_size + 8 + len(idx)
    head = (b"RIFF" + struct.pack("<I", riff_size) + b"AVI " + hdrl
            + b"LIST" + struct.pack("<I", movi_size) + b"movi")

    def gen():
        yield head
        with open(path, "rb") as f:
            for i in range(n):
                f.seek(ix.off[i])
                yield (b"00dc" + struct.pack("<I", lens[i]) + f.read(lens[i])
                       + (b"\0" if lens[i] & 1 else b""))
        yield b"idx1" + struct.pack("<I", len(idx)) + bytes(idx)

    return 8 + riff_size, gen()


hub, engine = FrameHub(), AlertEngine()
recorder = Recorder(REC_DIR)
engine.listeners.append(recorder.on_alert)
engine.rec_status = recorder.status
recorder.on_change = lambda st: engine.broadcast("rec", st)

servo = None
if PWM is not None:
    servo = Servo(PAN_PWM_CHIP, PAN_PWM_CH, PAN_FREQ_HZ, PAN_MIN_US, PAN_MAX_US,
                  PAN_MIN_DEG, PAN_MAX_DEG, PAN_INVERT)
else:
    print("[servo] python3-periphery not installed; pan control disabled "
          "(pip install python-periphery)", flush=True)

if Image is None:
    print("[nv] pillow not installed; night vision disabled (sudo apt install python3-pil)", flush=True)


# ---------------------------------------------------------------- background threads
_nv_err = None


def night(jpeg):
    """Negative of a JPEG frame. On failure returns the original: a bad frame must never stall ingest/recording."""
    global _nv_err
    try:
        out = io.BytesIO()
        ImageOps.invert(Image.open(io.BytesIO(jpeg)).convert("RGB")).save(out, "JPEG", quality=85)
        return out.getvalue()
    except Exception as e:
        if repr(e) != _nv_err:                   # log each distinct error once, not 15x/second
            _nv_err = repr(e)
            print(f"[nv] invert failed, passing frame through: {e!r}", flush=True)
        return jpeg


def _serve_conn(conn):
    conn.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
    conn.settimeout(2.0)
    buf = bytearray(RECV_MAX)
    view = memoryview(buf)
    while True:
        try:
            n = conn.recv_into(buf)
        except socket.timeout:
            continue
        except OSError:
            break
        if n == 0:
            break
        parsed = parse_packet(view[:n])
        if parsed is None:
            continue
        jpeg, dets = parsed
        if nv["on"]:
            jpeg = night(jpeg)
        hub.publish(jpeg)
        recorder.feed(time.time(), jpeg, dets)   # before observe(): the alert it may raise starts a
        engine.observe(dets)                     # recording whose pre-roll must already hold this frame


def ingest_loop():
    if os.path.exists(SOCK_PATH):
        os.unlink(SOCK_PATH)
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    srv.bind(SOCK_PATH)
    os.chmod(SOCK_PATH, 0o666)
    srv.listen(1)
    print(f"[ingest] listening on {SOCK_PATH}", flush=True)
    while True:
        conn, _ = srv.accept()
        print("[ingest] detector connected", flush=True)
        try:
            _serve_conn(conn)
        finally:
            conn.close()
            print("[ingest] detector disconnected", flush=True)


def watchdog_loop():
    while True:
        time.sleep(0.5)
        engine.tick()
        recorder.tick()


def read_temp():
    """Hottest thermal zone in degC (sysfs reports millidegrees), or None if unreadable."""
    paths = [TEMP_PATH] if TEMP_PATH else glob.glob("/sys/class/thermal/thermal_zone*/temp")
    vals = []
    for p in paths:
        try:
            with open(p) as f:
                v = float(f.read().strip())
        except (OSError, ValueError):
            continue
        vals.append(v / 1000.0 if abs(v) > 200 else v)
    return round(max(vals), 1) if vals else None


def temp_loop():
    while True:
        temp["c"] = read_temp()
        engine.broadcast("temp", {"c": temp["c"]})
        time.sleep(1.0)


def start_background():
    mount_fallback_once()
    fb_mount(fresh=True)                         # logs whether a fallback drive was found
    recorder.recover()                           # finish anything a crash left half-written
    recorder.start()
    for fn in (ingest_loop, watchdog_loop, temp_loop):
        threading.Thread(target=fn, daemon=True, name=fn.__name__).start()


# ---------------------------------------------------------------- HTTP
app = Flask(__name__)

if AUTH_USER and AUTH_PASS:
    print("[auth] HTTP Basic auth enabled", flush=True)
else:
    print("[auth] DISABLED: anyone who can reach this port can view, record, delete and pan", flush=True)


@app.before_request
def _auth():
    if not (AUTH_USER and AUTH_PASS):
        return None
    a = request.authorization
    if (a and hmac.compare_digest((a.username or "").encode(), AUTH_USER.encode())
            and hmac.compare_digest((a.password or "").encode(), AUTH_PASS.encode())):
        return None
    return Response("Authentication required", 401, {"WWW-Authenticate": 'Basic realm="Smart Door"'})


def _mjpeg():
    last = 0
    while True:
        last, jpeg = hub.wait_next(last)
        if jpeg is None:
            continue
        yield (b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: "
               + str(len(jpeg)).encode() + b"\r\n\r\n" + jpeg + b"\r\n")


def _sse(event, payload):
    return f"event: {event}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n"


def _alerts():
    client, hello = engine.register()
    try:
        yield "retry: 2000\n\n"
        yield _sse("hello", hello)
        while not client.dead:
            try:
                ev, payload = client.q.get(timeout=10)
            except queue.Empty:
                yield ": ping\n\n"             # keepalive + detects dead sockets
                continue
            yield _sse(ev, payload)
    finally:
        engine.unregister(client)


@app.route("/")
def index():
    return Response(INDEX_HTML, mimetype="text/html")   # raw string: no Jinja brace clashes


@app.route("/stream.mjpeg")
def stream():
    r = Response(_mjpeg(), mimetype="multipart/x-mixed-replace; boundary=frame")
    r.headers["Cache-Control"] = "no-store"
    return r


@app.route("/alert-stream")
def alert_stream():
    r = Response(_alerts(), mimetype="text/event-stream")
    r.headers["Cache-Control"] = "no-cache"
    r.headers["X-Accel-Buffering"] = "no"
    return r


@app.route("/api/status")
def api_status():
    return jsonify(engine.status())


@app.route("/api/temp")
def api_temp():
    return jsonify({"c": temp["c"]})


# ---- night vision (global: the recorder stores whatever the live stream shows)
@app.route("/api/nv", methods=["GET"])
def api_nv_get():
    return jsonify({"on": nv["on"], "available": Image is not None})


@app.route("/api/nv", methods=["POST"])
def api_nv_set():
    if Image is None:
        return jsonify({"error": "pillow not installed on the board: sudo apt install python3-pil"}), 503
    data = request.get_json(silent=True) or {}
    if "on" not in data:
        return jsonify({"error": "missing 'on'"}), 400
    nv["on"] = bool(data["on"])
    engine.broadcast("nv", {"on": nv["on"]})
    return jsonify({"on": nv["on"], "available": True})


# ---- pan servo
@app.route("/api/pan", methods=["GET"])
def api_pan_get():
    if servo is None:
        return jsonify({"ok": False, "angle": None, "min": PAN_MIN_DEG, "max": PAN_MAX_DEG})
    return jsonify(servo.status())


@app.route("/api/pan", methods=["POST"])
def api_pan_set():
    if servo is None:
        return jsonify({"error": "servo not available"}), 503
    data = request.get_json(silent=True) or {}
    if "angle" not in data:
        return jsonify({"error": "missing 'angle'"}), 400
    try:
        deg = float(data["angle"])
    except (TypeError, ValueError):
        return jsonify({"error": "angle must be a number"}), 400
    servo.set_angle(deg)
    return jsonify(servo.status())


# ---- recorder control
@app.route("/api/record", methods=["GET"])
def api_record_get():
    return jsonify(recorder.status())


@app.route("/api/record", methods=["POST"])
def api_record_set():
    action = (request.get_json(silent=True) or {}).get("action")
    if action == "start":
        return jsonify(recorder.start_manual())
    if action == "stop":
        return jsonify(recorder.stop())
    return jsonify({"error": "action must be 'start' or 'stop'"}), 400


@app.route("/api/record/dest", methods=["POST"])
def api_record_dest():
    # A switch between two folders you configured, NOT a free-text path: this API has no login by default,
    # and a settable path would let anyone on the network make the server write into any folder.
    data = request.get_json(silent=True) or {}
    if "usb" not in data:
        return jsonify({"error": "missing 'usb'"}), 400
    if data["usb"] and not fb_writable():
        return jsonify({"error": f"USB drive not found or not writable. Plug it in; its root needs a '{FALLBACK_NAME}' folder (or set FALLBACK_MOUNT)."}), 409
    return jsonify(recorder.set_dest(data["usb"]))


@app.route("/api/record/auto", methods=["POST"])
def api_record_auto():
    data = request.get_json(silent=True) or {}
    if "enabled" not in data:
        return jsonify({"error": "missing 'enabled'"}), 400
    return jsonify(recorder.set_auto(data["enabled"]))


# ---- recordings library
def _body():
    return request.get_json(silent=True) or {}


def _need(rid):
    p = rec_path(rid)
    if p is None:
        abort(404)
    return p


@app.route("/api/recs")
def api_recs():
    recs, storage = list_recordings()
    return jsonify({"recordings": recs, "storage": storage})


@app.route("/api/rec/<rid>/index")
def api_rec_index(rid):
    p = _need(rid)
    meta = read_header(p) or {}
    ix = get_index(p)
    n = len(ix.mask)                              # mask is appended last: every list has >= n items
    since = max(0, min(n, request.args.get("since", 0, type=int)))
    t0 = ix.ts[0] if n else None
    meta.update(id=rid, bytes=os.path.getsize(p))
    return jsonify({"from": since, "start": t0, "meta": meta,
                    "t": [round((x - t0) * 1000) for x in ix.ts[since:n]],
                    "m": "".join(str(b) for b in ix.mask[since:n])})


@app.route("/api/rec/<rid>/frame/<int:n>")
def api_rec_frame(rid, n):
    p = _need(rid)
    ix = get_index(p)
    if not 0 <= n < len(ix.mask):
        abort(404)
    try:
        with open(p, "rb") as f:
            f.seek(ix.off[n])
            data = f.read(ix.ln[n])
    except OSError:
        abort(404)
    r = Response(data, mimetype="image/jpeg")
    r.headers["Cache-Control"] = "private, max-age=3600"
    return r


@app.route("/api/rec/<rid>/thumb")
def api_rec_thumb(rid):
    p = _need(rid)
    ix = get_index(p)
    n = len(ix.mask)
    if not n:
        abort(404)
    i = min(n - 1, bisect.bisect_left(ix.ts, ix.ts[0] + 1.0, 0, n))   # ~1 s in, skips a black first frame
    return api_rec_frame(rid, i)


@app.route("/api/rec/<rid>/download.avi")
def api_rec_avi(rid):
    p = _need(rid)
    if (read_header(p) or {}).get("state") == "recording":
        return jsonify({"error": "still recording"}), 409
    ix = get_index(p)
    if not ix.mask:
        abort(404)
    length, gen = avi_stream(p, ix, read_header(p) or {})
    r = Response(gen, mimetype="video/x-msvideo")
    r.headers["Content-Length"] = str(length)
    r.headers["Content-Disposition"] = f'attachment; filename="{rid}.avi"'
    return r


@app.route("/api/rec/<rid>/rename", methods=["POST"])
def api_rec_rename(rid):
    try:
        return jsonify({"id": rename_rec(rid, str(_body().get("label", "")))})
    except FileNotFoundError:
        abort(404)
    except PermissionError as e:
        return jsonify({"error": str(e)}), 409
    except (OSError, ValueError) as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/rec/<rid>/lock", methods=["POST"])
def api_rec_lock(rid):
    if not set_locked(rid, _body().get("locked", True)):
        abort(404)
    return jsonify({"id": rid, "locked": bool(_body().get("locked", True))})


@app.route("/api/rec/<rid>", methods=["DELETE"])
def api_rec_delete(rid):
    ok, why = delete_rec(rid, force=request.args.get("force") == "1")
    if ok:
        return jsonify({"deleted": rid})
    return jsonify({"error": why}), 404 if why == "missing" else 409


@app.route("/api/recs/delete", methods=["POST"])
def api_recs_delete():
    done, skipped = [], []
    for rid in _body().get("ids", []):
        ok, why = delete_rec(str(rid))
        (done if ok else skipped).append(str(rid) if ok else {"id": str(rid), "reason": why})
    return jsonify({"deleted": done, "skipped": skipped})


@app.route("/api/recs/lock", methods=["POST"])
def api_recs_lock():
    d = _body()
    locked = bool(d.get("locked", True))
    ok = [str(r) for r in d.get("ids", []) if set_locked(str(r), locked)]
    return jsonify({"locked": locked, "ids": ok})

# ================================================================ a4: UI + entrypoint
# Redesigned UI: plain HTML/CSS/JS, no external requests, no web fonts.
INDEX_HTML = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>Smart Door</title>
<style>
:root{--bg:#0c1a1f;--s1:#12252b;--s2:#18323a;--ln:#264650;--tx:#e9f0ec;--mu:#8aa5a8;--ac:#e0b45c;--ac-i:#1a1304;--p:#ff7a4d;--d:#b79cff;--c:#6cb8ff;--rec:#ee3b52;--ok:#5fd3a0;color-scheme:dark;
--f:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;--h:Bahnschrift,"Roboto Condensed","Arial Narrow",system-ui,sans-serif;
box-sizing:border-box;padding-top:env(safe-area-inset-top,0px);padding-bottom:env(safe-area-inset-bottom,0px)}
@media(prefers-color-scheme:light){:root{--bg:#eef2ee;--s1:#fff;--s2:#e2e9e5;--ln:#c4d0cb;--tx:#12252b;--mu:#566b6e;--ac:#8a5f0c;--ac-i:#fff;--p:#d4481b;--d:#6f4fd0;--c:#1a6fb8;--rec:#c8203a;--ok:#1d8a5c;color-scheme:light}}
*{box-sizing:border-box;margin:0}
[hidden]{display:none!important}
html,body{height:100%}
body{background:var(--bg);color:var(--tx);font:14px/1.45 var(--f);overflow:hidden;display:flex;flex-direction:column}
button,select,input{font:inherit;color:inherit}
button{background:var(--s2);border:1px solid var(--ln);border-radius:6px;padding:0 12px;height:36px;display:inline-flex;align-items:center;justify-content:center;gap:8px;cursor:pointer;white-space:nowrap;touch-action:manipulation}
button:hover:not(:disabled){border-color:var(--mu)}
button:disabled{opacity:.4;cursor:not-allowed}
:focus-visible{outline:2px solid var(--ac);outline-offset:2px}
.i{width:18px;height:18px;fill:none;stroke:currentColor;stroke-width:2;stroke-linecap:round;stroke-linejoin:round;flex:none}
.sq{width:36px;padding:0}
.pri{background:var(--ac);border-color:var(--ac);color:var(--ac-i);font-weight:600}
.dng{background:var(--rec);border-color:var(--rec);color:#fff;font-weight:600}
.dot{width:8px;height:8px;border-radius:50%;background:var(--col,var(--mu));flex:none}
input[type=search],input[type=text],select{background:var(--s1);border:1px solid var(--ln);border-radius:6px;height:36px;padding:0 10px}
input[type=checkbox]{accent-color:var(--ac);width:18px;height:18px}
/* shell */
.app{flex:1;min-height:0;display:grid;grid-template-columns:84px minmax(0,1fr)}
nav{background:var(--s1);border-right:1px solid var(--ln);display:flex;flex-direction:column;padding:12px 8px;gap:4px}
nav button{flex-direction:column;height:62px;gap:4px;border:0;background:none;color:var(--mu);font-size:12px;border-radius:8px;position:relative}
nav button[aria-current=page]{color:var(--tx);background:var(--s2)}
nav button[aria-current=page]::before{content:"";position:absolute;left:-8px;top:14px;bottom:14px;width:3px;background:var(--ac);border-radius:0 3px 3px 0}
.bdg{position:absolute;top:6px;right:10px;font-size:11px;color:var(--mu)}
main{min-width:0;min-height:0;display:flex;flex-direction:column}
.top{display:flex;align-items:center;flex-wrap:wrap;gap:4px 18px;padding:10px 20px;border-bottom:1px solid var(--ln)}
.top h1{font:600 21px var(--h);letter-spacing:.2px;margin-right:auto}
.st{display:flex;align-items:center;gap:7px;color:var(--mu);font-size:13px;font-variant-numeric:tabular-nums}
.st.warn{--col:var(--ac)}.st.ok{--col:var(--ok)}.st.bad{--col:var(--rec)}.st.rec{--col:var(--rec);color:var(--tx)}.st.rec .dot{animation:bl 1.2s infinite}
@keyframes bl{50%{opacity:.25}}
/* live */
#v-live{flex:1;min-height:0;display:grid;grid-template-columns:minmax(0,1fr) 330px}
.stage{padding:16px 20px;display:flex;flex-direction:column;gap:14px;min-width:0;min-height:0;overflow:auto}
.video{position:relative;aspect-ratio:16/9;width:min(100%,calc((100dvh - 270px)*16/9));min-width:280px;background:#000;border-radius:4px;overflow:hidden;outline:3px solid transparent;outline-offset:-3px}
.video.alarm{animation:al 1s infinite}
@keyframes al{0%,100%{outline-color:var(--p)}50%{outline-color:transparent}}
.video img{width:100%;height:100%;display:block;object-fit:contain}
.hud{position:absolute;inset:10px 10px auto;display:flex;justify-content:space-between;gap:8px;pointer-events:none}
#chips{display:flex;gap:6px;flex-wrap:wrap}
.chip{padding:3px 10px;border-radius:4px;background:var(--col);color:#160b05;font-weight:600;font-size:13px}
#clk{color:#fff;font-variant-numeric:tabular-nums;text-shadow:0 1px 3px #000}
.nofeed{position:absolute;inset:0;background:rgba(5,9,11,.88);display:flex;flex-direction:column;align-items:center;justify-content:center;gap:4px;color:#8aa5a8;text-align:center;padding:12px}
.nofeed b{font:600 20px var(--h);color:#e9f0ec}
.ctrl{display:flex;flex-wrap:wrap;gap:10px 22px;align-items:center}
.rb{height:44px;padding:0 20px;font-weight:600;border-color:var(--rec);background:none;min-width:150px}
.rb .dot{background:var(--rec)}
.rb.on{background:var(--rec);color:#fff}.rb.on .dot{background:#fff;border-radius:2px}
.sw{background:none;border:0;padding:0;gap:10px}
.sw b{width:36px;height:20px;border-radius:10px;background:var(--s2);border:1px solid var(--ln);position:relative;transition:background .15s}
.sw b::after{content:"";position:absolute;top:2px;left:2px;width:14px;height:14px;border-radius:50%;background:var(--mu);transition:left .15s}
.sw[aria-checked=true] b{background:var(--ac);border-color:var(--ac)}
.sw[aria-checked=true] b::after{left:18px;background:var(--ac-i)}
.pan{display:flex;align-items:center;gap:8px;flex:1;min-width:250px}
.pan input{flex:1;min-width:0;accent-color:var(--ac)}
.pan input:disabled{opacity:.35}
#pv{min-width:3.6em;text-align:right;color:var(--mu);font-variant-numeric:tabular-nums}
.err{flex-basis:100%;color:var(--rec)}
.log{border-left:1px solid var(--ln);display:flex;flex-direction:column;min-height:0;background:var(--s1)}
.log h2,.lh{font:600 15px var(--h);padding:14px 16px;display:flex;justify-content:space-between;border-bottom:1px solid var(--ln)}
.log h2 span{color:var(--mu);font-weight:400;font-family:var(--f);font-size:13px}
#log{list-style:none;overflow:auto;flex:1}
#log li{display:grid;grid-template-columns:58px 1fr auto;gap:8px;padding:10px 16px 10px 13px;border-left:3px solid var(--col,var(--ln));border-bottom:1px solid var(--ln)}
#log .t{color:var(--mu);font-variant-numeric:tabular-nums}
#log .on{background:var(--s2);font-weight:600}.on .cf{animation:bl 1.2s infinite}
#log .en{opacity:.6}
#log .x{color:var(--mu);--col:var(--ln)}
.cf{color:var(--mu);font-variant-numeric:tabular-nums}
.empty{color:var(--mu);padding:28px 16px;max-width:36ch}
/* library */
#v-lib{flex:1;overflow:auto;padding:16px 20px}
.in{max-width:1100px;margin:0 auto}
.tools{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
.tools input[type=search]{flex:1;min-width:200px}
.seg{display:flex;border:1px solid var(--ln);border-radius:6px;overflow:hidden}
.seg button{border:0;border-radius:0;background:var(--s1)}
.seg button[aria-pressed=true]{background:var(--s2);box-shadow:inset 0 -2px var(--ac)}
.sa{display:flex;align-items:center;gap:6px;color:var(--mu)}
.meter{height:4px;background:var(--s2);margin:16px 0 6px;border-radius:2px;overflow:hidden}
#mb{height:100%;background:var(--ac)}
.mu{color:var(--mu);font-size:13px}
.bulk{position:sticky;top:-16px;z-index:3;display:flex;gap:8px;align-items:center;flex-wrap:wrap;padding:8px 12px;background:var(--s2);border:1px solid var(--ln);border-radius:8px;margin:10px 0}
.bulk b{margin-right:auto}
.dayh{font:600 14px var(--h);color:var(--mu);padding:20px 0 6px}
.rr{display:grid;grid-template-columns:24px 128px minmax(0,1fr) auto;gap:14px;align-items:center;padding:10px 6px;border-bottom:1px solid var(--ln)}
.rr.sel{background:var(--s1)}
.th{position:relative;padding:0;height:auto;width:128px;aspect-ratio:16/9;border-radius:4px;overflow:hidden;background:#000;border-color:transparent}
.th img{width:100%;height:100%;object-fit:cover;display:block}
.du{position:absolute;right:4px;bottom:4px;background:rgba(0,0,0,.78);color:#fff;font-size:12px;padding:0 5px;border-radius:3px}
.du.rc{background:var(--rec)}
.l1{display:flex;gap:8px;align-items:center}
.tag{font-size:12px;color:var(--mu);border:1px solid var(--ln);border-radius:4px;padding:0 6px}.tag.usb{color:var(--ac);border-color:var(--ac)}
.mt{display:flex;gap:6px 12px;flex-wrap:wrap;align-items:center;color:var(--mu);font-size:13px}
.mt span{display:inline-flex;gap:5px;align-items:center}
.fn{font:11px ui-monospace,Menlo,Consolas,monospace;color:var(--mu);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.ac{display:flex;gap:4px}
/* player */
#pl{--s1:#12252b;--s2:#18323a;--ln:#264650;--tx:#e9f0ec;--mu:#8aa5a8;--ac:#e0b45c;--ac-i:#1a1304;--p:#ff7a4d;--d:#b79cff;--c:#6cb8ff;color:var(--tx);position:fixed;inset:0;z-index:20;background:#05090b;display:flex;flex-direction:column;padding:env(safe-area-inset-top) env(safe-area-inset-right) env(safe-area-inset-bottom) env(safe-area-inset-left);height:100dvh}
.pt{display:flex;align-items:center;gap:10px;padding:10px 14px;border-bottom:1px solid var(--ln)}
.pi{flex:1;min-width:0}.pi b,.pi span{display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.pi span{color:var(--mu);font-size:12px}
.pa{display:flex;gap:6px}
.stg{flex:1;min-height:0;display:flex;align-items:center;justify-content:center;position:relative}
#cv{max-width:100%;max-height:100%;background:#000}
.lv{position:absolute;top:10px;left:10px;background:var(--rec);color:#fff;font-weight:600;padding:2px 10px;border-radius:4px}
.pb{padding:10px 14px 12px;border-top:1px solid var(--ln);display:flex;flex-direction:column;gap:10px}
.sc{position:relative;height:42px;background:var(--s1);border:1px solid var(--ln);border-radius:6px;cursor:pointer;touch-action:none;user-select:none}
#mk{position:absolute;inset:0;width:100%;height:100%}
#cur{position:absolute;top:-4px;bottom:-4px;width:3px;margin-left:-1.5px;background:#fff;border-radius:2px;pointer-events:none;box-shadow:0 0 0 1px #000}
#tip{position:absolute;bottom:48px;transform:translateX(-50%);background:#000;border:1px solid var(--ln);padding:2px 6px;border-radius:4px;font-size:12px;pointer-events:none;white-space:nowrap}
.cl{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.tr{display:flex;gap:4px}.tr button{min-width:38px;padding:0 8px}
.g{flex:1}
.tm{font-size:15px;font-variant-numeric:tabular-nums}
.dim{color:var(--mu);font-size:12px;font-variant-numeric:tabular-nums}
.lg{display:flex;gap:14px;align-items:center}.lg span{display:inline-flex;gap:5px;align-items:center}
/* dialog + toast */
dialog{background:var(--s1);color:var(--tx);border:1px solid var(--ln);border-radius:10px;padding:20px;max-width:440px;width:calc(100% - 32px);margin:auto}
dialog::backdrop{background:rgba(0,0,0,.6)}
dialog h3{font:600 18px var(--h);margin-bottom:6px}dialog p{color:var(--mu);margin-bottom:12px;word-break:break-all}dialog input{width:100%}
.dr{display:flex;flex-direction:row-reverse;gap:8px;margin-top:16px}
#toasts{position:fixed;bottom:calc(16px + env(safe-area-inset-bottom));left:50%;transform:translateX(-50%);z-index:40;display:flex;flex-direction:column;gap:6px;align-items:center;max-width:calc(100% - 32px)}
.toast{background:var(--s2);border:1px solid var(--ln);padding:8px 14px;border-radius:6px}.toast.bad{border-color:var(--rec)}
/* small screens */
@media(max-width:820px){
 .app{grid-template-columns:minmax(0,1fr);grid-template-rows:minmax(0,1fr) auto}
 nav{order:2;flex-direction:row;border-right:0;border-top:1px solid var(--ln);padding:6px 10px}
 nav button{flex:1;height:52px}nav button[aria-current=page]::before{left:20%;right:20%;top:-6px;bottom:auto;width:auto;height:3px;border-radius:0 0 3px 3px}
 .bdg{right:20%}
 .top{padding:8px 14px}.top h1{font-size:18px}
 #v-live{display:block;overflow:auto}
 .stage{padding:12px 14px;overflow:visible}.video{width:100%}
 .log{border-left:0;border-top:1px solid var(--ln)}#log{max-height:none}
 .rb{flex:1}.pan{flex-basis:100%}
 #v-lib{padding:12px 14px}.tools input[type=search]{flex-basis:100%}
 .rr{grid-template-columns:24px 104px minmax(0,1fr)}.th{width:104px}.ac{grid-column:1/-1;justify-content:space-between}.ac button{flex:1}
 .pt{flex-wrap:wrap}.pa{flex-basis:100%}.pa button{flex:1}.tx,.keys{display:none}
 .tr{flex-basis:100%}.tr button{flex:1;padding:0}
}
@media(max-height:520px){.pt{padding:4px 10px}.pi span,.lg{display:none}.pb{padding:6px 10px;gap:6px}.sc{height:32px}.cl button{height:30px}}
@media(prefers-reduced-motion:reduce){*{animation:none!important;transition:none!important}}
</style></head>
<body>
<svg width="0" height="0" style="position:absolute" aria-hidden="true"><defs>
<symbol id="i-cam" viewBox="0 0 24 24"><path d="M3 7h3l2-3h8l2 3h3v12H3z"/><circle cx="12" cy="13" r="4"/></symbol>
<symbol id="i-lib" viewBox="0 0 24 24"><rect x="3" y="3" width="7" height="7"/><rect x="14" y="3" width="7" height="7"/><rect x="3" y="14" width="7" height="7"/><rect x="14" y="14" width="7" height="7"/></symbol>
<symbol id="i-lock" viewBox="0 0 24 24"><rect x="5" y="11" width="14" height="10" rx="2"/><path d="M8 11V7a4 4 0 018 0v4"/></symbol>
<symbol id="i-unlock" viewBox="0 0 24 24"><rect x="5" y="11" width="14" height="10" rx="2"/><path d="M8 11V7a4 4 0 017.5-1.5"/></symbol>
<symbol id="i-trash" viewBox="0 0 24 24"><path d="M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13"/></symbol>
<symbol id="i-edit" viewBox="0 0 24 24"><path d="M4 20l1-4L16 5l3 3L8 19z"/></symbol>
<symbol id="i-dl" viewBox="0 0 24 24"><path d="M12 4v11m-5-4l5 5 5-5M5 20h14"/></symbol>
<symbol id="i-play" viewBox="0 0 24 24"><path d="M7 4l13 8-13 8z" fill="currentColor"/></symbol>
<symbol id="i-pause" viewBox="0 0 24 24"><path d="M7 4h3v16H7zM14 4h3v16h-3z" fill="currentColor"/></symbol>
<symbol id="i-l" viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></symbol>
<symbol id="i-r" viewBox="0 0 24 24"><path d="M9 5l7 7-7 7"/></symbol>
<symbol id="i-ll" viewBox="0 0 24 24"><path d="M11 5l-7 7 7 7M20 5l-7 7 7 7"/></symbol>
<symbol id="i-rr" viewBox="0 0 24 24"><path d="M13 5l7 7-7 7M4 5l7 7-7 7"/></symbol>
<symbol id="i-bs" viewBox="0 0 24 24"><path d="M6 5v14M19 5l-9 7 9 7z"/></symbol>
<symbol id="i-fs" viewBox="0 0 24 24"><path d="M19 5v14M5 5l9 7-9 7z"/></symbol>
<symbol id="i-x" viewBox="0 0 24 24"><path d="M6 6l12 12M18 6L6 18"/></symbol>
<symbol id="i-moon" viewBox="0 0 24 24"><path d="M20 14A8 8 0 0110 4a8 8 0 1010 10z"/></symbol>
<symbol id="i-full" viewBox="0 0 24 24"><path d="M4 9V4h5M15 4h5v5M20 15v5h-5M9 20H4v-5"/></symbol>
</defs></svg>
<div class="app">
<nav aria-label="Views">
 <button id="tL" aria-current="page"><svg class="i"><use href="#i-cam"/></svg>Live</button>
 <button id="tB"><svg class="i"><use href="#i-lib"/></svg>Recordings<span class="bdg" id="tc"></span></button>
</nav>
<main>
 <header class="top"><h1>Front door</h1>
  <span class="st" id="sf"><i class="dot"></i><span></span></span>
  <span class="st" id="sa"><i class="dot"></i><span></span></span>
  <span class="st" id="sr"><i class="dot"></i><span></span></span>
  <span class="st" id="sT"><i class="dot"></i><span></span></span>
 </header>

 <section id="v-live">
  <div class="stage">
   <div class="video" id="video">
    <img id="cam" alt="Live camera">
    <div class="hud"><div id="chips"></div><time id="clk"></time></div>
    <div class="nofeed" id="nofeed" hidden><b>No camera feed</b><span>Waiting for the detector to connect.</span></div>
   </div>
   <div class="ctrl">
    <button class="rb" id="rb"><i class="dot"></i><span>Record</span></button>
    <button class="sw" id="auto" role="switch" aria-checked="true"><b></b>Record on detection</button>
    <button class="sw" id="usbb" role="switch" aria-checked="false" hidden title="New recordings are saved to the USB drive while it is plugged in. Applies to the next recording, not the one in progress."><b></b><span id="usbt">Save to USB drive</span></button>
    <button class="sw" id="nvb" role="switch" aria-checked="false" title="Inverts colours in the live view and in recordings"><b></b>Night vision</button>
    <button id="watch" hidden>Watch current recording</button>
    <div class="pan"><button class="sq" id="pL" aria-label="Pan left"><svg class="i"><use href="#i-l"/></svg></button><input type="range" id="ps" min="0" max="180" value="90" aria-label="Pan angle"><button class="sq" id="pR" aria-label="Pan right"><svg class="i"><use href="#i-r"/></svg></button><span id="pv"></span></div>
    <div class="err" id="rerr" hidden></div>
   </div>
  </div>
  <aside class="log"><h2>Activity <span id="cnt"></span></h2>
   <ol id="log"></ol></aside>
 </section>

 <section id="v-lib" hidden><div class="in">
  <div class="tools">
   <input type="search" id="q" placeholder="Search label or file name" aria-label="Search recordings">
   <div class="seg" id="sg"><button data-t="all" aria-pressed="true">All</button><button data-t="auto" aria-pressed="false">Auto</button><button data-t="manual" aria-pressed="false">Manual</button></div>
   <div class="seg" id="cg"><button data-c="person" aria-pressed="false"><i class="dot" style="--col:var(--p)"></i>Person</button><button data-c="dog" aria-pressed="false"><i class="dot" style="--col:var(--d)"></i>Dog</button><button data-c="cat" aria-pressed="false"><i class="dot" style="--col:var(--c)"></i>Cat</button><button id="fl" aria-pressed="false"><svg class="i"><use href="#i-lock"/></svg>Locked</button></div>
   <select id="so" aria-label="Sort"><option value="new">Newest first</option><option value="old">Oldest first</option><option value="long">Longest</option><option value="big">Largest</option></select>
   <label class="sa"><input type="checkbox" id="sel">Select all</label>
  </div>
  <div class="meter"><div id="mb"></div></div>
  <div class="mu" id="mt"></div>
  <details class="mu" style="margin-top:8px"><summary>How recordings are named</summary>
   <p style="margin-top:6px"><span class="fn" style="white-space:normal">2026-11-28_14-32-05_auto_person-dog_1m05s__courier.rec</span><br>Start time, then auto (started by a detection) or manual (you pressed Record), what was detected, duration, and the label you gave it.</p></details>
  <div class="bulk" id="bulk" hidden><b id="bn"></b>
   <button id="bLk"><svg class="i"><use href="#i-lock"/></svg>Lock</button><button id="bUn"><svg class="i"><use href="#i-unlock"/></svg>Unlock</button><button class="dng" id="bDl"><svg class="i"><use href="#i-trash"/></svg>Delete</button><button id="bCl">Clear</button></div>
  <div id="lst"></div>
 </div></section>
</main></div>

<div id="pl" hidden>
 <div class="pt"><button class="sq" id="pX" aria-label="Close"><svg class="i"><use href="#i-x"/></svg></button>
  <div class="pi"><b id="pT"></b><span id="pS"></span><span class="fn" id="pF"></span></div>
  <div class="pa"><button id="pRn"><svg class="i"><use href="#i-edit"/></svg><span class="tx">Rename</span></button><button id="pLk"></button><button id="pSn"><svg class="i"><use href="#i-cam"/></svg><span class="tx">Snapshot</span></button><button id="pAv"><svg class="i"><use href="#i-dl"/></svg><span class="tx">AVI</span></button><button class="dng" id="pDl" aria-label="Delete"><svg class="i"><use href="#i-trash"/></svg></button></div></div>
 <div class="stg"><canvas id="cv" width="640" height="360"></canvas><div class="lv" id="lv" hidden>● File still recording</div></div>
 <div class="pb">
  <div class="sc" id="sc"><canvas id="mk"></canvas><div id="cur"></div><div id="tip" hidden></div></div>
  <div class="cl">
   <div class="tr">
    <button id="b0" title="Start (Home)" aria-label="Start"><svg class="i"><use href="#i-bs"/></svg></button>
    <button id="bpd" title="Previous detection ([)" aria-label="Previous detection"><svg class="i"><use href="#i-ll"/></svg></button>
    <button id="bm" title="Back 10 s (J)">−10</button>
    <button id="bsb" title="Previous frame (,)" aria-label="Previous frame"><svg class="i"><use href="#i-l"/></svg></button>
    <button class="pri" id="pp" title="Play / pause (Space)" aria-label="Play"></button>
    <button id="bsf" title="Next frame (.)" aria-label="Next frame"><svg class="i"><use href="#i-r"/></svg></button>
    <button id="bp" title="Forward 10 s (L)">+10</button>
    <button id="bnd" title="Next detection (])" aria-label="Next detection"><svg class="i"><use href="#i-rr"/></svg></button>
    <button id="b1" title="End (End)" aria-label="End"><svg class="i"><use href="#i-fs"/></svg></button>
   </div>
   <select id="spd" aria-label="Speed"></select><span class="g"></span>
   <span class="tm" id="tm"></span><span class="dim" id="wc"></span><span class="dim" id="fr"></span>
   <button class="sq" id="pFs" aria-label="Fullscreen"><svg class="i"><use href="#i-full"/></svg></button>
  </div>
  <div class="dim lg"><span><i class="dot" style="--col:var(--p)"></i>person</span><span><i class="dot" style="--col:var(--d)"></i>dog</span><span><i class="dot" style="--col:var(--c)"></i>cat</span><span class="keys">Space play · ←/→ 5 s · J/L 10 s · , . frame · [ ] detections · ↑↓ speed · S snapshot</span></div>
 </div>
</div>
<dialog id="dlg"></dialog><div id="toasts"></div>

<script>
(()=>{
const $=id=>document.getElementById(id),pad=n=>String(n).padStart(2,"0"),enc=encodeURIComponent;
const ic=n=>`<svg class="i"><use href="#i-${n}"/></svg>`;
const esc=s=>String(s).replace(/[&<>"]/g,c=>"&#"+c.charCodeAt(0)+";");
const hh=t=>new Date(t*1e3).toLocaleTimeString([],{hour12:false});
const fd=s=>{s=Math.round(s||0);const h=s/3600|0,m=s%3600/60|0;return h?`${h}h${pad(m)}m${pad(s%60)}s`:`${m}m${pad(s%60)}s`};
const fb=b=>b>=1e9?(b/1e9).toFixed(2)+" GB":b>=1e6?(b/1e6).toFixed(1)+" MB":Math.max(1,Math.round(b/1e3))+" KB";
const clk=ms=>{const s=Math.max(0,ms)/1e3,h=s/3600|0,m=s%3600/60|0,f=(s%60).toFixed(1);return (h?h+":"+pad(m):m)+":"+(f.length<4?"0":"")+f};
const slug=s=>s.toLowerCase().replace(/[^a-z0-9]+/g,"-").replace(/^-+|-+$/g,"").slice(0,40).replace(/^-+|-+$/g,"");   // mirrors slugify()
const day=t=>{if(!t)return "Unknown date";const d=new Date(t*1e3),n=new Date(),y=new Date(n-864e5),k=x=>x.toDateString();return k(d)===k(n)?"Today":k(d)===k(y)?"Yesterday":d.toLocaleDateString([],{weekday:"short",day:"numeric",month:"short",year:d.getFullYear()===n.getFullYear()?undefined:"numeric"})};
const cap=s=>s[0].toUpperCase()+s.slice(1);
const CAP={person:"Person at the door",dog:"Dog detected",cat:"Cat detected"},COL={person:"--p",dog:"--d",cat:"--c"};
const LANES=[[1,"p"],[2,"d"],[4,"c"]];   // mask bit -> colour token (matches CLS_BIT in server)
const C={},cols=()=>{const s=getComputedStyle($("pl"));for(const k of["p","d","c"])C[k]=s.getPropertyValue("--"+k).trim()};cols();
matchMedia("(prefers-color-scheme:light)").onchange=cols;

async function api(url,method="GET",body){
 const r=await fetch(url,{method,headers:body?{"Content-Type":"application/json"}:undefined,body:body?JSON.stringify(body):undefined});
 let j=null;try{j=await r.json()}catch(e){}
 if(!r.ok)throw Object.assign(new Error((j&&j.error)||r.statusText),{status:r.status});
 return j}
function toast(m,bad){const t=document.createElement("div");t.className="toast"+(bad?" bad":"");t.textContent=m;$("toasts").append(t);setTimeout(()=>t.remove(),bad?6e3:3e3)}
// ask(title,text,{input,prev,ok,danger}) -> null on cancel, string (input) or true
function ask(t,p,o={}){return new Promise(res=>{const d=$("dlg");d.innerHTML='<form method="dialog"><h3></h3><p></p><input type="text" maxlength="60" hidden><div class="dr"><button value="ok"></button><button value="c">Cancel</button></div></form>';
 const[h,pp,inp]=d.querySelectorAll("h3,p,input"),b=d.querySelector("[value=ok]");h.textContent=t;pp.textContent=p||"";b.textContent=o.ok||"OK";b.className=o.danger?"dng":"pri";
 if(o.input!=null){inp.hidden=false;inp.value=o.input;if(o.prev){const u=()=>pp.textContent=o.prev(inp.value);inp.oninput=u;u()}}
 d.returnValue="";d.onclose=()=>res(d.returnValue==="ok"?(o.input!=null?inp.value:true):null);d.showModal();if(o.input!=null)inp.select()})}

/* ---------------------------------------------------------------- views */
let view="live";
const setCur=(b,on)=>on?b.setAttribute("aria-current","page"):b.removeAttribute("aria-current");
function setV(v){view=v;$("v-live").hidden=v!=="live";$("v-lib").hidden=v!=="lib";setCur($("tL"),v==="live");setCur($("tB"),v==="lib");
 // hold the MJPEG connection only while visible (browsers cap connections per host)
 if(v==="live")$("cam").src="/stream.mjpeg?"+Date.now();else $("cam").removeAttribute("src");
 history.replaceState(null,"",v==="lib"?"#recordings":"#live");if(v==="lib")loadLib()}
$("tL").onclick=()=>setV("live");$("tB").onclick=()=>setV("lib");
$("cam").onerror=()=>{if(view==="live")setTimeout(()=>{if(view==="live")$("cam").src="/stream.mjpeg?"+Date.now()},2e3)};

/* ---------------------------------------------------------------- live: state, status, alerts */
const S={feed:null,conn:null},act=new Map(),rec={on:false,auto:true,err:null,tr:null,t0:0};
const EMPTY='<li class="empty" id="empty">Nothing detected yet. People, dogs and cats show up here as they are seen.</li>';
const rt=()=>clk(Date.now()-rec.t0).replace(/\.\d$/,"");
function st(id,cls,txt){$(id).className="st "+cls;$(id).lastChild.textContent=txt}
function status(){
 st("sf",S.feed==null?"":S.feed?"ok":"bad",S.feed==null?"Camera…":S.feed?"Camera live":"Camera lost");
 st("sa",S.conn==null?"":S.conn?"ok":"bad",S.conn==null?"Alerts connecting…":S.conn?"Alerts connected":"Alerts reconnecting…");
 st("sr",rec.on?"rec":"",rec.on?"Recording "+rt()+(rec.dest==="usb"?" → USB":""):rec.auto?"Auto-record armed":"Not recording");
 $("nofeed").hidden=S.feed!==false;
 $("rb").classList.toggle("on",rec.on);$("rb").querySelector("span").textContent=rec.on?"Stop · "+rt():"Record";
 $("usbt").textContent="Save to USB drive"+(rec.prefer&&rec.usb===false?" (drive not found, saving internally)":"");
 $("watch").hidden=!rec.on;$("rerr").hidden=!rec.err;$("rerr").textContent=rec.err?"Recorder error: "+rec.err+". Check disk space and REC_DIR.":""}
function chips(){$("chips").replaceChildren(...[...act.keys()].map(n=>{const c=document.createElement("span");c.className="chip";c.style.setProperty("--col","var("+COL[n]+")");c.textContent=cap(n);return c}));
 $("video").classList.toggle("alarm",act.size>0);document.title=act.size?"● Alert · Smart Door":"Smart Door"}
function addRow(n,kind,v,ts){const e=$("empty");if(e)e.remove();const li=document.createElement("li");li.className=kind==="enter"?"on":"x";
 if(kind==="enter")li.style.setProperty("--col","var("+COL[n]+")");
 li.innerHTML=`<span class="t">${hh(ts)}</span><span>${kind==="enter"?CAP[n]:cap(n)+" left"}</span><span class="cf">${v}</span>`;
 $("log").prepend(li);while($("log").children.length>200)$("log").lastChild.remove();$("cnt").textContent=$("log").children.length+" events";return li}
function apply(ev){
 if(ev.state==="enter")act.set(ev.cls,addRow(ev.cls,"enter",ev.conf+"%",ev.ts));
 else{const li=act.get(ev.cls);if(li){li.className="en";act.delete(ev.cls)}addRow(ev.cls,"exit",ev.duration+"s",ev.ts)}
 chips()}
$("log").innerHTML=EMPTY;

const TW=70,TH=80;   // degC: amber from TW, red from TH
function setTemp(c){st("sT",c==null?"":c>=TH?"bad":c>=TW?"warn":"ok",c==null?"Temp —":"Temp "+c.toFixed(1)+" °C")}
const es=new EventSource("/alert-stream");
es.onopen=()=>{S.conn=true;status()};es.onerror=()=>{S.conn=false;setTemp(null);status()};
es.addEventListener("temp",e=>setTemp(JSON.parse(e.data).c));
es.addEventListener("hello",e=>{const s=JSON.parse(e.data);
 $("log").innerHTML=EMPTY;$("cnt").textContent="";act.clear();
 s.history.forEach(apply);s.active.forEach(a=>{if(!act.has(a.cls))apply({cls:a.cls,state:"enter",conf:a.conf,ts:a.since})});
 S.feed=s.feed_ok;setRec(s.rec);setNv(s.nv);setTemp(s.temp);chips();status()});
es.addEventListener("alert",e=>apply(JSON.parse(e.data)));
es.addEventListener("feed",e=>{S.feed=JSON.parse(e.data).ok;status()});
es.addEventListener("rec",e=>{setRec(JSON.parse(e.data));libSoon()});
es.addEventListener("nv",e=>setNv(JSON.parse(e.data).on));

/* ---------------------------------------------------------------- recorder / night vision / pan */
function setRec(s){if(!s)return;rec.on=!!s.recording;rec.auto=!!s.auto;rec.err=s.error||null;rec.tr=s.trigger||null;rec.dest=s.dest||null;rec.t0=rec.on?Date.now()-(s.elapsed||0)*1e3:0;
 $("auto").setAttribute("aria-checked",rec.auto);rec.prefer=!!s.prefer_usb;rec.usb=s.usb;$("usbb").hidden=s.usb==null;$("usbb").setAttribute("aria-checked",rec.prefer);status()}
$("rb").onclick=async e=>{const b=e.currentTarget;b.disabled=true;try{setRec(await api("/api/record","POST",{action:rec.on?"stop":"start"}))}catch(x){toast(x.message,1)}finally{b.disabled=false}};
$("usbb").onclick=async e=>{const b=e.currentTarget;b.disabled=true;try{setRec(await api("/api/record/dest","POST",{usb:!rec.prefer}))}catch(x){toast(x.message,1)}finally{b.disabled=false}};
$("auto").onclick=async()=>{try{setRec(await api("/api/record/auto","POST",{enabled:!rec.auto}))}catch(x){toast(x.message,1)}};
function setNv(on){$("nvb").setAttribute("aria-checked",!!on)}
$("nvb").onclick=async e=>{const b=e.currentTarget;b.disabled=true;try{setNv((await api("/api/nv","POST",{on:b.getAttribute("aria-checked")!=="true"})).on)}catch(x){toast(x.message,1)}finally{b.disabled=false}};
// id comes from GET: the SSE "rec" payload's id field is the event sequence number
$("watch").onclick=async()=>{try{const s=await api("/api/record");s.id?openP(s.id):toast("Recording file is still being created, try again in a second",1)}catch(x){toast(x.message,1)}};
setInterval(()=>{if(rec.on)status()},500);

const pan={min:0,max:180,angle:90,ok:false};let pt=null;
function panUI(s){if(s&&s.min!=null){pan.min=s.min;pan.max=s.max;pan.ok=s.ok;if(s.angle!=null)pan.angle=s.angle}
 const sl=$("ps");sl.min=pan.min;sl.max=pan.max;sl.value=pan.angle;sl.disabled=!pan.ok;$("pL").disabled=$("pR").disabled=!pan.ok;$("pv").textContent=pan.ok?Math.round(pan.angle)+"°":"offline"}
function sendPan(a){pan.angle=a;$("pv").textContent=Math.round(a)+"°";clearTimeout(pt);
 pt=setTimeout(()=>fetch("/api/pan",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({angle:a})}).then(r=>r.json()).then(panUI).catch(()=>{}),60)}
$("ps").oninput=e=>sendPan(+e.target.value);
$("pL").onclick=()=>sendPan(Math.max(pan.min,pan.angle-5));$("pR").onclick=()=>sendPan(Math.min(pan.max,pan.angle+5));
panUI();fetch("/api/pan").then(r=>r.json()).then(panUI).catch(()=>{});

/* ---------------------------------------------------------------- library */
const L={recs:[],st:null,sel:new Set(),q:"",t:"all",c:new Set(),lk:false,so:"new"};
const byId=id=>L.recs.find(r=>r.id===id);
async function loadLib(){try{const d=await api("/api/recs");L.recs=d.recordings;L.st=d.storage;
 const ids=new Set(L.recs.map(r=>r.id));[...L.sel].forEach(i=>ids.has(i)||L.sel.delete(i));
 $("tc").textContent=L.recs.length||"";if(view==="lib")lib()}catch(e){toast("Can’t load recordings: "+e.message,1)}}
let lt=null;const libSoon=()=>{clearTimeout(lt);lt=setTimeout(loadLib,400)};
setInterval(()=>{if(view==="lib"&&rec.on&&!document.hidden)loadLib()},5e3);
function vis(){const q=L.q.trim().toLowerCase(),S={new:(a,b)=>b.id.localeCompare(a.id),old:(a,b)=>a.id.localeCompare(b.id),long:(a,b)=>(b.duration||0)-(a.duration||0),big:(a,b)=>b.bytes-a.bytes};
 return L.recs.filter(r=>(L.t==="all"||r.trigger===L.t)&&(!L.lk||r.locked)&&(!L.c.size||r.classes.some(c=>L.c.has(c)))&&(!q||(r.id+" "+r.label).toLowerCase().includes(q))).sort(S[L.so])}
function lib(){
 const s=L.st;if(s){const p=Math.min(100,s.used/s.cap*100);$("mb").style.width=p+"%";$("mb").style.background=p>=90?"var(--rec)":"";
  const f=s.fallback;
  $("mt").textContent=`${fb(s.used)} of ${fb(s.cap)} cap · ${fb(s.free)} free on disk`+(f?` · USB fallback: ${f.mounted?`${fb(f.used)} used, ${fb(f.free)} free (used when internal is full or the USB switch is on)`:"not mounted"}`:"")+" · oldest unlocked recordings are deleted first when all storage is full"}
 const list=vis();let d=null,h="";
 if(!list.length)h=`<div class="empty">${L.recs.length?"No recordings match these filters.":"No recordings yet. They appear when something is detected, or when you press Record on the Live tab."}</div>`;
 for(const r of list){
  if(L.so==="new"||L.so==="old"){const x=day(r.start);if(x!==d){d=x;h+=`<div class="dayh">${x}</div>`}}
  const sl=L.sel.has(r.id),cl=r.classes.map(c=>`<span><i class="dot" style="--col:var(${COL[c]})"></i>${c}</span>`).join("")||"<span>no detections</span>",dis=r.recording?" disabled":"";
  h+=`<div class="rr${sl?" sel":""}" data-id="${r.id}"><input type="checkbox" class="pk" aria-label="Select recording"${sl?" checked":""}${dis}>
  <button class="th" data-a="play" aria-label="Play"><img src="/api/rec/${enc(r.id)}/thumb" loading="lazy" alt="" onerror="this.remove()"><span class="du${r.recording?" rc":""}">${r.recording?"● REC":fd(r.duration)}</span></button>
  <div><div class="l1"><b>${r.start?hh(r.start):"—"}</b><span class="tag">${r.trigger}</span>${r.where==="usb"?'<span class="tag usb">USB</span>':""}${r.locked?ic("lock"):""}${r.label?`<span>${esc(r.label)}</span>`:""}</div>
  <div class="mt">${cl}<span>${fb(r.bytes)}</span>${r.frames?`<span>${r.frames} frames</span>`:""}</div><div class="fn" title="${r.id}.rec">${r.id}.rec</div></div>
  <div class="ac"><button class="sq" data-a="play" aria-label="Play">${ic("play")}</button><button class="sq" data-a="ren" aria-label="Rename"${dis}>${ic("edit")}</button><button class="sq" data-a="lk" aria-label="${r.locked?"Unlock":"Lock"}"${dis}>${ic(r.locked?"unlock":"lock")}</button><button class="sq" data-a="dl" aria-label="Download AVI"${dis}>${ic("dl")}</button><button class="sq" data-a="del" aria-label="Delete"${dis}>${ic("trash")}</button></div></div>`}
 $("lst").innerHTML=h;bulk()}
function bulk(){const n=L.sel.size;$("bulk").hidden=!n;$("bn").textContent=`${n} selected · ${fb([...L.sel].reduce((a,i)=>a+((byId(i)||{}).bytes||0),0))}`;
 const v=vis().filter(r=>!r.recording);$("sel").checked=v.length>0&&v.every(r=>L.sel.has(r.id))}
function dl(id){const a=document.createElement("a");a.href=`/api/rec/${enc(id)}/download.avi`;a.download=id+".avi";document.body.append(a);a.click();a.remove()}
async function ren(id,cur){const v=await ask("Rename recording","The label shows in the library and is appended to the file name.",{input:cur||"",ok:"Save",prev:v=>{const s=slug(v);return id.split("__")[0]+(s?"__"+s:"")+".rec"}});
 if(v===null)return null;try{const j=await api(`/api/rec/${enc(id)}/rename`,"POST",{label:v});toast("Renamed");loadLib();return{id:j.id,label:v}}catch(e){toast(e.message,1);return null}}
async function lockRecs(ids,v){ids=ids.filter(i=>{const r=byId(i);return !r||!r.recording});if(!ids.length)return;
 try{await api("/api/recs/lock","POST",{ids,locked:v});toast(v?"Locked":"Unlocked")}catch(e){toast(e.message,1)}loadLib()}
async function delRecs(ids){   // -> true if anything was deleted
 const it=ids.map(byId).filter(r=>r&&!r.recording);if(!it.length)return false;let n=0;
 try{
  if(it.length===1&&it[0].locked){
   if(!await ask("Delete locked recording?",`${it[0].id}.rec is locked. This can’t be undone.`,{ok:"Delete anyway",danger:1}))return false;
   await api(`/api/rec/${enc(it[0].id)}?force=1`,"DELETE");n=1}
  else{const go=it.filter(r=>!r.locked),skip=it.length-go.length;
   if(!go.length){toast("All selected recordings are locked. Unlock them first.",1);return false}
   if(!await ask(`Delete ${go.length} recording${go.length>1?"s":""}?`,`Frees ${fb(go.reduce((a,r)=>a+r.bytes,0))}.${skip?` ${skip} locked will be skipped.`:""} This can’t be undone.`,{ok:"Delete",danger:1}))return false;
   const j=await api("/api/recs/delete","POST",{ids:go.map(r=>r.id)});n=j.deleted.length;
   if(j.skipped.length)toast(`${j.skipped.length} skipped (${[...new Set(j.skipped.map(s=>s.reason))].join(", ")})`,1)}
 }catch(e){toast(e.message,1)}
 if(n)toast(`Deleted ${n}`);ids.forEach(i=>L.sel.delete(i));loadLib();return n>0}
$("lst").onclick=e=>{const row=e.target.closest(".rr");if(!row)return;const r=byId(row.dataset.id);if(!r)return;
 if(e.target.classList.contains("pk")){e.target.checked?L.sel.add(r.id):L.sel.delete(r.id);row.classList.toggle("sel",e.target.checked);return bulk()}
 const a=e.target.closest("[data-a]");if(!a)return;
 ({play:()=>openP(r.id),ren:()=>ren(r.id,r.label),lk:()=>lockRecs([r.id],!r.locked),dl:()=>dl(r.id),del:()=>delRecs([r.id])})[a.dataset.a]()};
$("q").oninput=e=>{L.q=e.target.value;lib()};$("so").onchange=e=>{L.so=e.target.value;lib()};
$("sg").onclick=e=>{const b=e.target.closest("[data-t]");if(!b)return;L.t=b.dataset.t;$("sg").querySelectorAll("button").forEach(x=>x.setAttribute("aria-pressed",x===b));lib()};
$("cg").onclick=e=>{const b=e.target.closest("button");if(!b)return;if(b.id==="fl"){L.lk=!L.lk;b.setAttribute("aria-pressed",L.lk)}else{const c=b.dataset.c;L.c.has(c)?L.c.delete(c):L.c.add(c);b.setAttribute("aria-pressed",L.c.has(c))}lib()};
$("sel").onchange=e=>{vis().filter(r=>!r.recording).forEach(r=>e.target.checked?L.sel.add(r.id):L.sel.delete(r.id));lib()};
$("bCl").onclick=()=>{L.sel.clear();lib()};$("bLk").onclick=()=>lockRecs([...L.sel],true);$("bUn").onclick=()=>lockRecs([...L.sel],false);$("bDl").onclick=()=>delRecs([...L.sel]);

/* ---------------------------------------------------------------- player */
const SP=[-8,-4,-2,-1,.25,.5,1,2,4,8,16],cv=$("cv"),cx=cv.getContext("2d"),sc=$("sc");
SP.forEach(s=>{const o=document.createElement("option");o.value=s;o.textContent=(s<0?"◀ ":"")+Math.abs(s)+"×";$("spd").append(o)});
const P={gen:0,id:null,meta:null,t:[],m:"",start:null,starts:[],pos:0,playing:false,speed:1,cur:-1,want:0,busy:false,scrub:false,live:false,cache:new Map(),raf:0,last:0,poll:0,ps:""};
function frameAt(ms){const t=P.t;let lo=0,hi=t.length-1;if(hi<0)return 0;while(lo<hi){const mid=(lo+hi+1)>>1;if(t[mid]<=ms)lo=mid;else hi=mid-1}return lo}
const dur=()=>P.t.length?P.t[P.t.length-1]:0;
function img(i){   // LRU of decoded frames, keyed by index
 let p=P.cache.get(i);if(p){P.cache.delete(i);P.cache.set(i,p);return p}
 p=fetch(`/api/rec/${enc(P.id)}/frame/${i}`).then(r=>{if(!r.ok)throw Object.assign(new Error("frame "+r.status),{status:r.status});return r.blob()}).then(createImageBitmap);
 P.cache.set(i,p);p.catch(()=>P.cache.delete(i));
 while(P.cache.size>48){const[k,v]=P.cache.entries().next().value;P.cache.delete(k);v.then(b=>b.close(),()=>{})}
 return p}
function prefetch(){const n=P.t.length;if(n<2||!P.playing)return;
 const fps=n/(dur()/1e3||1),dir=P.speed<0?-1:1,s=Math.max(1,Math.round(Math.abs(P.speed)*fps/30));
 for(let k=1;k<=3;k++){const i=P.want+dir*s*k;if(i>=0&&i<n&&!P.cache.has(i))img(i).catch(()=>{})}}
function pump(){if(P.busy||P.want===P.cur||!P.t.length)return;const i=P.want,g=P.gen;P.busy=true;
 img(i).then(b=>{if(g!==P.gen)return;if(cv.width!==b.width||cv.height!==b.height){cv.width=b.width;cv.height=b.height}cx.drawImage(b,0,0);P.cur=i;prefetch()})
  .catch(e=>{if(g!==P.gen)return;if(e.status===404)return gone();P.cur=i})
  .finally(()=>{if(g!==P.gen)return;P.busy=false;pump()})}
function gone(){closeP();toast("That recording was saved under its final name or removed. Find it in the library.",1);loadLib()}
function seek(ms){if(!P.t.length)return;P.pos=Math.max(0,Math.min(dur(),ms));P.want=frameAt(P.pos);pump()}
const jump=s=>seek(P.pos+s*1e3);
function step(d){const n=P.t.length;if(!n)return;P.playing=false;const i=Math.max(0,Math.min(n-1,frameAt(P.pos)+d));P.pos=P.t[i];P.want=i;pump()}
function tog(){if(!P.t.length)return;P.playing=!P.playing;if(P.playing&&!P.live){if(P.speed>0&&P.pos>=dur())P.pos=0;if(P.speed<0&&P.pos<=0)P.pos=dur()}}
function nd(){const t=P.starts.map(i=>P.t[i]).find(x=>x>P.pos+50);t!=null?seek(t):toast("No later detection")}
function pd(){const a=P.starts.map(i=>P.t[i]).filter(x=>x<P.pos-1500);seek(a.length?a[a.length-1]:0)}
function setSp(s){P.speed=s;$("spd").value=String(s);$("spd").blur()}
function spd(d){const i=SP.indexOf(P.speed),j=Math.max(0,Math.min(SP.length-1,(i<0?SP.indexOf(1):i)+d));setSp(SP[j])}
function lp(ts){P.raf=requestAnimationFrame(lp);const dt=Math.min(100,ts-(P.last||ts));P.last=ts;
 if(P.playing&&!P.scrub&&P.t.length){P.pos+=dt*P.speed;
  if(P.speed>0&&P.pos>=dur()){P.pos=dur();if(!P.live)P.playing=false}   // live file: wait at the edge for new frames
  else if(P.speed<0&&P.pos<=0){P.pos=0;P.playing=false}
  P.want=frameAt(P.pos);pump()}
 ui()}
function ui(){const n=P.t.length,d=dur();
 $("cur").style.left=(d?P.pos/d*100:0)+"%";$("tm").textContent=clk(P.pos)+" / "+clk(d);$("wc").textContent=P.start?hh(P.start+P.pos/1e3):"";
 $("fr").textContent=n?`frame ${frameAt(P.pos)+1}/${n}`:"waiting for frames…";
 const k=P.playing?"pause":"play";if(P.ps!==k){P.ps=k;$("pp").innerHTML=ic(k);$("pp").setAttribute("aria-label",P.playing?"Pause":"Play")}}
function mark(){const c=$("mk"),w=c.clientWidth||600,h=c.clientHeight||28,r=devicePixelRatio||1;c.width=w*r;c.height=h*r;const g=c.getContext("2d");g.scale(r,r);
 const n=P.t.length;P.starts=[];for(let i=0;i<n;i++)if(+P.m[i]&&(i===0||!+P.m[i-1]))P.starts.push(i);
 if(n<2)return;const d=dur(),ln=h/3;
 LANES.forEach(([bit,k],li)=>{g.fillStyle=C[k];let s=-1;
  for(let i=0;i<=n;i++){const on=i<n&&(+P.m[i]&bit);if(on&&s<0)s=i;
   if(!on&&s>=0){const x0=P.t[s]/d*w,x1=P.t[Math.min(i,n-1)]/d*w;g.fillRect(x0,li*ln+1,Math.max(2,x1-x0),ln-2);s=-1}}})}
function info(){const m=P.meta||{};
 $("pT").textContent=m.label||`${day(m.start)}, ${m.start?hh(m.start):""}`;
 $("pS").textContent=[m.trigger,(m.classes||[]).join(" "),m.duration!=null?fd(m.duration):"recording…",m.w?m.w+"×"+m.h:"",m.bytes?fb(m.bytes):"",m.dropped?m.dropped+" frames dropped":"",m.recovered?"recovered after crash":""].filter(Boolean).join("  ·  ");
 $("pF").textContent=P.id+".rec";$("pLk").innerHTML=ic(m.locked?"lock":"unlock")+`<span class="tx">${m.locked?"Locked":"Lock"}</span>`;
 $("pLk").title=m.locked?"Locked: never auto-deleted. Tap to unlock":"Lock: keep this recording forever";
 $("lv").hidden=!P.live;["pRn","pLk","pAv","pDl"].forEach(i=>$(i).disabled=P.live)}
async function openP(id){
 closeP();const g=++P.gen;let d;
 try{d=await api(`/api/rec/${enc(id)}/index`)}catch(e){toast("Can’t open recording: "+e.message,1);return}
 if(g!==P.gen)return;
 Object.assign(P,{id,meta:d.meta,t:d.t,m:d.m,start:d.start,pos:0,playing:false,cur:-1,want:0,busy:false,scrub:false,cache:new Map(),last:0,ps:"",live:d.meta.state==="recording"});
 setSp(1);info();$("pl").hidden=false;mark();
 if(P.t.length){seek(P.live?Math.max(0,dur()-3e3):0);P.playing=true}
 P.raf=requestAnimationFrame(lp);if(P.live)P.poll=setInterval(poll,1500);$("pp").focus()}
async function poll(){const g=P.gen,id=P.id;
 try{const d=await api(`/api/rec/${enc(id)}/index?since=${P.t.length}`);
  if(g!==P.gen||d.from!==P.t.length)return;
  if(d.t.length){if(P.start==null)P.start=d.start;P.t.push(...d.t);P.m+=d.m;P.meta=d.meta;mark();info()}
  if(d.meta.state!=="recording"){P.live=false;clearInterval(P.poll);info()}
 }catch(e){if(g===P.gen&&e.status===404)gone()}}
function closeP(){P.gen++;cancelAnimationFrame(P.raf);clearInterval(P.poll);P.playing=false;P.busy=false;
 P.cache.forEach(p=>p.then(b=>b.close(),()=>{}));P.cache=new Map();
 if(document.fullscreenElement)document.exitFullscreen().catch(()=>{});$("pl").hidden=true}
function snap(){if(!P.t.length)return;cv.toBlob(b=>{const a=document.createElement("a");a.href=URL.createObjectURL(b);a.download=`${P.id}_${clk(P.pos).replace(/[:.]/g,"-")}.jpg`;a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1e3)},"image/jpeg",.95)}
$("pX").onclick=closeP;$("pp").onclick=tog;$("b0").onclick=()=>seek(0);$("b1").onclick=()=>seek(dur());$("bm").onclick=()=>jump(-10);$("bp").onclick=()=>jump(10);
$("bsb").onclick=()=>step(-1);$("bsf").onclick=()=>step(1);$("bpd").onclick=pd;$("bnd").onclick=nd;$("spd").onchange=e=>setSp(+e.target.value);
$("pFs").onclick=()=>{if(!$("pl").requestFullscreen)return;document.fullscreenElement?document.exitFullscreen():$("pl").requestFullscreen().catch(()=>{})};
$("pAv").onclick=()=>dl(P.id);$("pSn").onclick=snap;
$("pRn").onclick=async()=>{const n=await ren(P.id,P.meta.label);if(n){P.id=n.id;P.meta.label=n.label;info()}};
$("pLk").onclick=async()=>{try{const j=await api(`/api/rec/${enc(P.id)}/lock`,"POST",{locked:!P.meta.locked});P.meta.locked=j.locked;info();loadLib()}catch(e){toast(e.message,1)}};
$("pDl").onclick=async()=>{if(await delRecs([P.id]))closeP()};
const posAt=e=>{const r=sc.getBoundingClientRect();return Math.max(0,Math.min(1,(e.clientX-r.left)/r.width))*dur()};
sc.onpointerdown=e=>{P.scrub=true;sc.setPointerCapture(e.pointerId);seek(posAt(e))};
sc.onpointermove=e=>{const ms=posAt(e),t=$("tip"),r=sc.getBoundingClientRect();t.hidden=!P.t.length;t.style.left=Math.max(40,Math.min(r.width-40,e.clientX-r.left))+"px";
 t.textContent=clk(ms)+(P.start?" · "+hh(P.start+ms/1e3):"");if(P.scrub)seek(ms)};
sc.onpointerup=sc.onpointercancel=e=>{P.scrub=false;if(e.pointerType!=="mouse")$("tip").hidden=true};sc.onpointerleave=()=>{$("tip").hidden=true};
addEventListener("resize",()=>{if(!$("pl").hidden)mark()});
const KEYS={" ":tog,k:tog,ArrowLeft:()=>jump(-5),ArrowRight:()=>jump(5),j:()=>jump(-10),l:()=>jump(10),",":()=>step(-1),".":()=>step(1),"[":pd,"]":nd,Home:()=>seek(0),End:()=>seek(dur()),ArrowUp:()=>spd(1),ArrowDown:()=>spd(-1),f:()=>$("pFs").click(),s:snap,Escape:()=>{if(!document.fullscreenElement)closeP()}};
addEventListener("keydown",e=>{if($("pl").hidden||$("dlg").open||e.ctrlKey||e.metaKey||e.altKey||/^(INPUT|TEXTAREA|SELECT)$/.test(e.target.tagName))return;
 const f=KEYS[e.key.length===1?e.key.toLowerCase():e.key];if(f){e.preventDefault();f()}});

/* ---------------------------------------------------------------- boot */
if(!$("pl").requestFullscreen)$("pFs").hidden=true;   // iPhone Safari has no element fullscreen; the player already fills the screen
status();setTemp(null);setV(location.hash==="#recordings"?"lib":"live");loadLib();
})();
</script></body></html>
"""

if __name__ == "__main__":
    start_background()
    # use_reloader=False is mandatory: the reloader would spawn a 2nd process and a 2nd ingest thread.
    app.run(host=HOST, port=PORT, threaded=True, use_reloader=False)
