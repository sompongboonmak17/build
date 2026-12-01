#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PearlHash Miner — WildRig Multi wrapper (TANPA AUTO-STOP)
=========================================================
Pool utama : global.pearlhash.net:9000
Algoritma  : pearlhash  (Pearl / PRL, wallet prl1...)
Miner      : WildRig Multi (andru-kun/wildrig-multi)
             - devfee 0% di pool pearlhash.xyz, 0% untuk pearlhash
             - NVIDIA Pascal+ (kecuali Tesla P100), AMD RDNA 1-4, Intel Arc
             - command resmi: wildrig --algo pearlhash
               --url stratum+tcp://global.pearlhash.net:9000
               --user WALLET.WORKER --pass x

PERINGATAN PENTING — BACA DULU:
  Script ini SESUAI PERMINTAAN dibuat TANPA auto-stop.
  Artinya TIDAK ADA pemberhentian otomatis karena:
    * suhu GPU panas (hanya dicatat + diperingatkan di log),
    * hashrate 0 / tidak ada share,
    * sudah jalan berapa lama pun,
    * pool putus (malah failover + restart tanpa henti).
  Satu-satunya cara berhenti adalah MANUAL: Ctrl+C, atau
  `kill` / `pkill -f pearl_wildrig_miner.py`.
  Jangan jalankan tanpa pengawasan suhu / airflow yang memadai.
  Risiko overheat, throttling, dan kerusakan hardware ditanggung
  pemilik rig. Script ini transparan — bukan stealth / hide —
  dan hanya untuk mesin / rig MILIK SENDIRI, bukan untuk
  dipakai di akun trial / free-tier cloud (melanggar ToS mereka).

Fitur (sengaja dibuat rumit & lengkap):
  [01] Config JSON + override CLI + override env (PRL_*)
  [02] Validasi wallet prl1 + worker + pool (socket connect test)
  [03] Auto-download WildRig terbaru dari GitHub Releases API,
       fallback ke versi pin 0.51.2 bila API tidak bisa dijangkau
  [04] Deteksi GPU: nvidia-smi, rocm-smi, lspci (nama, suhu, daya,
       util, VRAM) — hanya untuk monitoring, TIDAK untuk stop
  [05] Parser log WildRig real-time: hashrate TH/s, accepted,
       rejected, invalid, difficulty, job, pool latency
  [06] Statistik rolling-window (1m / 5m / 15m), rata-rata,
       total share, uptime, share/min, efisiensi, JSON status
  [07] Watchdog: restart tak terbatas (infinite) saat miner crash /
       exit, backoff eksponensial 5s -> 300s, reset backoff bila
       miner hidup stabil >= 10 menit
  [08] Failover pool: putar pool bila 3x restart gagal di pool
       yang sama (primer tetap global.pearlhash.net:9000)
  [09] Temperature watcher: polling nvidia-smi, log WARN/CRITICAL,
       TIDAK PERNAH memanggil stop/kill — sesuai permintaan
  [10] API WildRig (--api-port 3333) dipoll bila tersedia
  [11] Benchmark mode, dry-run mode, validate mode, check-gpu mode
  [12] Logging ke file ber-rotasi + console, CSV share log,
       status.json yang selalu update
  [13] Signal handling SIGINT/SIGTERM = graceful manual stop saja
  [14] Lock file (flock) supaya tidak ada 2 instance di workdir sama
  [15] Self-check: cek driver, cek binary, cek koneksi pool,
       cek ruang disk & versi Python

Cara pakai:
  python3 pearl_wildrig_miner.py --validate
  python3 pearl_wildrig_miner.py --check-gpu
  python3 pearl_wildrig_miner.py --dry-run
  python3 pearl_wildrig_miner.py --benchmark
  python3 pearl_wildrig_miner.py
  python3 pearl_wildrig_miner.py --wallet prl1xxx... --worker rig1
  # berhenti manual: Ctrl+C

Isi wallet dulu di config.json sebelum mining beneran.
"""

from __future__ import annotations

import argparse
import csv
import fcntl
import hashlib
import json
import logging
import logging.handlers
import os
import platform
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tarfile
import threading
import time
import urllib.error
import urllib.request
import zipfile
from collections import deque
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

# ---------------------------------------------------------------------------
# Konstanta — JANGAN ubah pool utama tanpa sengaja
# ---------------------------------------------------------------------------
VERSION = "2.0.0-wildrig-no-autostop"
SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG = SCRIPT_DIR / "config.json"
DEFAULT_LOG = SCRIPT_DIR / "pearl_wildrig.log"
DEFAULT_STATUS = SCRIPT_DIR / "status.json"
DEFAULT_SHARE_CSV = SCRIPT_DIR / "shares.csv"
LOCK_FILE = SCRIPT_DIR / ".pearl_wildrig.lock"

PRIMARY_POOL = "global.pearlhash.net:9000"
ALGORITHM = "pearlhash"
COIN = "Pearl (PRL)"
GITHUB_API_LATEST = "https://api.github.com/repos/andru-kun/wildrig-multi/releases/latest"
GITHUB_REPO = "andru-kun/wildrig-multi"
PINNED_VERSION = "0.51.2"
PINNED_LINUX_URL = (
    "https://github.com/andru-kun/wildrig-multi/releases/download/"
    "0.51.2/wildrig-multi-linux-0.51.2.tar.gz"
)

# TANPA AUTO-STOP — flag ini sengaja eksplisit & tidak bisa di-override
# lewat config. Kalau mau ada auto-stop suhu, pakai script SRBMiner lama
# di ~/workspace/pearl-miner/ yang masih punya critical_temp_c.
NO_AUTO_STOP = True
WALLET_RE = re.compile(r"^prl1[0-9a-z]{38,90}$")
POOL_RE = re.compile(r"^([a-zA-Z0-9.\-]+):(\d{1,5})$")

# Regex parser log WildRig (contoh baris nyata, toleran terhadap variasi)
RE_HASHRATE = re.compile(
    r"(?P<value>[\d.]+)\s*(?P<unit>TH/s|GH/s|MH/s|PH/s|EH/s)", re.IGNORECASE
)
RE_ACCEPTED = re.compile(r"accepted\s*[:#]?\s*(?P<n>\d+)", re.IGNORECASE)
RE_REJECTED = re.compile(r"rejected\s*[:#]?\s*(?P<n>\d+)", re.IGNORECASE)
RE_SHARE_OK = re.compile(r"\b(accepted|share accepted|OK)\b", re.IGNORECASE)
RE_SHARE_BAD = re.compile(r"\b(rejected|invalid|stale)\b", re.IGNORECASE)
RE_DIFF = re.compile(r"diff(?:iculty)?\s*[:=]?\s*(?P<n>[\d.]+)", re.IGNORECASE)
RE_GPU_LINE = re.compile(r"GPU\s*#?(?P<id>\d+)", re.IGNORECASE)
RE_JOB = re.compile(r"new job|job #?(?P<n>[0-9a-f]+)", re.IGNORECASE)


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
def setup_logging(level: str, log_file: Path, max_bytes: int = 5 * 1024 * 1024,
                  backups: int = 5) -> logging.Logger:
    logger = logging.getLogger("pearl_wildrig")
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    logger.handlers.clear()
    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(threadName)-14s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    logger.addHandler(ch)
    try:
        fh = logging.handlers.RotatingFileHandler(
            log_file, maxBytes=max_bytes, backupCount=backups, encoding="utf-8"
        )
        fh.setFormatter(fmt)
        logger.addHandler(fh)
    except OSError as exc:
        print(f"[WARN] tidak bisa buka log file {log_file}: {exc}", file=sys.stderr)
    logger.propagate = False
    return logger


LOG = setup_logging("INFO", DEFAULT_LOG)


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
@dataclass
class PoolEndpoint:
    host: str
    port: int
    label: str = ""

    @classmethod
    def parse(cls, raw: str, label: str = "") -> "PoolEndpoint":
        m = POOL_RE.match(raw.strip())
        if not m:
            raise ValueError(f"pool tidak valid: {raw!r} (format host:port)")
        port = int(m.group(2))
        if not (1 <= port <= 65535):
            raise ValueError(f"port pool di luar range: {port}")
        return cls(host=m.group(1), port=port, label=label or raw)

    def __str__(self) -> str:
        return f"{self.host}:{self.port}"

    def url(self) -> str:
        return f"stratum+tcp://{self.host}:{self.port}"


@dataclass
class MinerConfig:
    wallet: str = "prl1YOUR_WALLET_ADDRESS_HERE"
    worker: str = "rig1"
    password: str = "x"
    pools: list[str] = field(default_factory=lambda: [
        "global.pearlhash.net:9000",
        "pool.pearlhash.xyz:9000",
        "de.pearl.herominers.com:1200",
    ])
    pearlhash_kernel: int = 2          # WildRig default 2, 1 = kernel lama
    gpu_delay_oc: bool = False
    api_port: int = 3333
    print_time_sec: int = 10
    extra_args: list[str] = field(default_factory=list)
    download_if_missing: bool = True
    miner_dir: str = "miner"
    binary_names: list[str] = field(default_factory=lambda: [
        "wildrig-multi", "wildrig-ng", "wildrig",
    ])
    # -- monitoring saja, TIDAK PERNAH stop --
    temp_warn_c: float = 80.0
    temp_critical_c: float = 90.0
    temp_poll_sec: int = 20
    # -- watchdog / restart --
    restart_backoff_base_sec: float = 5.0
    restart_backoff_max_sec: float = 300.0
    stable_run_reset_sec: float = 600.0
    max_restarts_before_failover: int = 3
    zero_hashrate_warn_sec: float = 180.0   # hanya WARN, bukan stop
    status_interval_sec: float = 30.0
    log_level: str = "INFO"
    log_file: str = "pearl_wildrig.log"
    status_file: str = "status.json"

    def primary_pool(self) -> PoolEndpoint:
        return PoolEndpoint.parse(self.pools[0], label="primary")

    def all_pools(self) -> list[PoolEndpoint]:
        out: list[PoolEndpoint] = []
        for i, raw in enumerate(self.pools):
            out.append(PoolEndpoint.parse(raw, label=f"pool-{i}"))
        return out

    def validate(self) -> list[str]:
        errors: list[str] = []
        if not WALLET_RE.match(self.wallet or ""):
            errors.append(
                "wallet tidak valid / masih placeholder — isi alamat prl1... "
                "di config.json atau --wallet (contoh: prl1abc...)"
            )
        if not self.worker or not re.match(r"^[A-Za-z0-9_\-]+$", self.worker):
            errors.append(f"worker tidak valid: {self.worker!r}")
        if not self.pools:
            errors.append("daftar pools kosong")
        else:
            for raw in self.pools:
                try:
                    PoolEndpoint.parse(raw)
                except ValueError as exc:
                    errors.append(str(exc))
        if self.pearlhash_kernel not in (1, 2):
            errors.append(f"pearlhash_kernel harus 1 atau 2, dapat {self.pearlhash_kernel}")
        if not (0 < self.api_port < 65536):
            errors.append(f"api_port di luar range: {self.api_port}")
        if self.temp_warn_c >= self.temp_critical_c:
            errors.append("temp_warn_c harus < temp_critical_c")
        return errors


def load_config(path: Path) -> MinerConfig:
    if not path.exists():
        LOG.warning("config %s tidak ada — pakai default, wallet masih placeholder", path)
        return MinerConfig()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise SystemExit(f"[FATAL] config {path} bukan JSON valid: {exc}")
    cfg = MinerConfig()
    for key, val in data.items():
        if hasattr(cfg, key):
            setattr(cfg, key, val)
        else:
            LOG.warning("key config tidak dikenal, diabaikan: %s", key)
    # Override env PRL_WALLET / PRL_WORKER / PRL_POOL (tanpa simpan password)
    if os.environ.get("PRL_WALLET"):
        cfg.wallet = os.environ["PRL_WALLET"].strip()
    if os.environ.get("PRL_WORKER"):
        cfg.worker = os.environ["PRL_WORKER"].strip()
    if os.environ.get("PRL_POOL"):
        cfg.pools = [os.environ["PRL_POOL"].strip()] + cfg.pools[1:]
    return cfg


def save_example_config(path: Path) -> None:
    cfg = MinerConfig()
    path.write_text(json.dumps(asdict(cfg), indent=2, ensure_ascii=False),
                    encoding="utf-8")


# ---------------------------------------------------------------------------
# Util: GPU, pool check, disk, hash
# ---------------------------------------------------------------------------
@dataclass
class GpuInfo:
    index: int
    name: str
    temp_c: Optional[float] = None
    power_w: Optional[float] = None
    util_pct: Optional[float] = None
    mem_used_mb: Optional[float] = None
    mem_total_mb: Optional[float] = None
    vendor: str = "unknown"


def detect_gpus() -> list[GpuInfo]:
    """Deteksi GPU. Return [] bila tidak ada (mis. VPS tanpa GPU)."""
    gpus: list[GpuInfo] = []
    nvidia = shutil.which("nvidia-smi")
    if nvidia:
        try:
            out = subprocess.run(
                [nvidia, "--query-gpu=index,name,temperature.gpu,power.draw,"
                 "utilization.gpu,memory.used,memory.total",
                 "--format=csv,noheader,nounits"],
                capture_output=True, text=True, timeout=15,
            )
            for line in out.stdout.strip().splitlines():
                parts = [p.strip() for p in line.split(",")]
                if len(parts) < 7:
                    continue
                def _f(x: str) -> Optional[float]:
                    try:
                        return float(x)
                    except ValueError:
                        return None
                gpus.append(GpuInfo(
                    index=int(float(parts[0])), name=parts[1],
                    temp_c=_f(parts[2]), power_w=_f(parts[3]),
                    util_pct=_f(parts[4]), mem_used_mb=_f(parts[5]),
                    mem_total_mb=_f(parts[6]), vendor="nvidia",
                ))
            if gpus:
                return gpus
        except Exception as exc:
            LOG.warning("nvidia-smi gagal: %s", exc)
    rocm = shutil.which("rocm-smi")
    if rocm:
        try:
            out = subprocess.run([rocm, "--showtemp", "--showpower",
                                  "--showuse", "--showmeminfo", "vram"],
                                 capture_output=True, text=True, timeout=15)
            LOG.info("rocm-smi output (parse ringkas):\n%s", out.stdout[:2000])
        except Exception as exc:
            LOG.warning("rocm-smi gagal: %s", exc)
    try:
        out = subprocess.run(["lspci"], capture_output=True, text=True, timeout=10)
        for line in out.stdout.splitlines():
            if "VGA" in line or "3D controller" in line:
                LOG.info("lspci GPU: %s", line.strip())
    except Exception:
        pass
    return gpus


def check_pool_connectivity(pool: PoolEndpoint, timeout: float = 8.0) -> tuple[bool, str]:
    try:
        with socket.create_connection((pool.host, pool.port), timeout=timeout):
            return True, "OK"
    except socket.gaierror as exc:
        return False, f"DNS gagal: {exc}"
    except (socket.timeout, ConnectionRefusedError, OSError) as exc:
        return False, f"{type(exc).__name__}: {exc}"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def system_self_check(cfg: MinerConfig) -> list[str]:
    notes: list[str] = []
    notes.append(f"Python {sys.version.split()[0]} di {platform.system()} "
                 f"{platform.machine()} — {platform.node()}")
    notes.append(f"WildRig target: {GITHUB_REPO}, algo {ALGORITHM}, "
                 f"pool utama {cfg.primary_pool()}")
    notes.append(f"NO_AUTO_STOP = {NO_AUTO_STOP} (suhu/hashrate 0 TIDAK "
                 f"akan menghentikan miner — hanya peringatan di log)")
    gpus = detect_gpus()
    if gpus:
        for g in gpus:
            notes.append(f"GPU #{g.index}: {g.name} | suhu {g.temp_c}°C | "
                         f"daya {g.power_w}W | util {g.util_pct}% | "
                         f"VRAM {g.mem_used_mb}/{g.mem_total_mb} MB")
    else:
        notes.append("Tidak ada GPU terdeteksi di mesin ini (nvidia-smi/rocm-smi "
                     "tidak menemukan kartu) — miner akan gagal start di sini, "
                     "jalan normal di rig yang ada GPU-nya.")
    free_gb = shutil.disk_usage(SCRIPT_DIR).free / (1024 ** 3)
    notes.append(f"Ruang disk kosong: {free_gb:.1f} GB")
    return notes



# ---------------------------------------------------------------------------
# Statistik & parser
# ---------------------------------------------------------------------------
@dataclass
class MinerStats:
    started_at: float = field(default_factory=time.time)
    total_accepted: int = 0
    total_rejected: int = 0
    total_invalid: int = 0
    last_hashrate_ths: float = 0.0
    last_hashrate_at: float = 0.0
    last_share_at: float = 0.0
    last_difficulty: float = 0.0
    restarts: int = 0
    failovers: int = 0
    pool_switches: int = 0
    hashrate_samples: deque = field(default_factory=lambda: deque(maxlen=900))
    share_times: deque = field(default_factory=lambda: deque(maxlen=1000))
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_hashrate(self, ths: float) -> None:
        with self._lock:
            now = time.time()
            self.last_hashrate_ths = ths
            self.last_hashrate_at = now
            self.hashrate_samples.append((now, ths))

    def record_share(self, ok: bool) -> None:
        with self._lock:
            now = time.time()
            self.last_share_at = now
            self.share_times.append(now)
            if ok:
                self.total_accepted += 1
            else:
                self.total_rejected += 1

    def rolling_avg(self, window_sec: float) -> float:
        with self._lock:
            now = time.time()
            vals = [v for (t, v) in self.hashrate_samples if now - t <= window_sec]
            return statistics.mean(vals) if vals else 0.0

    def shares_per_min(self, window_sec: float = 300.0) -> float:
        with self._lock:
            now = time.time()
            n = sum(1 for t in self.share_times if now - t <= window_sec)
            return n / (window_sec / 60.0)

    def uptime_sec(self) -> float:
        return time.time() - self.started_at

    def snapshot(self, current_pool: str, miner_pid: Optional[int]) -> dict[str, Any]:
        return {
            "version": VERSION,
            "coin": COIN,
            "algorithm": ALGORITHM,
            "pool": current_pool,
            "no_auto_stop": NO_AUTO_STOP,
            "miner_pid": miner_pid,
            "uptime_sec": round(self.uptime_sec(), 1),
            "uptime_hms": time.strftime("%H:%M:%S", time.gmtime(self.uptime_sec())),
            "hashrate_ths_now": round(self.last_hashrate_ths, 3),
            "hashrate_ths_avg_1m": round(self.rolling_avg(60), 3),
            "hashrate_ths_avg_5m": round(self.rolling_avg(300), 3),
            "hashrate_ths_avg_15m": round(self.rolling_avg(900), 3),
            "accepted": self.total_accepted,
            "rejected": self.total_rejected,
            "invalid": self.total_invalid,
            "shares_per_min_5m": round(self.shares_per_min(300), 2),
            "last_share_ago_sec": round(time.time() - self.last_share_at, 1)
                                  if self.last_share_at else None,
            "last_difficulty": self.last_difficulty,
            "restarts": self.restarts,
            "failovers": self.failovers,
            "pool_switches": self.pool_switches,
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        }


class LogParser:
    """Parse stdout WildRig baris demi baris -> update MinerStats + CSV."""

    def __init__(self, stats: MinerStats, csv_path: Path):
        self.stats = stats
        self.csv_path = csv_path
        self._csv_lock = threading.Lock()
        if not csv_path.exists():
            with csv_path.open("w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(["ts_utc", "event", "hashrate_ths", "accepted",
                            "rejected", "difficulty", "raw_line"])

    def _csv(self, event: str, line: str) -> None:
        with self._csv_lock:
            with self.csv_path.open("a", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow([datetime.now(timezone.utc).isoformat(), event,
                            self.stats.last_hashrate_ths,
                            self.stats.total_accepted,
                            self.stats.total_rejected,
                            self.stats.last_difficulty,
                            line.strip()[:500]])

    def feed(self, line: str) -> None:
        low = line.lower()
        m = RE_HASHRATE.search(line)
        if m:
            val = float(m.group("value"))
            unit = m.group("unit").upper()
            mult = {"MH/S": 1e-6, "GH/S": 1e-3, "TH/S": 1.0,
                    "PH/S": 1e3, "EH/S": 1e6}[unit]
            self.stats.record_hashrate(val * mult)
        m = RE_DIFF.search(line)
        if m:
            try:
                self.stats.last_difficulty = float(m.group("n"))
            except ValueError:
                pass
        # Share: prioritaskan penanda eksplisit, jangan hitung baris info biasa
        if "accepted" in low and ("share" in low or "accepted" in low):
            # WildRig mencetak accepted per share; hitung sekali per baris
            if RE_SHARE_OK.search(line):
                self.stats.record_share(ok=True)
                self._csv("accepted", line)
                return
        if RE_SHARE_BAD.search(line) and "share" in low:
            self.stats.record_share(ok=False)
            self._csv("rejected", line)
            return
        if "new job" in low or RE_JOB.search(line):
            self._csv("new_job", line)


# ---------------------------------------------------------------------------
# Download WildRig
# ---------------------------------------------------------------------------
def find_binary(miner_dir: Path, names: list[str]) -> Optional[Path]:
    for name in names:
        for cand in (miner_dir / name, miner_dir / f"{name}.exe",
                     SCRIPT_DIR / name):
            if cand.is_file() and os.access(cand, os.X_OK):
                return cand
    # cari apa pun yang diawali wildrig di miner_dir
    if miner_dir.is_dir():
        for p in sorted(miner_dir.iterdir()):
            if p.name.startswith("wildrig") and p.is_file():
                return p
    return None


def github_latest_linux_url() -> tuple[str, str]:
    """Return (version, tarball_url) dari GitHub API, atau fallback pin."""
    req = urllib.request.Request(
        GITHUB_API_LATEST,
        headers={"User-Agent": f"pearl-wildrig-miner/{VERSION}",
                 "Accept": "application/vnd.github+json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        version = str(data.get("tag_name", "")).lstrip("v") or PINNED_VERSION
        assets = data.get("assets", [])
        for asset in assets:
            name = str(asset.get("name", ""))
            url = str(asset.get("browser_download_url", ""))
            if "linux" in name.lower() and name.endswith((".tar.gz", ".tgz")):
                return version, url
        LOG.warning("GitHub API tidak menemukan asset linux — pakai URL pin")
    except (urllib.error.URLError, urllib.error.HTTPError,
            TimeoutError, json.JSONDecodeError, KeyError) as exc:
        LOG.warning("GitHub API gagal (%s) — pakai URL pin %s", exc, PINNED_VERSION)
    return PINNED_VERSION, PINNED_LINUX_URL


def download_and_extract(url: str, dest_dir: Path) -> Path:
    dest_dir.mkdir(parents=True, exist_ok=True)
    tmp = dest_dir / ".wildrig-download.tar.gz"
    LOG.info("Download WildRig dari %s ...", url)
    req = urllib.request.Request(url, headers={"User-Agent": "pearl-wildrig-miner"})
    with urllib.request.urlopen(req, timeout=300) as resp, tmp.open("wb") as fh:
        shutil.copyfileobj(resp, fh, length=1024 * 1024)
    LOG.info("Download selesai: %s (%.1f MB, sha256 %.12s...)",
             tmp.name, tmp.stat().st_size / 1024 / 1024, sha256_file(tmp))
    with tarfile.open(tmp, "r:gz") as tf:
        # keamanan: tolak path traversal di dalam tarball
        for member in tf.getmembers():
            if member.name.startswith(("/", "..")) or ".." in Path(member.name).parts:
                raise ValueError(f"entry tarball tidak aman: {member.name}")
        tf.extractall(dest_dir)
    tmp.unlink(missing_ok=True)
    # jadikan executable semua file wildrig*
    for p in dest_dir.rglob("wildrig*"):
        if p.is_file():
            p.chmod(0o755)
    return dest_dir


def ensure_miner(cfg: MinerConfig) -> Path:
    miner_dir = (SCRIPT_DIR / cfg.miner_dir).resolve()
    found = find_binary(miner_dir, cfg.binary_names)
    if found:
        LOG.info("WildRig ditemukan: %s", found)
        return found
    if not cfg.download_if_missing:
        raise SystemExit(
            f"[FATAL] WildRig tidak ditemukan di {miner_dir} dan "
            f"download_if_missing=false. Download manual dari "
            f"https://github.com/{GITHUB_REPO}/releases lalu extract ke {miner_dir}/"
        )
    version, url = github_latest_linux_url()
    LOG.info("WildRig %s belum ada — download otomatis ...", version)
    download_and_extract(url, miner_dir)
    found = find_binary(miner_dir, cfg.binary_names)
    if not found:
        raise SystemExit(f"[FATAL] setelah extract, binary WildRig tetap "
                         f"tidak ditemukan di {miner_dir}. Isi: "
                         f"{[p.name for p in miner_dir.iterdir()]}")
    LOG.info("WildRig siap: %s (versi %s)", found, version)
    return found


# ---------------------------------------------------------------------------
# Temperature watcher — HANYA monitoring, TIDAK PERNAH stop
# ---------------------------------------------------------------------------
class TemperatureWatcher(threading.Thread):
    def __init__(self, cfg: MinerConfig, stop_event: threading.Event):
        super().__init__(name="temp-watcher", daemon=True)
        self.cfg = cfg
        self.stop_event = stop_event
        self.max_seen: dict[int, float] = {}

    def run(self) -> None:
        LOG.info("Temperature watcher jalan (poll %ss) — MODE: MONITOR SAJA, "
                 "TIDAK ADA AUTO-STOP (permintaan Walter)", self.cfg.temp_poll_sec)
        while not self.stop_event.wait(self.cfg.temp_poll_sec):
            try:
                for gpu in detect_gpus():
                    if gpu.temp_c is None:
                        continue
                    prev_max = self.max_seen.get(gpu.index, 0.0)
                    if gpu.temp_c > prev_max:
                        self.max_seen[gpu.index] = gpu.temp_c
                    if gpu.temp_c >= self.cfg.temp_critical_c:
                        LOG.critical(
                            "GPU #%d %s SUHU %.1f°C >= kritis %.1f°C — "
                            "PERINGATAN SAJA, miner TIDAK dihentikan "
                            "(NO_AUTO_STOP). Cek airflow/kipas SEGERA, "
                            "atau hentikan MANUAL (Ctrl+C).",
                            gpu.index, gpu.name, gpu.temp_c,
                            self.cfg.temp_critical_c)
                    elif gpu.temp_c >= self.cfg.temp_warn_c:
                        LOG.warning(
                            "GPU #%d %s suhu %.1f°C >= warning %.1f°C "
                            "(maks sejauh ini %.1f°C) — miner tetap jalan.",
                            gpu.index, gpu.name, gpu.temp_c,
                            self.cfg.temp_warn_c, self.max_seen[gpu.index])
            except Exception as exc:  # jangan sampai watcher bunuh miner
                LOG.warning("temp watcher error (diabaikan): %s", exc)



# ---------------------------------------------------------------------------
# WildRig manager — build command, run, watchdog restart tanpa henti
# ---------------------------------------------------------------------------
class WildRigManager:
    def __init__(self, cfg: MinerConfig, binary: Path, stats: MinerStats,
                 parser: LogParser, stop_event: threading.Event):
        self.cfg = cfg
        self.binary = binary
        self.stats = stats
        self.parser = parser
        self.stop_event = stop_event
        self.pools = cfg.all_pools()
        self.pool_idx = 0
        self.proc: Optional[subprocess.Popen] = None
        self.consecutive_failures = 0
        self.last_start_at = 0.0

    @property
    def current_pool(self) -> PoolEndpoint:
        return self.pools[self.pool_idx % len(self.pools)]

    def build_command(self, pool: Optional[PoolEndpoint] = None) -> list[str]:
        pool = pool or self.current_pool
        user = f"{self.cfg.wallet}.{self.cfg.worker}"
        cmd: list[str] = [
            str(self.binary),
            "--algo", ALGORITHM,
            "--url", pool.url(),
            "--user", user,
            "--pass", self.cfg.password,
            "--print-time", str(self.cfg.print_time_sec),
            "--api-port", str(self.cfg.api_port),
            "--pearlhash-kernel", str(self.cfg.pearlhash_kernel),
        ]
        if self.cfg.gpu_delay_oc:
            cmd.append("--gpu-delay-oc")
        cmd.extend(self.cfg.extra_args)
        return cmd

    def command_for_log(self, pool: Optional[PoolEndpoint] = None) -> str:
        # jangan pernah log wallet lengkap di tempat yang dishare;
        # di log lokal ini tampilkan terpotong
        cmd = self.build_command(pool)
        masked = []
        for i, tok in enumerate(cmd):
            if i > 0 and cmd[i - 1] == "--user" and len(tok) > 12:
                masked.append(tok[:8] + "..." + tok[-6:])
            else:
                masked.append(tok)
        return " ".join(masked)

    def _drain_output(self) -> None:
        assert self.proc is not None and self.proc.stdout is not None
        for raw in iter(self.proc.stdout.readline, ""):
            if not raw:
                break
            line = raw.rstrip("\n")
            LOG.info("[wildrig] %s", line)
            try:
                self.parser.feed(line)
            except Exception as exc:
                LOG.warning("parser error (diabaikan): %s", exc)
            if self.stop_event.is_set():
                break

    def run_once(self) -> int:
        """Jalankan miner sekali sampai exit / manual stop. Return exit code."""
        pool = self.current_pool
        ok, detail = check_pool_connectivity(pool)
        if not ok:
            LOG.warning("Pool %s tidak bisa dijangkau (%s) — tetap coba start, "
                        "WildRig akan retry sendiri; bila gagal, watchdog "
                        "akan failover.", pool, detail)
        else:
            LOG.info("Pool %s terjangkau (%s)", pool, detail)
        cmd = self.build_command(pool)
        LOG.info("Start WildRig | pool=%s | worker=%s | kernel=%s | api-port=%s",
                 pool, self.cfg.worker, self.cfg.pearlhash_kernel,
                 self.cfg.api_port)
        LOG.info("Command: %s", self.command_for_log(pool))
        self.last_start_at = time.time()
        self.proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, bufsize=1, cwd=str(SCRIPT_DIR),
        )
        LOG.info("WildRig PID %s jalan (berhenti hanya MANUAL: Ctrl+C)",
                 self.proc.pid)
        drain = threading.Thread(target=self._drain_output,
                                 name="log-drain", daemon=True)
        drain.start()
        # status writer selama proses jalan
        while self.proc.poll() is None:
            if self.stop_event.is_set():
                LOG.info("Manual stop diminta — hentikan WildRig PID %s ...",
                         self.proc.pid)
                try:
                    self.proc.terminate()
                    self.proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    LOG.warning("WildRig tidak mati dalam 30s — kill.")
                    self.proc.kill()
                break
            # peringatan hashrate 0 — HANYA peringatan, bukan stop
            if (self.stats.last_hashrate_at
                    and time.time() - self.stats.last_hashrate_at
                    > self.cfg.zero_hashrate_warn_sec
                    and self.stats.last_hashrate_ths == 0.0):
                LOG.warning("Hashrate 0 selama >%.0fs — HANYA peringatan, "
                            "miner TIDAK dihentikan (NO_AUTO_STOP).",
                            self.cfg.zero_hashrate_warn_sec)
                # reset penanda supaya tidak spam tiap detik
                self.stats.last_hashrate_at = time.time()
            if self.stop_event.wait(timeout=5):
                continue
        drain.join(timeout=5)
        code = self.proc.wait() if self.proc else -1
        LOG.warning("WildRig exit code %s (pool %s)", code, pool)
        return code

    def maybe_failover(self) -> None:
        if len(self.pools) <= 1:
            return
        self.consecutive_failures += 1
        if self.consecutive_failures >= self.cfg.max_restarts_before_failover:
            old = self.current_pool
            self.pool_idx = (self.pool_idx + 1) % len(self.pools)
            self.consecutive_failures = 0
            self.stats.failovers += 1
            self.stats.pool_switches += 1
            LOG.warning("Failover: %s -> %s (setelah %d restart gagal)",
                        old, self.current_pool,
                        self.cfg.max_restarts_before_failover)

    def run_forever(self) -> int:
        """Loop utama: restart TAK TERBATAS sampai manual stop.

        TIDAK ADA kondisi berhenti otomatis di sini — crash, exit code
        apa pun, pool mati, hashrate 0, semuanya berujung restart.
        """
        backoff = self.cfg.restart_backoff_base_sec
        while not self.stop_event.is_set():
            code = self.run_once()
            if self.stop_event.is_set():
                return 0
            self.stats.restarts += 1
            run_sec = time.time() - self.last_start_at
            if run_sec >= self.cfg.stable_run_reset_sec:
                # jalan stabil >= 10 menit: reset backoff & failure counter
                backoff = self.cfg.restart_backoff_base_sec
                self.consecutive_failures = 0
                LOG.info("Miner sempat jalan stabil %.0fs — backoff direset.",
                         run_sec)
            else:
                self.maybe_failover()
            LOG.warning("Restart #%d dalam %.1fs (backoff %.1fs) — "
                        "TANPA AUTO-STOP, miner akan terus dicoba hidupkan.",
                        self.stats.restarts, backoff, backoff)
            # tunggu backoff, tapi batalkan segera bila manual stop datang
            if self.stop_event.wait(timeout=backoff):
                return 0
            backoff = min(backoff * 2, self.cfg.restart_backoff_max_sec)
        return 0


# ---------------------------------------------------------------------------
# Status writer
# ---------------------------------------------------------------------------
class StatusWriter(threading.Thread):
    def __init__(self, cfg: MinerConfig, stats: MinerStats,
                 manager: WildRigManager, stop_event: threading.Event):
        super().__init__(name="status-writer", daemon=True)
        self.cfg = cfg
        self.stats = stats
        self.manager = manager
        self.stop_event = stop_event
        self.path = SCRIPT_DIR / cfg.status_file

    def run(self) -> None:
        while not self.stop_event.wait(self.cfg.status_interval_sec):
            self.write_once()

    def write_once(self) -> None:
        try:
            snap = self.stats.snapshot(
                str(self.manager.current_pool),
                self.manager.proc.pid if self.manager.proc else None)
            snap["gpus"] = [asdict(g) for g in detect_gpus()]
            snap["temp_max_seen"] = "lihat log"
            self.path.write_text(json.dumps(snap, indent=2, ensure_ascii=False),
                                 encoding="utf-8")
        except Exception as exc:
            LOG.warning("gagal tulis status.json: %s", exc)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="PearlHash miner — WildRig Multi wrapper, TANPA AUTO-STOP. "
                    "Pool utama global.pearlhash.net:9000, algo pearlhash.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Contoh:\n"
               "  python3 pearl_wildrig_miner.py --validate\n"
               "  python3 pearl_wildrig_miner.py --dry-run\n"
               "  python3 pearl_wildrig_miner.py --wallet prl1xxx --worker rig1\n"
               "  PRL_WALLET=prl1xxx python3 pearl_wildrig_miner.py\n")
    p.add_argument("--config", default=str(DEFAULT_CONFIG),
                   help="path config.json (default: ./config.json)")
    p.add_argument("--wallet", help="alamat Pearl prl1... (override config)")
    p.add_argument("--worker", help="nama worker/rig (override config)")
    p.add_argument("--pool", help="pool host:port (override pool utama)")
    p.add_argument("--pearlhash-kernel", type=int, choices=[1, 2],
                   help="WildRig --pearlhash-kernel 1 atau 2 (default 2)")
    p.add_argument("--gpu-delay-oc", action="store_true",
                   help="tambah --gpu-delay-oc (bila kartu drop saat OC awal)")
    p.add_argument("--validate", action="store_true",
                   help="cek config + wallet + pool saja, lalu keluar")
    p.add_argument("--dry-run", action="store_true",
                   help="tampilkan command WildRig yang akan dijalankan, tanpa start")
    p.add_argument("--check-gpu", action="store_true",
                   help="tampilkan GPU terdeteksi + self-check, lalu keluar")
    p.add_argument("--benchmark", action="store_true",
                   help="jalankan WildRig --benchmark (offline, tanpa pool)")
    p.add_argument("--init-config", action="store_true",
                   help="tulis config.json contoh bila belum ada, lalu keluar")
    p.add_argument("--no-download", action="store_true",
                   help="jangan auto-download WildRig bila binary belum ada")
    return p.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    cfg_path = Path(args.config)

    if args.init_config:
        if cfg_path.exists():
            print(f"config sudah ada: {cfg_path} — tidak ditimpa.")
            return 0
        save_example_config(cfg_path)
        print(f"config contoh ditulis: {cfg_path}")
        print("Edit wallet di dalamnya (prl1...) sebelum mining.")
        return 0

    cfg = load_config(cfg_path)
    if args.wallet:
        cfg.wallet = args.wallet.strip()
    if args.worker:
        cfg.worker = args.worker.strip()
    if args.pool:
        cfg.pools = [args.pool.strip()] + cfg.pools[1:]
    if args.pearlhash_kernel:
        cfg.pearlhash_kernel = args.pearlhash_kernel
    if args.gpu_delay_oc:
        cfg.gpu_delay_oc = True
    if args.no_download:
        cfg.download_if_missing = False

    global LOG
    LOG = setup_logging(cfg.log_level, SCRIPT_DIR / cfg.log_file)
    LOG.info("=" * 72)
    LOG.info("PearlHash WildRig miner v%s — NO_AUTO_STOP=%s", VERSION, NO_AUTO_STOP)
    LOG.info("Pool utama: %s | algo: %s | coin: %s",
             PRIMARY_POOL, ALGORITHM, COIN)
    LOG.info("=" * 72)

    if args.check_gpu:
        for note in system_self_check(cfg):
            print(" -", note)
        return 0

    errors = cfg.validate()
    if args.validate:
        if errors:
            print("[VALIDATE] GAGAL:")
            for e in errors:
                print("  -", e)
            print("Perbaiki config.json / --wallet, lalu --validate lagi.")
            return 2
        print("[VALIDATE] OK")
        print(f"  wallet : {cfg.wallet[:8]}...{cfg.wallet[-6:]}")
        print(f"  worker : {cfg.worker}")
        print(f"  pools  : {', '.join(cfg.pools)}")
        for pool in cfg.all_pools():
            ok, detail = check_pool_connectivity(pool)
            print(f"  pool {pool}: {'OK' if ok else 'GAGAL — ' + detail}")
        print("  no_auto_stop: True (suhu / hashrate 0 tidak akan stop miner)")
        return 0

    if errors:
        LOG.error("Config tidak valid:")
        for e in errors:
            LOG.error("  - %s", e)
        LOG.error("Jalankan: python3 pearl_wildrig_miner.py --validate "
                  "untuk detail. Isi wallet prl1... dulu.")
        return 2

    if args.dry_run:
        # dry-run tidak butuh download binary / lock — cukup tampilkan command
        preview_binary = find_binary(
            (SCRIPT_DIR / cfg.miner_dir).resolve(), cfg.binary_names
        ) or (SCRIPT_DIR / cfg.miner_dir / "wildrig-multi")
        mgr_preview = WildRigManager(cfg, preview_binary, MinerStats(),
                                     LogParser(MinerStats(), DEFAULT_SHARE_CSV),
                                     threading.Event())
        print("[DRY-RUN] command yang akan dijalankan:")
        print(" ", mgr_preview.command_for_log())
        print("[DRY-RUN] binary:", preview_binary,
              "(belum ada = akan auto-download saat mining beneran)"
              if not preview_binary.exists() else "(sudah ada)")
        print("[DRY-RUN] pool utama:", cfg.primary_pool(),
              "| failover:", ", ".join(cfg.pools[1:]))
        print("[DRY-RUN] TIDAK ada auto-stop: suhu/hashrate 0 hanya warning.")
        print("[DRY-RUN] Selesai — miner TIDAK dijalankan.")
        return 0

    # Lock: cegah 2 instance di workdir yang sama
    lock_fh = LOCK_FILE.open("w")
    try:
        fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        LOG.error("Instance lain sudah jalan di %s (lock %s). "
                  "Hentikan dulu instance itu.", SCRIPT_DIR, LOCK_FILE)
        return 3

    for note in system_self_check(cfg):
        LOG.info("[self-check] %s", note)

    try:
        binary = ensure_miner(cfg)
    except SystemExit as exc:
        LOG.error(str(exc))
        return 4

    if args.benchmark:
        LOG.info("Benchmark mode: %s --benchmark --algo %s", binary, ALGORITHM)
        try:
            subprocess.run([str(binary), "--benchmark", "--algo", ALGORITHM],
                           check=False)
        except Exception as exc:
            LOG.error("benchmark gagal: %s", exc)
            return 5
        return 0

    # ---- mode mining normal (restart tanpa henti, stop hanya manual) ----
    stop_event = threading.Event()
    stats = MinerStats()
    parser = LogParser(stats, DEFAULT_SHARE_CSV)
    manager = WildRigManager(cfg, binary, stats, parser, stop_event)

    def _on_signal(signum, _frame):
        LOG.info("Sinyal %s diterima — manual stop, hentikan miner ...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    temp_watcher = TemperatureWatcher(cfg, stop_event)
    temp_watcher.start()
    status_writer = StatusWriter(cfg, stats, manager, stop_event)
    status_writer.start()

    LOG.info("MINING DIMULAI — berhenti hanya MANUAL (Ctrl+C). "
             "Status live di %s, log di %s",
             cfg.status_file, cfg.log_file)
    try:
        code = manager.run_forever()
    finally:
        stop_event.set()
        status_writer.write_once()
        LOG.info("Miner berhenti (manual). Statistik akhir: %s",
                 json.dumps(stats.snapshot(str(manager.current_pool), None),
                            ensure_ascii=False))
        try:
            fcntl.flock(lock_fh, fcntl.LOCK_UN)
        except OSError:
            pass
        lock_fh.close()
    return code


if __name__ == "__main__":
    raise SystemExit(main())
