#!/usr/bin/env python3
"""
Aero-Orbital Global Weather & Doppler Globe Workbench v6.1
-----------------------------------------------------------
Single-file PyQt6 engine featuring:
  - True spherical Web Mercator texture mapping onto an interactive 3D
    orthographic Earth globe (drag to swivel, scroll to zoom)
  - Live RainViewer Doppler radar mosaic wrapped directly onto the sphere
    surface (with opacity slider & on/off toggle)
  - 24 global cities fetched via a single batched Open-Meteo multi-location
    API call and plotted on the globe with temps, WMO conditions, wind barbs,
    and active precipitation rings
  - Three selectable Earth views:
      * Regular View : Vector/shader globe + solar terminator + neon theme
      * NASA View    : NASA GIBS Blue Marble (day) + VIIRS City Lights (night)
      * Google View  : Google Map Tiles API v1 (Hybrid Satellite / Roadmap)
                       when API key is provided, else cached OSM z=2 fallback
  - Vectorized SciPy/NumPy SOS zero-phase filter bank, Welch PSD, 12x12 Hilbert
    PLV matrix, coherence, Shannon entropy, and 1D Kalman state estimator
  - Skyfield / optional JPL DE421 + MOON_ME_DE421 PCK libration support
  - Thread-safe SQLite3 WAL, CSV, rotating JSONL, and CRC32-verified .mccos
  - Google GenAI SDK v3 Interactions API streaming ~350-word technical briefings
    (plus Pydantic JSON schema toggle and ~350-word offline heuristic fallback)

Run:
  export GEMINI_API_KEY="your-gemini-key"        # optional
  export GOOGLE_MAPS_API_KEY="your-gmaps-key"    # optional (for official Google tiles)
  python3 main.py

Verify a saved .mccos file from CLI:
  python3 main.py --verify telemetry_out/stream.mccos
"""

from __future__ import annotations

import argparse
import collections
from concurrent.futures import ThreadPoolExecutor
import csv
from dataclasses import dataclass, field
import datetime as dt
from enum import Enum
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
from pathlib import Path
import sqlite3
import struct
import sys
import threading
import time
from typing import Any
import urllib.error
import urllib.request
import zlib

import numpy as np
from scipy import signal

from PyQt6.QtCore import QPointF, QRectF, Qt, QThread, pyqtSignal
from PyQt6.QtGui import (
    QBrush,
    QColor,
    QFont,
    QImage,
    QMouseEvent,
    QPainter,
    QPen,
    QPolygonF,
    QTextCursor,
    QWheelEvent,
)
from PyQt6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QCheckBox,
    QComboBox,
    QDoubleSpinBox,
    QGroupBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMessageBox,
    QPushButton,
    QSlider,
    QSplitter,
    QStatusBar,
    QTabWidget,
    QTableWidget,
    QTableWidgetItem,
    QTextEdit,
    QVBoxLayout,
    QWidget,
)

# ---------------------------------------------------------------------------
# Optional third-party integrations
# ---------------------------------------------------------------------------
try:
    from skyfield.api import Loader as SkyfieldLoader
    from skyfield.api import PlanetaryConstants, wgs84

    HAS_SKYFIELD = True
except ImportError:
    SkyfieldLoader = None  # type: ignore[assignment]
    PlanetaryConstants = None  # type: ignore[assignment]
    wgs84 = None  # type: ignore[assignment]
    HAS_SKYFIELD = False

try:
    import mne

    HAS_MNE = True
except ImportError:
    mne = None  # type: ignore[assignment]
    HAS_MNE = False

try:
    from google import genai as google_genai

    HAS_GENAI = True
except ImportError:
    google_genai = None  # type: ignore[assignment]
    HAS_GENAI = False

try:
    from pydantic import BaseModel, Field

    HAS_PYDANTIC = True
except ImportError:
    BaseModel = object  # type: ignore[misc,assignment]
    Field = None  # type: ignore[assignment]
    HAS_PYDANTIC = False

_TRAPEZOID = getattr(np, "trapezoid", None) or getattr(np, "trapz")

APP_DIR = Path(__file__).resolve().parent
DATA_DIR = APP_DIR / "telemetry_out"
TILE_CACHE_DIR = DATA_DIR / "tile_cache"
KERNEL_DIR = APP_DIR / "kernels"

USER_AGENT_APP = "AeroOrbitalWorkbench/6.1 (personal desktop weather viewer)"
MAX_MERC_RAD = math.radians(85.05112878)

# Default observer: Vancouver, BC
DEFAULT_OBS_LAT = 49.2827
DEFAULT_OBS_LON = -123.1207
DEFAULT_OBS_ELEV_M = 12.0

# Binary .mccos v2 frame specification (70 bytes per frame)
MCCOS_MAGIC = b"MCOS"
MCCOS_VERSION = 2
MCCOS_PAYLOAD_FMT = "<4sBBId12f"  # 66 bytes
MCCOS_FRAME_FMT = "<4sBBId12fI"   # 70 bytes (with trailing uint32 CRC32)
MCCOS_FRAME_SIZE = struct.calcsize(MCCOS_FRAME_FMT)

GEMINI_MODELS = [
    "gemini-4-hydrogen",
    "gemini-4-neon",
    "gemini-4-carbon",
    "gemini-3.8-flash",
    "gemini-3.5-flash-lite",
]

BANDPASS_PRESETS: dict[str, tuple[float, float]] = {
    "Wideband (0.5-45 Hz)": (0.5, 45.0),
    "Low Slow-Wave (0.5-4 Hz)": (0.5, 4.0),
    "Theta-Alpha (4-13 Hz)": (4.0, 13.0),
    "Alpha Focus (8-13 Hz)": (8.0, 13.0),
    "Beta Active (13-30 Hz)": (13.0, 30.0),
    "Gamma High (30-45 Hz)": (30.0, 45.0),
}

# 24 global cities; first 12 also serve as harmonic DSP nodes
WORLD_CITIES: list[tuple[str, str, float, float]] = [
    ("YVR", "Vancouver", 49.2827, -123.1207),
    ("ANC", "Anchorage", 61.2181, -149.9003),
    ("LAX", "Los Angeles", 34.0522, -118.2437),
    ("HNL", "Honolulu", 21.3069, -157.8583),
    ("YYZ", "Toronto", 43.6532, -79.3832),
    ("GRU", "Sao Paulo", -23.5505, -46.6333),
    ("LON", "London", 51.5072, -0.1276),
    ("REK", "Reykjavik", 64.1466, -21.9426),
    ("CAI", "Cairo", 30.0444, 31.2357),
    ("NRT", "Tokyo", 35.6762, 139.6503),
    ("SIN", "Singapore", 1.3521, 103.8198),
    ("SYD", "Sydney", -33.8688, 151.2093),
    ("NYC", "New York", 40.7128, -74.0060),
    ("MIA", "Miami", 25.7617, -80.1918),
    ("MEX", "Mexico City", 19.4326, -99.1332),
    ("EZE", "Buenos Aires", -34.6037, -58.3816),
    ("PAR", "Paris", 48.8566, 2.3522),
    ("BER", "Berlin", 52.5200, 13.4050),
    ("DXB", "Dubai", 25.2048, 55.2708),
    ("BOM", "Mumbai", 19.0760, 72.8777),
    ("PEK", "Beijing", 39.9042, 116.4074),
    ("ICN", "Seoul", 37.5665, 126.9780),
    ("JNB", "Johannesburg", -26.2041, 28.0473),
    ("AKL", "Auckland", -36.8509, 174.7645),
]
NODES_META = [(f"N{i+1:02d}_{code}", lat, lon) for i, (code, _, lat, lon) in enumerate(WORLD_CITIES[:12])]

# Simplified continental coastline outlines (lat, lon)
CONTINENTS: list[list[tuple[float, float]]] = [
    [(70, -162), (71, -140), (68, -115), (63, -95), (58, -80), (60, -64),
     (47, -53), (42, -70), (35, -75), (25, -80), (29, -85), (29, -95),
     (21, -97), (21, -87), (15, -84), (9, -79), (14, -92), (19, -104),
     (24, -110), (32, -117), (40, -124), (49, -124), (58, -135), (60, -151),
     (56, -162), (63, -166), (70, -162)],
    [(60, -45), (66, -34), (75, -20), (82, -28), (81, -55), (72, -57), (60, -45)],
    [(11, -74), (10, -62), (5, -52), (-5, -35), (-15, -39), (-23, -43),
     (-34, -53), (-42, -64), (-54, -67), (-55, -72), (-40, -73), (-20, -70),
     (-5, -81), (5, -77), (11, -74)],
    [(36, -9), (43, -9), (44, -1), (48, -4), (51, 2), (54, 8), (58, 10),
     (63, 10), (70, 20), (69, 30), (60, 30), (50, 30), (45, 38), (41, 29),
     (37, 23), (40, 18), (45, 13), (38, 15), (43, 5), (36, -5), (36, -9)],
    [(35, -6), (37, 10), (32, 15), (31, 32), (22, 37), (12, 43), (11, 51),
     (0, 42), (-15, 40), (-26, 33), (-34, 24), (-34, 18), (-18, 12), (-6, 12),
     (4, 9), (5, -4), (15, -17), (26, -14), (35, -6)],
    [(41, 29), (45, 38), (55, 50), (66, 65), (72, 105), (70, 140), (65, 175),
     (55, 160), (45, 140), (35, 130), (30, 122), (22, 114), (10, 106), (1, 103),
     (12, 100), (22, 91), (8, 77), (22, 69), (25, 62), (26, 51), (13, 44),
     (31, 34), (37, 36), (41, 29)],
    [(-12, 131), (-12, 142), (-20, 149), (-28, 153), (-37, 150), (-38, 141),
     (-32, 132), (-34, 115), (-22, 114), (-16, 123), (-12, 131)],
]


def wmo_condition(code: int) -> tuple[str, str]:
    """Map WMO weather code to concise (label, tag) tuple."""
    if code == 0:
        return "Clear", "CLR"
    if code in (1, 2):
        return "Partly Cloudy", "PC"
    if code == 3:
        return "Overcast", "OVC"
    if code in (45, 48):
        return "Fog", "FG"
    if code in (51, 53, 55, 56, 57):
        return "Drizzle", "DZ"
    if code in (61, 63, 65, 66, 67):
        return "Rain", "RA"
    if code in (71, 73, 75, 77):
        return "Snow", "SN"
    if code in (80, 81, 82):
        return "Showers", "SH"
    if code in (85, 86):
        return "Snow Showers", "SHSN"
    if code in (95, 96, 99):
        return "Thunderstorm", "TS"
    return "Mixed", "WX"


def temp_to_qcolor(temp_c: float) -> QColor:
    """Thermal badge color from -15°C (ice blue) to +35°C (crimson)."""
    t = max(0.0, min(1.0, (temp_c + 15.0) / 50.0))
    if t < 0.28:
        return QColor("#4FC3F7")  # Cold
    if t < 0.50:
        return QColor("#00E5C3")  # Cool
    if t < 0.72:
        return QColor("#A8FF3E")  # Mild
    if t < 0.86:
        return QColor("#FFB300")  # Warm
    return QColor("#FF3B6B")      # Hot


# ---------------------------------------------------------------------------
# Layer 1: Themes, View Enums & Immutable Data Contracts
# ---------------------------------------------------------------------------
class ThemeMode(Enum):
    CYBER_DARK = "Cyber Dark"
    BLACKLIGHT_UV = "Blacklight UV"
    NEON_LIME = "Neon Lime"


class EarthViewMode(Enum):
    REGULAR = "Regular View"
    NASA = "NASA View"
    GOOGLE_HYBRID = "Google View (Hybrid)"
    GOOGLE_ROADMAP = "Google View (Roadmap)"


@dataclass(frozen=True, slots=True)
class ThemePalette:
    bg: str
    panel: str
    border: str
    text: str
    muted: str
    primary: str
    secondary: str
    accent: str
    warn: str
    globe_land: str
    globe_ocean_day: tuple[int, int, int]
    globe_ocean_night: tuple[int, int, int]
    atmosphere: tuple[int, int, int]


THEMES: dict[ThemeMode, ThemePalette] = {
    ThemeMode.CYBER_DARK: ThemePalette(
        bg="#080C14", panel="#0F1726", border="#1E2D4A", text="#E5EEF8", muted="#7C91B0",
        primary="#00E5FF", secondary="#00FF9C", accent="#FF2A85", warn="#FFB800",
        globe_land="#1D3E53", globe_ocean_day=(14, 58, 96), globe_ocean_night=(4, 10, 22),
        atmosphere=(0, 229, 255),
    ),
    ThemeMode.BLACKLIGHT_UV: ThemePalette(
        bg="#06040D", panel="#120B24", border="#331B61", text="#F3EBFF", muted="#9E87C8",
        primary="#C94BFF", secondary="#00F5D4", accent="#FF0099", warn="#FFEA00",
        globe_land="#341B66", globe_ocean_day=(36, 16, 78), globe_ocean_night=(6, 4, 18),
        atmosphere=(201, 75, 255),
    ),
    ThemeMode.NEON_LIME: ThemePalette(
        bg="#050B07", panel="#0B1810", border="#1D4428", text="#E6FFE9", muted="#7BAA85",
        primary="#39FF14", secondary="#00E5FF", accent="#FF6B00", warn="#FFD600",
        globe_land="#174D28", globe_ocean_day=(12, 62, 40), globe_ocean_night=(4, 12, 8),
        atmosphere=(57, 255, 20),
    ),
}


def build_qss(p: ThemePalette) -> str:
    return f"""
    QMainWindow, QWidget {{
        background-color: {p.bg};
        color: {p.text};
        font-family: "DejaVu Sans", "Segoe UI", sans-serif;
        font-size: 12px;
    }}
    QGroupBox {{
        background-color: {p.panel};
        border: 1px solid {p.border};
        border-radius: 6px;
        margin-top: 8px;
        padding: 6px;
        font-weight: bold;
        color: {p.primary};
    }}
    QGroupBox::title {{
        subcontrol-origin: margin;
        left: 10px;
        padding: 0 4px;
    }}
    QPushButton {{
        background-color: {p.panel};
        border: 1px solid {p.primary};
        border-radius: 4px;
        padding: 4px 8px;
        color: {p.primary};
        font-weight: bold;
    }}
    QPushButton:hover {{
        background-color: {p.primary};
        color: {p.bg};
    }}
    QPushButton:disabled {{
        border-color: {p.border};
        color: {p.muted};
    }}
    QLineEdit, QComboBox, QDoubleSpinBox, QTextEdit {{
        background-color: {p.bg};
        border: 1px solid {p.border};
        border-radius: 4px;
        padding: 3px 6px;
        color: {p.text};
        selection-background-color: {p.primary};
        selection-color: {p.bg};
    }}
    QTableWidget {{
        background-color: {p.panel};
        alternate-background-color: {p.bg};
        gridline-color: {p.border};
        border: 1px solid {p.border};
        border-radius: 4px;
    }}
    QHeaderView::section {{
        background-color: {p.bg};
        color: {p.primary};
        padding: 3px;
        border: 1px solid {p.border};
        font-weight: bold;
    }}
    QTabWidget::pane {{
        border: 1px solid {p.border};
        background-color: {p.panel};
        border-radius: 4px;
    }}
    QTabBar::tab {{
        background-color: {p.bg};
        color: {p.muted};
        border: 1px solid {p.border};
        padding: 5px 10px;
        border-top-left-radius: 4px;
        border-top-right-radius: 4px;
    }}
    QTabBar::tab:selected {{
        color: {p.primary};
        background-color: {p.panel};
        border-bottom-color: {p.panel};
        font-weight: bold;
    }}
    QStatusBar {{
        background-color: {p.panel};
        color: {p.muted};
        border-top: 1px solid {p.border};
    }}
    """


@dataclass(frozen=True, slots=True)
class SatelliteState:
    sat_id: str
    orbit_type: str
    lat_deg: float
    lon_deg: float
    alt_km: float
    vel_kms: float
    azimuth_deg: float
    elevation_deg: float


@dataclass(frozen=True, slots=True)
class CelestialState:
    epoch_utc: float
    source: str
    sun_sub_lat: float
    sun_sub_lon: float
    moon_sub_lat: float
    moon_sub_lon: float
    sun_alt_deg: float
    sun_az_deg: float
    moon_alt_deg: float
    moon_az_deg: float
    moon_illum_pct: float
    libration_lat_deg: float | None
    libration_lon_deg: float | None
    satellites: tuple[SatelliteState, ...]


@dataclass(frozen=True, slots=True)
class CityWeather:
    code: str
    name: str
    lat: float
    lon: float
    temp_c: float
    humidity_pct: float
    pressure_hpa: float
    cloud_cover_pct: float
    wind_kmh: float
    wind_dir_deg: float
    precip_mm: float
    weather_code: int
    is_day: bool


@dataclass(frozen=True, slots=True)
class WeatherSnapshot:
    epoch_utc: float
    source: str
    temp_c: float
    humidity_pct: float
    pressure_hpa: float
    cloud_cover_pct: float
    wind_kmh: float
    precip_mm: float
    radar_frame_utc: int | None
    radar_path: str | None
    global_cities: tuple[CityWeather, ...] = ()


@dataclass(frozen=True, slots=True)
class DSPMetrics:
    stability_raw: float
    stability_kf: float
    kalman_gain: float
    kalman_innovation: float
    balance_kf: float
    mean_plv: float
    coherence_01: float
    spectral_entropy: float
    band_powers: dict[str, float]
    node_rms: tuple[float, ...]


@dataclass(frozen=True, slots=True)
class TelemetryFrame:
    seq: int
    epoch_utc: float
    dsp: DSPMetrics
    celestial: CelestialState
    weather: WeatherSnapshot
    raw_wave: np.ndarray = field(repr=False)
    filt_wave: np.ndarray = field(repr=False)
    psd_freqs: np.ndarray = field(repr=False)
    psd_power: np.ndarray = field(repr=False)
    plv_matrix: np.ndarray = field(repr=False)


# ---------------------------------------------------------------------------
# Layer 2: Tile Mosaic Decoding & Caching Helpers (Web Mercator z=2 -> 1024px)
# ---------------------------------------------------------------------------
def _qimage_bytes_to_rgba(raw_bytes: bytes) -> np.ndarray | None:
    """Decode PNG/JPEG bytes into a contiguous (H, W, 4) uint8 RGBA NumPy array."""
    img = QImage.fromData(raw_bytes)
    if img.isNull():
        return None
    img = img.convertToFormat(QImage.Format.Format_RGBA8888)
    w, h = img.width(), img.height()
    bpl = img.bytesPerLine()
    ptr = img.constBits()
    ptr.setsize(img.sizeInBytes())
    buf = np.frombuffer(bytes(ptr), dtype=np.uint8).reshape((h, bpl))
    return np.ascontiguousarray(buf[:, : w * 4].reshape((h, w, 4)))


def _http_get(url: str, timeout: float = 8.0, headers: dict[str, str] | None = None) -> bytes:
    hdrs = {"User-Agent": USER_AGENT_APP}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, headers=hdrs)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def _http_post_json(url: str, body: dict[str, Any], timeout: float = 10.0) -> dict[str, Any]:
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "User-Agent": USER_AGENT_APP,
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _fetch_cached_tile(
    url: str,
    cache_path: Path | None,
    ttl_sec: float = 86400 * 14,
) -> np.ndarray | None:
    if cache_path is not None and cache_path.exists():
        age = time.time() - cache_path.stat().st_mtime
        if age < ttl_sec:
            arr = _qimage_bytes_to_rgba(cache_path.read_bytes())
            if arr is not None:
                return arr
    try:
        raw = _http_get(url, timeout=8.0)
        arr = _qimage_bytes_to_rgba(raw)
        if arr is not None and cache_path is not None:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            cache_path.write_bytes(raw)
        return arr
    except Exception:
        # Stale cache fallback if offline
        if cache_path is not None and cache_path.exists():
            return _qimage_bytes_to_rgba(cache_path.read_bytes())
        return None


def _stitch_mercator_mosaic(
    z: int,
    tile_size: int,
    url_builder: Any,
    cache_prefix: str | None = None,
    ttl_sec: float = 86400 * 14,
    keep_alpha: bool = True,
) -> tuple[np.ndarray | None, int]:
    """Fetch a full global Web Mercator grid (2^z x 2^z) and stitch into one array."""
    n = 1 << z
    dim = n * tile_size
    channels = 4 if keep_alpha else 3
    canvas = np.zeros((dim, dim, channels), dtype=np.uint8)
    coords = [(x, y) for y in range(n) for x in range(n)]
    ok_count = 0

    def load_one(xy: tuple[int, int]) -> tuple[int, int, np.ndarray | None]:
        x, y = xy
        url = url_builder(z, x, y)
        cpath = (TILE_CACHE_DIR / cache_prefix / f"{z}_{x}_{y}.img") if cache_prefix else None
        arr = _fetch_cached_tile(url, cpath, ttl_sec=ttl_sec)
        return x, y, arr

    with ThreadPoolExecutor(max_workers=4) as pool:
        for x, y, arr in pool.map(load_one, coords):
            if arr is None:
                continue
            ah, aw = arr.shape[0], arr.shape[1]
            if ah != tile_size or aw != tile_size:
                ry = np.linspace(0, ah - 1, tile_size).astype(np.int32)
                rx = np.linspace(0, aw - 1, tile_size).astype(np.int32)
                arr = arr[np.ix_(ry, rx)]
            y0, x0 = y * tile_size, x * tile_size
            if keep_alpha:
                canvas[y0 : y0 + tile_size, x0 : x0 + tile_size, :] = arr[:, :, :4]
            else:
                canvas[y0 : y0 + tile_size, x0 : x0 + tile_size, :] = arr[:, :, :3]
            ok_count += 1

    if ok_count == 0:
        return None, 0
    return canvas, ok_count


# ---------------------------------------------------------------------------
# Layer 3: Kalman Estimator & Vectorized SciPy/NumPy DSP Engine
# ---------------------------------------------------------------------------
class KalmanFilter1D:
    def __init__(self, q: float = 0.08, r: float = 1.6, x0: float = 50.0, p0: float = 5.0) -> None:
        self.q = q
        self.r = r
        self.x = x0
        self.p = p0
        self.last_gain = 0.0
        self.last_innovation = 0.0

    def step(self, z: float) -> tuple[float, float, float]:
        p_pred = self.p + self.q
        innovation = z - self.x
        k = p_pred / (p_pred + self.r)
        self.x = self.x + k * innovation
        self.p = (1.0 - k) * p_pred
        self.last_gain = k
        self.last_innovation = innovation
        return self.x, k, innovation


class DSPEngine:
    def __init__(self, fs: float = 256.0, window_sec: float = 4.0, n_channels: int = 12) -> None:
        self.fs = fs
        self.n_samples = int(fs * window_sec)
        self.n_channels = n_channels
        self.t_vec = np.arange(self.n_samples, dtype=np.float64) / fs
        self.rng = np.random.default_rng(20261229)
        self.kf_stability = KalmanFilter1D(q=0.12, r=2.2, x0=65.0)
        self.kf_balance = KalmanFilter1D(q=0.10, r=2.0, x0=55.0)
        self._sos_cache_key: tuple[float, float] | None = None
        self._sos_matrix: np.ndarray | None = None

    def _get_sos(self, low_hz: float, high_hz: float) -> np.ndarray:
        lo = max(0.2, min(low_hz, 0.40 * self.fs))
        hi = max(lo + 1.0, min(high_hz, 0.47 * self.fs))
        key = (round(lo, 2), round(hi, 2))
        if self._sos_cache_key != key or self._sos_matrix is None:
            bp_sos = signal.butter(4, [lo, hi], btype="bandpass", fs=self.fs, output="sos")
            if 60.0 < 0.48 * self.fs:
                nb, na = signal.iirnotch(60.0, Q=30.0, fs=self.fs)
                self._sos_matrix = np.vstack([bp_sos, signal.tf2sos(nb, na)])
            else:
                self._sos_matrix = bp_sos
            self._sos_cache_key = key
        return self._sos_matrix

    def synthesize_frame(self, t_phase: float, rhythm_hz: float, coupling: float, pressure_hpa: float) -> np.ndarray:
        base_f = max(0.8, min(rhythm_hz, 35.0))
        atm_jitter = max(0.05, min(0.8, abs(pressure_hpa - 1013.25) / 40.0 + 0.15))
        carrier = (
            0.9 * np.sin(2.0 * np.pi * base_f * self.t_vec + t_phase)
            + 0.45 * np.sin(2.0 * np.pi * (base_f * 0.5) * self.t_vec + 0.7 * t_phase)
            + 0.25 * np.sin(2.0 * np.pi * 10.2 * self.t_vec + 1.3 * t_phase)
        )
        mains_60hz = 0.35 * np.sin(2.0 * np.pi * 60.0 * self.t_vec + 0.4 * t_phase)
        ch_idx = np.arange(self.n_channels, dtype=np.float64)[:, None]
        phase_offsets = ch_idx * (0.14 * (1.05 - coupling))
        indep_wave = np.sin(2.0 * np.pi * (3.5 + ch_idx * 2.15) * self.t_vec[None, :] + t_phase * 0.9 + ch_idx)
        noise = self.rng.normal(0.0, atm_jitter * 0.55, size=(self.n_channels, self.n_samples))
        common_shifted = np.sin(2.0 * np.pi * base_f * self.t_vec[None, :] + t_phase + phase_offsets) * 0.5 + 0.5 * carrier[None, :]
        return coupling * common_shifted + (1.0 - coupling) * indep_wave + mains_60hz[None, :] + noise

    def process(self, raw: np.ndarray, low_hz: float = 0.5, high_hz: float = 45.0) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, DSPMetrics]:
        sos = self._get_sos(low_hz, high_hz)
        filtered = signal.sosfiltfilt(sos, signal.detrend(raw, axis=-1, type="linear"), axis=-1)
        freqs, psd_ch = signal.welch(filtered, fs=self.fs, nperseg=min(512, self.n_samples), axis=-1)
        psd_mean = np.mean(psd_ch, axis=0)

        def band_power(f_lo: float, f_hi: float) -> float:
            mask = (freqs >= f_lo) & (freqs < f_hi)
            return float(_TRAPEZOID(psd_mean[mask], freqs[mask])) if np.any(mask) else 0.0

        bands = {
            "delta": band_power(0.5, 4.0),
            "theta": band_power(4.0, 8.0),
            "alpha": band_power(8.0, 13.0),
            "beta": band_power(13.0, 30.0),
            "gamma": band_power(30.0, 45.0),
        }

        sub = np.maximum(psd_mean[(freqs >= 0.5) & (freqs <= 45.0)], 0.0)
        p_norm = sub / (np.sum(sub) + 1e-12)
        entropy = float(-np.sum(p_norm * np.log2(p_norm + 1e-12)) / np.log2(max(len(p_norm), 2)))

        analytic = signal.hilbert(filtered, axis=-1)
        unit = np.exp(1j * np.angle(analytic))
        plv = np.clip(np.abs(unit @ unit.conj().T) / float(self.n_samples), 0.0, 1.0)
        mean_plv = float(np.mean(plv[np.triu_indices(self.n_channels, k=1)]))

        _, cxy = signal.coherence(filtered[0], filtered[1], fs=self.fs, nperseg=min(256, self.n_samples))
        coherence_01 = float(np.mean(np.clip(cxy, 0.0, 1.0)))

        stability_raw = float(np.clip(100.0 * (0.48 * mean_plv + 0.32 * coherence_01 + 0.20 * (1.0 - entropy)), 0.0, 100.0))
        ratio = bands["alpha"] / (bands["theta"] + bands["beta"] + 1e-12)
        balance_raw = float(np.clip(100.0 * (1.0 - math.exp(-1.8 * ratio)), 0.0, 100.0))

        stability_kf, k_gain, innov = self.kf_stability.step(stability_raw)
        balance_kf, _, _ = self.kf_balance.step(balance_raw)

        metrics = DSPMetrics(
            stability_raw=stability_raw,
            stability_kf=stability_kf,
            kalman_gain=k_gain,
            kalman_innovation=innov,
            balance_kf=balance_kf,
            mean_plv=mean_plv,
            coherence_01=coherence_01,
            spectral_entropy=entropy,
            band_powers=bands,
            node_rms=tuple(float(v) for v in np.sqrt(np.mean(filtered**2, axis=-1))),
        )
        return raw.copy(), filtered.copy(), freqs.copy(), psd_mean.copy(), plv, metrics

    def to_mne_raw(self, data: np.ndarray) -> Any | None:
        if not HAS_MNE or mne is None:
            return None
        info = mne.create_info(ch_names=[n[0] for n in NODES_META[: data.shape[0]]], sfreq=self.fs, ch_types="misc")
        return mne.io.RawArray(data.copy(), info, verbose=False)


# ---------------------------------------------------------------------------
# Layer 4: Skyfield / JPL DE421 & Offline Keplerian Orbital Engine
# ---------------------------------------------------------------------------
_SAT_ELEMENTS: list[tuple[str, str, float, float, float, float]] = [
    ("ORB-ISS1", "LEO", 51.6, 15.0, 420.0, 92.9),
    ("ORB-LEO2", "LEO", 53.0, 110.0, 550.0, 95.6),
    ("ORB-SSO1", "SSO", 97.6, 205.0, 705.0, 98.9),
    ("ORB-LEO4", "LEO", 43.0, 290.0, 540.0, 95.4),
    ("ORB-POL1", "POL", 86.4, 60.0, 780.0, 100.4),
    ("ORB-POL2", "POL", 86.4, 240.0, 780.0, 100.4),
    ("ORB-MEO1", "MEO", 55.0, 35.0, 20200.0, 718.0),
    ("ORB-MEO2", "MEO", 55.0, 155.0, 20200.0, 718.0),
    ("ORB-MEO3", "MEO", 55.0, 275.0, 20200.0, 718.0),
    ("ORB-GEO1", "GEO", 0.1, -123.0, 35786.0, 1436.1),
    ("ORB-GEO2", "GEO", 0.2, -75.0, 35786.0, 1436.1),
    ("ORB-GEO3", "GEO", 0.1, 10.0, 35786.0, 1436.1),
]


def _alt_az(obs_lat_deg: float, obs_lon_deg: float, target_ra_rad: float, target_dec_rad: float, gmst_deg: float) -> tuple[float, float]:
    lat = math.radians(obs_lat_deg)
    ha = math.radians((gmst_deg + obs_lon_deg) % 360.0) - target_ra_rad
    sin_alt = math.sin(lat) * math.sin(target_dec_rad) + math.cos(lat) * math.cos(target_dec_rad) * math.cos(ha)
    alt = math.asin(max(-1.0, min(1.0, sin_alt)))
    y = -math.sin(ha) * math.cos(target_dec_rad)
    x = math.sin(target_dec_rad) * math.cos(lat) - math.cos(target_dec_rad) * math.sin(lat) * math.cos(ha)
    return math.degrees(alt), (math.degrees(math.atan2(y, x)) + 360.0) % 360.0


def _propagate_satellites(epoch_utc: float, obs_lat: float, obs_lon: float) -> tuple[SatelliteState, ...]:
    r_earth, mu = 6371.0, 398600.4418
    obs_lat_r, obs_lon_r = math.radians(obs_lat), math.radians(obs_lon)
    out: list[SatelliteState] = []
    for sat_id, orbit_type, inc_deg, raan0, alt_km, period_min in _SAT_ELEMENTS:
        u = ((2.0 * math.pi / (period_min * 60.0)) * epoch_utc + math.radians(raan0 * 1.7)) % (2.0 * math.pi)
        inc = math.radians(inc_deg)
        if orbit_type == "GEO":
            lat_deg = inc_deg * math.sin(u)
            lon_deg = ((raan0 + 180.0) % 360.0) - 180.0
        else:
            lat_r = math.asin(max(-1.0, min(1.0, math.sin(inc) * math.sin(u))))
            lon_eci = math.radians(raan0) + math.atan2(math.cos(inc) * math.sin(u), math.cos(u))
            lon_r = (lon_eci - (epoch_utc / 86164.0905) * 2.0 * math.pi + math.pi) % (2.0 * math.pi) - math.pi
            lat_deg, lon_deg = math.degrees(lat_r), math.degrees(lon_r)

        vel_kms = math.sqrt(mu / (r_earth + alt_km))
        slat, slon = math.radians(lat_deg), math.radians(lon_deg)
        dlon = slon - obs_lon_r
        cos_g = max(-1.0, min(1.0, math.sin(obs_lat_r) * math.sin(slat) + math.cos(obs_lat_r) * math.cos(slat) * math.cos(dlon)))
        rs = r_earth + alt_km
        slant = math.sqrt(max(1e-6, rs * rs + r_earth * r_earth - 2.0 * rs * r_earth * cos_g))
        el_deg = math.degrees(math.asin(max(-1.0, min(1.0, (rs * cos_g - r_earth) / slant))))
        az_deg = (math.degrees(math.atan2(math.sin(dlon) * math.cos(slat), math.cos(obs_lat_r) * math.sin(slat) - math.sin(obs_lat_r) * math.cos(slat) * math.cos(dlon))) + 360.0) % 360.0
        out.append(SatelliteState(sat_id, orbit_type, lat_deg, lon_deg, alt_km, vel_kms, az_deg, el_deg))
    return tuple(out)


class CelestialEngine:
    def __init__(self, obs_lat: float = DEFAULT_OBS_LAT, obs_lon: float = DEFAULT_OBS_LON) -> None:
        self.obs_lat = obs_lat
        self.obs_lon = obs_lon
        self._ts: Any = None
        self._eph: Any = None
        self._moon_frame: Any = None
        self.mode_label = "Offline-Keplerian"
        self._try_load_local_kernels()

    def _try_load_local_kernels(self) -> None:
        if not HAS_SKYFIELD or SkyfieldLoader is None:
            return
        KERNEL_DIR.mkdir(parents=True, exist_ok=True)
        if not (KERNEL_DIR / "de421.bsp").exists():
            return
        try:
            loader = SkyfieldLoader(str(KERNEL_DIR))
            self._ts = loader.timescale()
            self._eph = loader("de421.bsp")
            self.mode_label = "Skyfield-DE421"
            fk, tpc, bpc = KERNEL_DIR / "moon_080317.tf", KERNEL_DIR / "pck00008.tpc", KERNEL_DIR / "moon_pa_de421_1900-2050.bpc"
            if fk.exists() and tpc.exists() and bpc.exists() and PlanetaryConstants is not None:
                pc = PlanetaryConstants()
                pc.read_text(loader(fk.name))
                pc.read_text(loader(tpc.name))
                pc.read_binary(loader(bpc.name))
                self._moon_frame = pc.build_frame_named("MOON_ME_DE421")
                self.mode_label = "DE421+MOON_ME_PCK"
        except Exception:
            self._eph = None
            self._moon_frame = None
            self.mode_label = "Offline-Keplerian"

    def set_observer(self, lat: float, lon: float) -> None:
        self.obs_lat = lat
        self.obs_lon = lon

    def compute(self, epoch_utc: float) -> CelestialState:
        sats = _propagate_satellites(epoch_utc, self.obs_lat, self.obs_lon)
        if self._eph is not None and self._ts is not None and wgs84 is not None:
            try:
                t = self._ts.from_datetime(dt.datetime.fromtimestamp(epoch_utc, tz=dt.timezone.utc))
                earth, sun, moon = self._eph["earth"], self._eph["sun"], self._eph["moon"]
                observer = earth + wgs84.latlon(self.obs_lat, self.obs_lon, elevation_m=DEFAULT_OBS_ELEV_M)
                s_alt, s_az, _ = observer.at(t).observe(sun).apparent().altaz()
                m_alt, m_az, _ = observer.at(t).observe(moon).apparent().altaz()
                sun_geo = earth.at(t).observe(sun).apparent()
                moon_geo = earth.at(t).observe(moon).apparent()
                s_sub, m_sub = wgs84.geographic_position_of(sun_geo), wgs84.geographic_position_of(moon_geo)
                illum = 50.0 * (1.0 - math.cos(sun_geo.separation_from(moon_geo).radians))
                lib_lat, lib_lon = None, None
                if self._moon_frame is not None:
                    llat, llon, _ = (earth - moon).at(t).frame_latlon(self._moon_frame)
                    lib_lat, lib_lon = float(llat.degrees), float((llon.degrees + 180.0) % 360.0 - 180.0)
                return CelestialState(
                    epoch_utc, self.mode_label,
                    float(s_sub.latitude.degrees), float(s_sub.longitude.degrees),
                    float(m_sub.latitude.degrees), float(m_sub.longitude.degrees),
                    float(s_alt.degrees), float(s_az.degrees), float(m_alt.degrees), float(m_az.degrees),
                    float(illum), lib_lat, lib_lon, sats,
                )
            except Exception:
                pass

        d = (epoch_utc / 86400.0 + 2440587.5) - 2451545.0
        eps = math.radians(23.439 - 0.0000004 * d)
        gmst_deg = (280.46061837 + 360.98564736629 * d) % 360.0
        g = math.radians((357.528 + 0.9856003 * d) % 360.0)
        lam_s = math.radians(((280.460 + 0.9856474 * d) + 1.915 * math.sin(g) + 0.020 * math.sin(2.0 * g)) % 360.0)
        sun_ra = math.atan2(math.cos(eps) * math.sin(lam_s), math.cos(lam_s))
        sun_dec = math.asin(max(-1.0, min(1.0, math.sin(eps) * math.sin(lam_s))))

        Mm = math.radians((134.963 + 13.064993 * d) % 360.0)
        Fm = math.radians((93.272 + 13.229350 * d) % 360.0)
        lam_m = math.radians(((218.316 + 13.176396 * d) + 6.289 * math.sin(Mm)) % 360.0)
        bet_m = math.radians(5.128 * math.sin(Fm))
        moon_dec = math.asin(max(-1.0, min(1.0, math.sin(bet_m) * math.cos(eps) + math.cos(bet_m) * math.sin(eps) * math.sin(lam_m))))
        moon_ra = math.atan2(math.sin(lam_m) * math.cos(eps) - math.tan(bet_m) * math.sin(eps), math.cos(lam_m))
        cos_el = math.sin(sun_dec) * math.sin(moon_dec) + math.cos(sun_dec) * math.cos(moon_dec) * math.cos(sun_ra - moon_ra)
        illum = 50.0 * (1.0 - max(-1.0, min(1.0, cos_el)))
        s_alt, s_az = _alt_az(self.obs_lat, self.obs_lon, sun_ra, sun_dec, gmst_deg)
        m_alt, m_az = _alt_az(self.obs_lat, self.obs_lon, moon_ra, moon_dec, gmst_deg)
        return CelestialState(
            epoch_utc, "Offline-Keplerian",
            math.degrees(sun_dec), ((math.degrees(sun_ra) - gmst_deg + 180.0) % 360.0) - 180.0,
            math.degrees(moon_dec), ((math.degrees(moon_ra) - gmst_deg + 180.0) % 360.0) - 180.0,
            s_alt, s_az, m_alt, m_az, illum, None, None, sats,
        )


# ---------------------------------------------------------------------------
# Layer 5: SQLite3 WAL + CRC32 .mccos Binary Store + CSV + JSONL
# ---------------------------------------------------------------------------
def verify_mccos_file(path: Path) -> tuple[int, int, str]:
    if not path.exists():
        return 0, 0, f"File not found: {path}"
    data = path.read_bytes()
    if len(data) < MCCOS_FRAME_SIZE:
        return 0, 0, f"Empty or truncated file ({len(data)} bytes)"
    valid = corrupt = 0
    n_frames = len(data) // MCCOS_FRAME_SIZE
    for i in range(n_frames):
        chunk = data[i * MCCOS_FRAME_SIZE : (i + 1) * MCCOS_FRAME_SIZE]
        payload, expected_crc = chunk[:-4], struct.unpack("<I", chunk[-4:])[0]
        magic, ver = struct.unpack("<4sB", payload[:5])
        if magic == MCCOS_MAGIC and ver == MCCOS_VERSION and (zlib.crc32(payload) & 0xFFFFFFFF) == expected_crc:
            valid += 1
        else:
            corrupt += 1
    return valid, corrupt, f"Verified {valid}/{n_frames} frames (corrupt={corrupt}, trailing_bytes={len(data) % MCCOS_FRAME_SIZE})"


class TelemetryStore:
    def __init__(self, out_dir: Path = DATA_DIR) -> None:
        self.out_dir = out_dir
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = out_dir / "telemetry_v6_1.db"
        self.mccos_path = out_dir / "stream.mccos"
        self.csv_path = out_dir / "telemetry_log.csv"
        self.jsonl_path = out_dir / "events.jsonl"
        self._lock = threading.Lock()
        self._pending_db: list[tuple[Any, ...]] = []
        self._pending_bin = bytearray()
        self._pending_csv: list[list[Any]] = []
        self._logger = logging.getLogger("AeroOrbitalV61")
        self._logger.setLevel(logging.INFO)
        if not self._logger.handlers:
            h = RotatingFileHandler(str(self.jsonl_path), maxBytes=2_000_000, backupCount=3)
            h.setFormatter(logging.Formatter("%(message)s"))
            self._logger.addHandler(h)

        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS telemetry_frames (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    seq INTEGER NOT NULL, epoch_utc REAL NOT NULL,
                    stability_raw REAL, stability_kf REAL, balance_kf REAL,
                    mean_plv REAL, coherence_01 REAL, spectral_entropy REAL,
                    sun_alt REAL, moon_alt REAL, moon_illum REAL,
                    temp_c REAL, pressure_hpa REAL, precip_mm REAL
                );
                CREATE INDEX IF NOT EXISTS idx_frames_epoch ON telemetry_frames(epoch_utc);
                CREATE TABLE IF NOT EXISTS ai_briefings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    epoch_utc REAL NOT NULL, model_name TEXT NOT NULL, word_count INTEGER, body TEXT NOT NULL
                );
                """
            )
            self._conn.commit()
        if not self.csv_path.exists():
            with self.csv_path.open("w", newline="", encoding="utf-8") as cf:
                csv.writer(cf).writerow([
                    "seq", "epoch_utc", "stability_raw", "stability_kf", "balance_kf",
                    "mean_plv", "coherence_01", "spectral_entropy",
                    "sun_alt_deg", "moon_alt_deg", "moon_illum_pct",
                    "temp_c", "pressure_hpa", "precip_mm",
                ])

    def enqueue_frame(self, f: TelemetryFrame) -> None:
        row = (
            f.seq, f.epoch_utc, f.dsp.stability_raw, f.dsp.stability_kf, f.dsp.balance_kf,
            f.dsp.mean_plv, f.dsp.coherence_01, f.dsp.spectral_entropy,
            f.celestial.sun_alt_deg, f.celestial.moon_alt_deg, f.celestial.moon_illum_pct,
            f.weather.temp_c, f.weather.pressure_hpa, f.weather.precip_mm,
        )
        payload = struct.pack(MCCOS_PAYLOAD_FMT, MCCOS_MAGIC, MCCOS_VERSION, 0, f.seq, f.epoch_utc, *[float(x) for x in row[2:]])
        bin_frame = payload + struct.pack("<I", zlib.crc32(payload) & 0xFFFFFFFF)
        with self._lock:
            self._pending_db.append(row)
            self._pending_csv.append(list(row))
            self._pending_bin.extend(bin_frame)
            if len(self._pending_db) >= 20:
                self._flush_locked()

    def flush(self) -> int:
        with self._lock:
            return self._flush_locked()

    def _flush_locked(self) -> int:
        count = len(self._pending_db)
        if count == 0:
            return 0
        with self._conn:
            self._conn.executemany(
                """INSERT INTO telemetry_frames (
                    seq, epoch_utc, stability_raw, stability_kf, balance_kf,
                    mean_plv, coherence_01, spectral_entropy,
                    sun_alt, moon_alt, moon_illum, temp_c, pressure_hpa, precip_mm
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                self._pending_db,
            )
        with self.mccos_path.open("ab") as bf:
            bf.write(self._pending_bin)
        with self.csv_path.open("a", newline="", encoding="utf-8") as cf:
            csv.writer(cf).writerows(self._pending_csv)
        self._logger.info(json.dumps({"event": "flush", "count": count, "ts": time.time()}))
        self._pending_db.clear()
        self._pending_csv.clear()
        self._pending_bin.clear()
        return count

    def save_briefing(self, model_name: str, body: str) -> None:
        wc = len(body.split())
        with self._lock:
            with self._conn:
                self._conn.execute(
                    "INSERT INTO ai_briefings (epoch_utc, model_name, word_count, body) VALUES (?, ?, ?, ?)",
                    (time.time(), model_name, wc, body),
                )
        self._logger.info(json.dumps({"event": "ai_briefing", "model": model_name, "words": wc}))

    def close(self) -> None:
        with self._lock:
            self._flush_locked()
            self._conn.close()


# ---------------------------------------------------------------------------
# Layer 6: Background QThread Workers (Sim, Global Weather + Radar, Basemaps, AI)
# ---------------------------------------------------------------------------
class SimulationWorker(QThread):
    frame_ready = pyqtSignal(object)

    def __init__(self, dsp: DSPEngine, celestial: CelestialEngine, store: TelemetryStore, interval_ms: int = 250) -> None:
        super().__init__()
        self.dsp = dsp
        self.celestial = celestial
        self.store = store
        self.interval_sec = interval_ms / 1000.0
        self._stop = threading.Event()
        self._paused = threading.Event()
        self._param_lock = threading.Lock()
        self._coupling = 0.72
        self._rhythm_hz = 10.0
        self._band_lo, self._band_hi = 0.5, 45.0
        self._weather = WeatherSnapshot(
            epoch_utc=time.time(), source="Init", temp_c=8.5, humidity_pct=78.0,
            pressure_hpa=1014.2, cloud_cover_pct=55.0, wind_kmh=11.0, precip_mm=0.0,
            radar_frame_utc=None, radar_path=None, global_cities=(),
        )
        self._seq = 0
        self._phase = 0.0

    def update_controls(self, coupling: float, rhythm_hz: float, band_lo: float, band_hi: float) -> None:
        with self._param_lock:
            self._coupling, self._rhythm_hz, self._band_lo, self._band_hi = coupling, rhythm_hz, band_lo, band_hi

    def update_weather(self, snap: WeatherSnapshot) -> None:
        with self._param_lock:
            self._weather = snap

    def set_paused(self, paused: bool) -> None:
        self._paused.set() if paused else self._paused.clear()

    def request_stop(self) -> None:
        self._stop.set()
        self._paused.clear()

    def run(self) -> None:
        while not self._stop.is_set():
            if self._paused.is_set():
                self._stop.wait(0.1)
                continue
            t0 = time.monotonic()
            now_utc = time.time()
            with self._param_lock:
                coupling, rhythm_hz, b_lo, b_hi, weather = (
                    self._coupling, self._rhythm_hz, self._band_lo, self._band_hi, self._weather
                )
            self._seq += 1
            self._phase += 0.22
            raw = self.dsp.synthesize_frame(self._phase, rhythm_hz, coupling, weather.pressure_hpa)
            raw_c, filt_c, freqs, psd, plv, metrics = self.dsp.process(raw, low_hz=b_lo, high_hz=b_hi)
            cel = self.celestial.compute(now_utc)
            frame = TelemetryFrame(
                self._seq, now_utc, metrics, cel, weather,
                raw_c[0], filt_c[0], freqs, psd, plv,
            )
            self.store.enqueue_frame(frame)
            self.frame_ready.emit(frame)
            self._stop.wait(max(0.02, self.interval_sec - (time.monotonic() - t0)))


class GlobalWeatherAndRadarWorker(QThread):
    """Fetches observer + 24 global cities (Open-Meteo batch) + global z=2 RainViewer Doppler mosaic."""

    weather_ready = pyqtSignal(object)            # WeatherSnapshot
    radar_mosaic_ready = pyqtSignal(object, str)  # np.ndarray RGBA (1024,1024,4), attribution/timestamp
    status_msg = pyqtSignal(str)

    def __init__(self, lat: float = DEFAULT_OBS_LAT, lon: float = DEFAULT_OBS_LON) -> None:
        super().__init__()
        self._lat, self._lon = lat, lon
        self._stop = threading.Event()
        self._trigger = threading.Event()
        self._lock = threading.Lock()
        self._last_radar_path: str | None = None

    def set_location(self, lat: float, lon: float) -> None:
        with self._lock:
            self._lat, self._lon = lat, lon
        self._trigger.set()

    def trigger_refresh(self) -> None:
        self._trigger.set()

    def request_stop(self) -> None:
        self._stop.set()
        self._trigger.set()

    def _fetch_once(self) -> None:
        with self._lock:
            obs_lat, obs_lon = self._lat, self._lon

        temp_c, hum, pres, cloud, wind, precip = 8.5, 78.0, 1014.2, 55.0, 11.0, 0.0
        cities: list[CityWeather] = []
        source = "Offline-Fallback"
        radar_ts: int | None = None
        radar_path: str | None = None

        # 1. Batched Open-Meteo call: index 0 = observer, indices 1..24 = WORLD_CITIES
        lats = [obs_lat] + [c[2] for c in WORLD_CITIES]
        lons = [obs_lon] + [c[3] for c in WORLD_CITIES]
        try:
            om_url = (
                "https://api.open-meteo.com/v1/forecast?"
                f"latitude={','.join(f'{x:.4f}' for x in lats)}"
                f"&longitude={','.join(f'{x:.4f}' for x in lons)}"
                "&current=temperature_2m,relative_humidity_2m,surface_pressure,"
                "cloud_cover,wind_speed_10m,wind_direction_10m,precipitation,weather_code,is_day"
                "&timezone=UTC"
            )
            payload = json.loads(_http_get(om_url, timeout=12.0).decode("utf-8"))
            items = payload if isinstance(payload, list) else [payload]

            if items:
                cur0 = items[0].get("current", {})
                temp_c = float(cur0.get("temperature_2m", temp_c))
                hum = float(cur0.get("relative_humidity_2m", hum))
                pres = float(cur0.get("surface_pressure", pres))
                cloud = float(cur0.get("cloud_cover", cloud))
                wind = float(cur0.get("wind_speed_10m", wind))
                precip = float(cur0.get("precipitation", precip))
                source = "Open-Meteo-Global"

            for idx, (code, name, clat, clon) in enumerate(WORLD_CITIES, start=1):
                if idx >= len(items):
                    break
                c = items[idx].get("current", {})
                cities.append(
                    CityWeather(
                        code=code, name=name, lat=clat, lon=clon,
                        temp_c=float(c.get("temperature_2m", 15.0)),
                        humidity_pct=float(c.get("relative_humidity_2m", 50.0)),
                        pressure_hpa=float(c.get("surface_pressure", 1013.2)),
                        cloud_cover_pct=float(c.get("cloud_cover", 40.0)),
                        wind_kmh=float(c.get("wind_speed_10m", 10.0)),
                        wind_dir_deg=float(c.get("wind_direction_10m", 0.0)),
                        precip_mm=float(c.get("precipitation", 0.0)),
                        weather_code=int(c.get("weather_code", 0)),
                        is_day=bool(int(c.get("is_day", 1))),
                    )
                )
        except Exception as exc:
            self.status_msg.emit(f"Open-Meteo offline: {exc.__class__.__name__}")

        # 2. RainViewer global z=2 (4x4) Doppler radar mosaic projected onto sphere
        try:
            rv_meta = json.loads(_http_get("https://api.rainviewer.com/public/weather-maps.json", timeout=10.0).decode("utf-8"))
            host = rv_meta.get("host", "https://tilecache.rainviewer.com").rstrip("/")
            past = rv_meta.get("radar", {}).get("past", [])
            if past:
                latest = past[-1]
                radar_ts = int(latest["time"])
                radar_path = str(latest["path"])
                source += "+RainViewer"
                if radar_path != self._last_radar_path:
                    mosaic, ok = _stitch_mercator_mosaic(
                        z=2, tile_size=256,
                        url_builder=lambda z, x, y, h=host, p=radar_path: f"{h}{p}/256/{z}/{x}/{y}/2/1_1.png",
                        cache_prefix=None, keep_alpha=True,
                    )
                    if mosaic is not None and ok >= 8:
                        self._last_radar_path = radar_path
                        stamp = dt.datetime.fromtimestamp(radar_ts, tz=dt.timezone.utc).strftime("%H:%M UTC")
                        self.radar_mosaic_ready.emit(mosaic, f"Doppler: RainViewer {stamp} ({ok}/16 tiles) | Open-Meteo (CC BY 4.0)")
        except Exception as exc:
            self.status_msg.emit(f"RainViewer unavailable: {exc.__class__.__name__}")

        self.weather_ready.emit(
            WeatherSnapshot(
                epoch_utc=time.time(), source=source,
                temp_c=temp_c, humidity_pct=hum, pressure_hpa=pres,
                cloud_cover_pct=cloud, wind_kmh=wind, precip_mm=precip,
                radar_frame_utc=radar_ts, radar_path=radar_path,
                global_cities=tuple(cities),
            )
        )

    def run(self) -> None:
        self._fetch_once()
        while not self._stop.is_set():
            triggered = self._trigger.wait(timeout=300.0)
            if self._stop.is_set():
                break
            if triggered:
                self._trigger.clear()
            self._fetch_once()


class BasemapLoaderWorker(QThread):
    """Fetches global z=2 (1024x1024) basemap mosaics for NASA View & Google View."""

    basemap_ready = pyqtSignal(str, object, object, str)  # mode_key, day_rgb, night_rgb_or_None, attribution
    status_msg = pyqtSignal(str)

    def __init__(self, view_mode: EarthViewMode, gmaps_api_key: str = "") -> None:
        super().__init__()
        self.view_mode = view_mode
        self.gmaps_api_key = gmaps_api_key.strip()

    def run(self) -> None:
        if self.view_mode == EarthViewMode.NASA:
            self.status_msg.emit("Loading NASA GIBS Blue Marble + VIIRS City Lights (z=2)...")
            # NASA GIBS WMTS uses {z}/{y}/{x} order
            day, ok_day = _stitch_mercator_mosaic(
                z=2, tile_size=256,
                url_builder=lambda z, x, y: (
                    f"https://gibs.earthdata.nasa.gov/wmts/epsg3857/best/"
                    f"BlueMarble_ShadedRelief_Bathymetry/default/GoogleMapsCompatible_Level8/{z}/{y}/{x}.jpeg"
                ),
                cache_prefix="nasa_bluemarble", ttl_sec=86400 * 30, keep_alpha=False,
            )
            night, ok_night = _stitch_mercator_mosaic(
                z=2, tile_size=256,
                url_builder=lambda z, x, y: (
                    f"https://gibs.earthdata.nasa.gov/wmts/epsg3857/best/"
                    f"VIIRS_CityLights_2012/default/GoogleMapsCompatible_Level8/{z}/{y}/{x}.jpg"
                ),
                cache_prefix="nasa_viirs_night", ttl_sec=86400 * 30, keep_alpha=False,
            )
            if day is not None:
                self.basemap_ready.emit(
                    self.view_mode.value, day, night,
                    f"Imagery: NASA GIBS (BlueMarble {ok_day}/16, VIIRS {ok_night}/16)",
                )
            else:
                self.status_msg.emit("NASA GIBS unavailable — staying on Regular View.")
            return

        if self.view_mode in (EarthViewMode.GOOGLE_HYBRID, EarthViewMode.GOOGLE_ROADMAP):
            is_hybrid = self.view_mode == EarthViewMode.GOOGLE_HYBRID
            if self.gmaps_api_key:
                try:
                    self.status_msg.emit("Creating Google Map Tiles API v1 session...")
                    body: dict[str, Any] = {
                        "mapType": "satellite" if is_hybrid else "roadmap",
                        "language": "en-US",
                        "region": "CA",
                    }
                    if is_hybrid:
                        body["layerTypes"] = ["layerRoadmap"]
                    sess = _http_post_json(
                        f"https://tile.googleapis.com/v1/createSession?key={self.gmaps_api_key}",
                        body,
                    )
                    token = sess.get("session", "")
                    if token:
                        cache_tag = "gmaps_hybrid" if is_hybrid else "gmaps_roadmap"
                        mosaic, ok = _stitch_mercator_mosaic(
                            z=2, tile_size=256,
                            url_builder=lambda z, x, y, t=token, k=self.gmaps_api_key: (
                                f"https://tile.googleapis.com/v1/2dtiles/{z}/{x}/{y}?session={t}&key={k}"
                            ),
                            cache_prefix=cache_tag, ttl_sec=86400 * 7, keep_alpha=False,
                        )
                        if mosaic is not None:
                            self.basemap_ready.emit(
                                self.view_mode.value, mosaic, None,
                                f"Imagery: Google Maps Platform ({'Hybrid' if is_hybrid else 'Roadmap'} {ok}/16)",
                            )
                            return
                except Exception as exc:
                    self.status_msg.emit(f"Google Map Tiles API fallback ({exc.__class__.__name__}) -> OSM z=2")

            self.status_msg.emit("No Google Maps key set — loading cached OSM global street fallback (z=2)...")
            osm, ok = _stitch_mercator_mosaic(
                z=2, tile_size=256,
                url_builder=lambda z, x, y: f"https://tile.openstreetmap.org/{z}/{x}/{y}.png",
                cache_prefix="osm_fallback", ttl_sec=86400 * 14, keep_alpha=False,
            )
            if osm is not None:
                self.basemap_ready.emit(
                    self.view_mode.value, osm, None,
                    f"© OpenStreetMap contributors (fallback {ok}/16 — enter GMaps key for official Google tiles)",
                )
            else:
                self.status_msg.emit("Map tiles unreachable — using Regular View vector globe.")


if HAS_PYDANTIC:
    class TelemetryBriefSchema(BaseModel):
        global_synoptic_weather: str = Field(description="Approx 95 words analyzing global temperature extremes and pressure centers")
        doppler_storm_dynamics: str = Field(description="Approx 90 words on active precipitation, winds, and RainViewer radar")
        orbital_lunar_geometry: str = Field(description="Approx 80 words on Sun/Moon elevation, illumination, and satellites")
        dsp_advisory: str = Field(description="Approx 85 words on Kalman stability, PLV, entropy, and tuning advice")


class GeminiBriefingWorker(QThread):
    """Generates rich ~350-word aerospace/meteorological briefings via Interactions v3."""

    chunk_ready = pyqtSignal(str)
    finished_text = pyqtSignal(str, str)

    def __init__(self, api_key: str, model_name: str, frame: TelemetryFrame, view_mode: str, structured_json: bool = False) -> None:
        super().__init__()
        self.api_key = api_key.strip()
        self.model_name = model_name
        self.frame = frame
        self.view_mode = view_mode
        self.structured_json = structured_json

    def _summarize_world_weather(self) -> dict[str, Any]:
        cities = self.frame.weather.global_cities
        if not cities:
            return {"count": 0, "summary": "Global city feed awaiting sync; observer data only."}
        hottest = max(cities, key=lambda c: c.temp_c)
        coldest = min(cities, key=lambda c: c.temp_c)
        low_p = min(cities, key=lambda c: c.pressure_hpa)
        high_p = max(cities, key=lambda c: c.pressure_hpa)
        windiest = max(cities, key=lambda c: c.wind_kmh)
        wettest = max(cities, key=lambda c: c.precip_mm)
        avg_t = sum(c.temp_c for c in cities) / len(cities)
        avg_p = sum(c.pressure_hpa for c in cities) / len(cities)
        rain_cities = [c for c in cities if c.precip_mm > 0.05]
        return {
            "count": len(cities),
            "avg_t": avg_t, "avg_p": avg_p,
            "hottest": hottest, "coldest": coldest,
            "low_p": low_p, "high_p": high_p,
            "windiest": windiest, "wettest": wettest,
            "rain_count": len(rain_cities),
            "rain_names": ", ".join(c.name for c in rain_cities[:5]) or "none above 0.05 mm",
        }

    def _local_heuristic_350w(self, reason: str) -> str:
        """Deterministic ~350-word engineering & synoptic meteorological briefing."""
        f = self.frame
        s = self._summarize_world_weather()
        grade = "HIGH" if f.dsp.mean_plv >= 0.65 else ("MODERATE" if f.dsp.mean_plv >= 0.40 else "LOW")
        vis_sats = [sat for sat in f.celestial.satellites if sat.elevation_deg > 0.0]
        sat_list = ", ".join(f"{sat.sat_id} ({sat.elevation_deg:+.0f}°)" for sat in vis_sats[:4]) or "none above local horizon"
        radar_stamp = (
            dt.datetime.fromtimestamp(f.weather.radar_frame_utc, tz=dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            if f.weather.radar_frame_utc else "unlinked/offline"
        )
        lib_txt = (
            f"active DE421 libration ({f.celestial.libration_lat_deg:+.2f}° lat, {f.celestial.libration_lon_deg:+.2f}° lon)"
            if f.celestial.libration_lat_deg is not None else "analytical Keplerian geometry without PCK libration kernels"
        )

        if s["count"] > 0:
            global_para = (
                f"Across the {s['count']} actively polled global weather stations feeding the {self.view_mode} sphere, "
                f"mean surface temperature registers {s['avg_t']:.1f}°C with a mean barometric baseline of {s['avg_p']:.1f} hPa. "
                f"Thermal extremes span from {s['hottest'].name} at {s['hottest'].temp_c:.1f}°C down to {s['coldest'].name} at "
                f"{s['coldest'].temp_c:.1f}°C, representing a planetary thermal spread of {s['hottest'].temp_c - s['coldest'].temp_c:.1f}°C "
                f"across the sampled latitudes. Deepest cyclonic troughing sits near {s['low_p'].name} ({s['low_p'].pressure_hpa:.1f} hPa), "
                f"contrasted against dominant high-pressure ridging anchored over {s['high_p'].name} ({s['high_p'].pressure_hpa:.1f} hPa). "
                f"Local observer conditions report {f.weather.temp_c:.1f}°C, {f.weather.humidity_pct:.0f}% relative humidity, "
                f"{f.weather.pressure_hpa:.1f} hPa surface pressure, and {f.weather.cloud_cover_pct:.0f}% total cloud fraction."
            )
            doppler_para = (
                f"Composite RainViewer Web Mercator radar mosaic ({radar_stamp}) is mapped directly across the orthographic globe "
                f"alongside live Open-Meteo station plots. Active precipitation currently affects {s['rain_count']} monitored cities "
                f"({s['rain_names']}), peaking at {s['wettest'].name} with {s['wettest'].precip_mm:.2f} mm. Peak surface wind speed "
                f"reaches {s['windiest'].wind_kmh:.1f} km/h at {s['windiest'].name} from {s['windiest'].wind_dir_deg:.0f}°, indicating "
                f"enhanced boundary-layer shear near the strongest pressure gradient. Rotate the globe toward the {s['low_p'].name} "
                f"sector and increase radar opacity above 75 percent to inspect reflectivity bands and frontal orientation against "
                f"adjacent upper-level flow patterns."
            )
        else:
            global_para = (
                f"The {self.view_mode} sphere is operating in observer-local weather mode while the batched twenty-four-city "
                f"Open-Meteo network awaits synchronization. Local atmospheric instruments currently measure {f.weather.temp_c:.1f}°C, "
                f"{f.weather.humidity_pct:.0f}% relative humidity, {f.weather.pressure_hpa:.1f} hPa surface pressure, "
                f"{f.weather.cloud_cover_pct:.0f}% cloud cover, and {f.weather.wind_kmh:.1f} km/h surface wind. Precipitation reads "
                f"{f.weather.precip_mm:.2f} mm. Because surface pressure departs from standard sea-level equilibrium by "
                f"{f.weather.pressure_hpa - 1013.25:+.1f} hPa, expect subtle barometric jitter injection inside the multi-channel "
                f"signal synthesis engine until planetary station telemetry resumes normal reporting."
            )
            doppler_para = (
                f"RainViewer composite radar integration targets frame {radar_stamp} over a full global zoom-two Web Mercator "
                f"mosaic wrapped directly onto spherical coordinates. Once connectivity refreshes, sixteen composite reflectivity "
                f"tiles will blend across land and oceanic basins, highlighting convective cores, coastal stratiform bands, and snow "
                f"signatures using Universal Blue color scaling. Operators should verify network access or cached tile timestamps "
                f"before correlating local barometric drops with approaching fronts, and compare observer readings against regional "
                f"satellite cloud cover to confirm mesoscale convergence."
            )

        return (
            f"[LOCAL HEURISTIC BRIEF — {reason}]\n\n"
            f"### 1. Global Synoptic Weather\n{global_para}\n\n"
            f"### 2. Doppler Radar & Storm Dynamics\n{doppler_para}\n\n"
            f"### 3. Orbital, Lunar & Constellation Geometry\n"
            f"Ephemeris propagation runs in {f.celestial.source} mode with {lib_txt}. The Sun sits at altitude "
            f"{f.celestial.sun_alt_deg:+.1f}° and azimuth {f.celestial.sun_az_deg:.1f}°, driving the Lambertian day-night "
            f"terminator separating illuminated imagery from nocturnal city lights. The Moon rests at altitude "
            f"{f.celestial.moon_alt_deg:+.1f}° and azimuth {f.celestial.moon_az_deg:.1f}° with {f.celestial.moon_illum_pct:.1f}% "
            f"disk illumination. Exactly {len(vis_sats)} of 12 propagated constellation vehicles stand above the local horizon "
            f"right now: {sat_list}.\n\n"
            f"### 4. DSP Telemetry & Actionable Advisory\n"
            f"Cross-channel coherence grades {grade} with mean Hilbert PLV at {f.dsp.mean_plv:.3f}, reference coherence at "
            f"{f.dsp.coherence_01:.3f}, and normalized Shannon spectral entropy at {f.dsp.spectral_entropy:.3f}. Kalman-smoothed "
            f"stability holds at {f.dsp.stability_kf:.1f}/100 (raw {f.dsp.stability_raw:.1f}, gain {f.dsp.kalman_gain:.3f}, "
            f"innovation {f.dsp.kalman_innovation:+.2f}) while spectral balance measures {f.dsp.balance_kf:.1f}/100 across "
            f"alpha ({f.dsp.band_powers['alpha']:.4f}), beta ({f.dsp.band_powers['beta']:.4f}), and theta "
            f"({f.dsp.band_powers['theta']:.4f}) bands. Recommended action: keep the zero-phase SOS notch filter locked on "
            f"60 Hz, archive the current CRC32-verified .mccos segment, and refresh global weather polling after 5 minutes."
        )

    def run(self) -> None:
        f = self.frame
        s = self._summarize_world_weather()
        city_lines = "\n".join(
            f"  - {c.name} ({c.code}): {c.temp_c:.1f}°C, {c.pressure_hpa:.1f} hPa, "
            f"wind {c.wind_kmh:.1f} km/h@{c.wind_dir_deg:.0f}°, precip {c.precip_mm:.2f} mm, {wmo_condition(c.weather_code)[0]}"
            for c in f.weather.global_cities[:24]
        ) or "  - (observer only; global cities pending)"
        radar_stamp = (
            dt.datetime.fromtimestamp(f.weather.radar_frame_utc, tz=dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            if f.weather.radar_frame_utc else "offline"
        )
        prompt = (
            "Write an authoritative, engineering-grade global meteorological, Doppler radar, orbital, and DSP telemetry "
            "briefing. TARGET LENGTH: approximately 350 words (strictly between 330 and 375 words). "
            "Use these exact four markdown section headers:\n"
            "### 1. Global Synoptic Weather\n"
            "### 2. Doppler Radar & Storm Dynamics\n"
            "### 3. Orbital, Lunar & Constellation Geometry\n"
            "### 4. DSP Telemetry & Actionable Advisory\n\n"
            f"Active Earth Display Mode: {self.view_mode} | RainViewer Mosaic UTC: {radar_stamp}\n"
            f"Observer Weather ({f.weather.source}): {f.weather.temp_c:.1f}°C, RH {f.weather.humidity_pct:.0f}%, "
            f"Pressure {f.weather.pressure_hpa:.1f} hPa, Clouds {f.weather.cloud_cover_pct:.0f}%, "
            f"Wind {f.weather.wind_kmh:.1f} km/h, Precip {f.weather.precip_mm:.2f} mm\n"
            f"Global City Telemetry ({s['count']} stations):\n{city_lines}\n"
            f"Ephemeris ({f.celestial.source}): Sun alt/az {f.celestial.sun_alt_deg:+.1f}°/{f.celestial.sun_az_deg:.1f}°, "
            f"Moon alt/az {f.celestial.moon_alt_deg:+.1f}°/{f.celestial.moon_az_deg:.1f}° ({f.celestial.moon_illum_pct:.1f}% lit)\n"
            f"DSP Frame #{f.seq}: Kalman Stability {f.dsp.stability_kf:.2f} (raw {f.dsp.stability_raw:.2f}, "
            f"K={f.dsp.kalman_gain:.3f}, innov={f.dsp.kalman_innovation:+.2f}), Balance {f.dsp.balance_kf:.2f}, "
            f"PLV {f.dsp.mean_plv:.3f}, Coh01 {f.dsp.coherence_01:.3f}, Entropy {f.dsp.spectral_entropy:.3f}, "
            f"Bands={json.dumps(f.dsp.band_powers)}"
        )
        sys_inst = (
            "You are a senior atmospheric physicist and aerospace DSP systems engineer. "
            "Produce a crisp, information-dense ~350-word technical report citing exact cities, pressures, "
            "temperatures, radar timing, celestial angles, and DSP metrics from the input telemetry."
        )

        if not HAS_GENAI or google_genai is None:
            txt = self._local_heuristic_350w("google-genai SDK not installed")
            self.chunk_ready.emit(txt)
            self.finished_text.emit("heuristic-350w", txt)
            return
        if not self.api_key:
            txt = self._local_heuristic_350w("no GEMINI_API_KEY provided")
            self.chunk_ready.emit(txt)
            self.finished_text.emit("heuristic-350w", txt)
            return

        try:
            client = google_genai.Client(api_key=self.api_key)
            if self.structured_json and HAS_PYDANTIC:
                interaction = client.interactions.create(
                    model=self.model_name,
                    system_instruction=sys_inst,
                    input=prompt,
                    generation_config={"temperature": 0.4, "max_output_tokens": 1200},
                    response_format={
                        "type": "text",
                        "mime_type": "application/json",
                        "schema": TelemetryBriefSchema.model_json_schema(),
                    },
                )
                txt = getattr(interaction, "output_text", None) or ""
                if not txt:
                    parts: list[str] = []
                    for st in getattr(interaction, "steps", []) or []:
                        for blk in getattr(st, "content", []) or []:
                            if getattr(blk, "type", "") == "text" and getattr(blk, "text", ""):
                                parts.append(blk.text)
                    txt = "".join(parts) or "{}"
                self.chunk_ready.emit(txt)
                self.finished_text.emit(self.model_name, txt)
            else:
                chunks: list[str] = []
                stream = client.interactions.create(
                    model=self.model_name,
                    system_instruction=sys_inst,
                    input=prompt,
                    generation_config={"temperature": 0.4, "max_output_tokens": 1200},
                    stream=True,
                )
                for event in stream:
                    if getattr(event, "event_type", "") == "step.delta":
                        delta = getattr(event, "delta", None)
                        if delta is not None and getattr(delta, "type", "") == "text":
                            piece = getattr(delta, "text", "")
                            if piece:
                                chunks.append(piece)
                                self.chunk_ready.emit(piece)
                full_text = "".join(chunks) or self._local_heuristic_350w("empty stream")
                self.finished_text.emit(self.model_name, full_text)
        except Exception as exc:
            txt = self._local_heuristic_350w(f"API error: {exc}")
            self.chunk_ready.emit(txt)
            self.finished_text.emit("heuristic-fallback", txt)


# ---------------------------------------------------------------------------
# Layer 7: 3D Spherical Globe with Live Projected Doppler Radar & World Weather
# ---------------------------------------------------------------------------
class EarthRadarGlobeWidget(QWidget):
    """Orthographic 3D Earth renderer with spherical Web Mercator imagery, Doppler radar & 24 weather stations."""

    def __init__(self, palette: ThemePalette) -> None:
        super().__init__()
        self._pal = palette
        self._view_mode = EarthViewMode.REGULAR
        self._basemap_day: np.ndarray | None = None    # (H, W, 3) uint8
        self._basemap_night: np.ndarray | None = None  # (H, W, 3) uint8 (NASA VIIRS night)
        self._basemap_ver = 0
        self._basemap_attr = "Base: Procedural vector sphere"

        self._radar_rgba: np.ndarray | None = None     # (H, W, 4) uint8 (RainViewer global mosaic)
        self._radar_ver = 0
        self._radar_enabled = True
        self._radar_opacity = 0.78
        self._show_cities = True
        self._radar_caption = "Doppler: awaiting RainViewer mosaic..."

        self._center_lat = 36.0
        self._center_lon = -105.0
        self._zoom = 1.0
        self._dragging = False
        self._last_pos = QPointF()
        self._hover_pos: QPointF | None = None
        self._frame: TelemetryFrame | None = None
        self._cached_sphere: QImage | None = None
        self._sphere_key: tuple[Any, ...] | None = None

        self.setMinimumSize(500, 460)
        self.setMouseTracking(True)

    def set_palette(self, pal: ThemePalette) -> None:
        self._pal = pal
        self._sphere_key = None
        self.update()

    def set_view_mode(self, mode: EarthViewMode, clear_tex: bool = False) -> None:
        self._view_mode = mode
        if clear_tex or mode == EarthViewMode.REGULAR:
            self._basemap_day = None
            self._basemap_night = None
            self._basemap_ver += 1
            self._basemap_attr = "Base: Procedural vector sphere"
        self._sphere_key = None
        self.update()

    def set_basemap_mosaic(self, day_rgb: np.ndarray, night_rgb: np.ndarray | None, attribution: str) -> None:
        self._basemap_day = day_rgb
        self._basemap_night = night_rgb
        self._basemap_ver += 1
        self._basemap_attr = attribution
        self._sphere_key = None
        self.update()

    def set_radar_mosaic(self, rgba: np.ndarray, caption: str) -> None:
        self._radar_rgba = rgba
        self._radar_ver += 1
        self._radar_caption = caption
        self._sphere_key = None
        self.update()

    def set_radar_enabled(self, enabled: bool) -> None:
        self._radar_enabled = enabled
        self._sphere_key = None
        self.update()

    def set_radar_opacity(self, opacity: float) -> None:
        self._radar_opacity = max(0.0, min(1.0, opacity))
        self._sphere_key = None
        self.update()

    def set_show_cities(self, show: bool) -> None:
        self._show_cities = show
        self.update()

    def set_frame(self, frame: TelemetryFrame) -> None:
        self._frame = frame
        self.update()

    def mousePressEvent(self, event: QMouseEvent) -> None:
        if event.button() == Qt.MouseButton.LeftButton:
            self._dragging = True
            self._last_pos = event.position()

    def mouseMoveEvent(self, event: QMouseEvent) -> None:
        self._hover_pos = event.position()
        if self._dragging:
            delta = event.position() - self._last_pos
            self._last_pos = event.position()
            self._center_lon = ((self._center_lon - delta.x() * 0.45 + 180.0) % 360.0) - 180.0
            self._center_lat = max(-85.0, min(85.0, self._center_lat + delta.y() * 0.45))
        self.update()

    def mouseReleaseEvent(self, event: QMouseEvent) -> None:
        if event.button() == Qt.MouseButton.LeftButton:
            self._dragging = False
            self._sphere_key = None
            self.update()

    def wheelEvent(self, event: QWheelEvent) -> None:
        step = 1.12 if event.angleDelta().y() > 0 else 0.89
        self._zoom = max(0.65, min(2.6, self._zoom * step))
        self.update()

    def _project(self, lat_deg: float, lon_deg: float, r: float, cx: float, cy: float) -> tuple[float, float, float]:
        lat, lon = math.radians(lat_deg), math.radians(lon_deg)
        lat0, lon0 = math.radians(self._center_lat), math.radians(self._center_lon)
        dlon = lon - lon0
        cos_c = math.sin(lat0) * math.sin(lat) + math.cos(lat0) * math.cos(lat) * math.cos(dlon)
        x = cx + r * math.cos(lat) * math.sin(dlon)
        y = cy - r * (math.cos(lat0) * math.sin(lat) - math.sin(lat0) * math.cos(lat) * math.cos(dlon))
        return x, y, cos_c

    def _get_composited_sphere(self, sun_lat: float, sun_lon: float) -> QImage:
        n = 190 if self._dragging else 310
        key = (
            n, round(self._center_lat, 1), round(self._center_lon, 1),
            round(sun_lat, 1), round(sun_lon, 1),
            self._view_mode.value, self._basemap_ver,
            self._radar_ver if self._radar_enabled else -1,
            round(self._radar_opacity, 2), self._pal.bg,
        )
        if key == self._sphere_key and self._cached_sphere is not None:
            return self._cached_sphere

        lin = np.linspace(-1.0, 1.0, n, dtype=np.float32)
        xx, yy = np.meshgrid(lin, -lin)
        rr2 = xx * xx + yy * yy
        mask = rr2 <= 1.0
        zz = np.sqrt(np.maximum(0.0, 1.0 - rr2))

        lat0, lon0 = math.radians(self._center_lat), math.radians(self._center_lon)
        sin_lat = np.clip(zz * math.sin(lat0) + yy * math.cos(lat0), -1.0, 1.0)
        lat_rad = np.arcsin(sin_lat)
        cos_lat = np.sqrt(np.maximum(1e-8, 1.0 - sin_lat * sin_lat))
        lon_rad = (lon0 + np.arctan2(xx, zz * math.cos(lat0) - yy * math.sin(lat0)) + math.pi) % (2.0 * math.pi) - math.pi

        # Solar Lambertian shading
        nx, ny, nz = cos_lat * np.cos(lon_rad), cos_lat * np.sin(lon_rad), sin_lat
        slat, slon = math.radians(sun_lat), math.radians(sun_lon)
        ndotl = nx * (math.cos(slat) * math.cos(slon)) + ny * (math.cos(slat) * math.sin(slon)) + nz * math.sin(slat)
        day_w = np.clip((ndotl + 0.14) / 0.34, 0.0, 1.0)
        rim = np.power(np.clip(1.0 - zz, 0.0, 1.0), 3.0)

        # Web Mercator UV coordinates covering full planet latitude <= 85.05°
        merc_ok = (np.abs(lat_rad) <= MAX_MERC_RAD).astype(np.float32)
        u = ((lon_rad + np.pi) / (2.0 * np.pi)) % 1.0
        lat_c = np.clip(lat_rad, -MAX_MERC_RAD, MAX_MERC_RAD)
        v = (1.0 - np.log(np.tan(np.pi * 0.25 + lat_c * 0.5)) / np.pi) * 0.5

        if self._basemap_day is not None:
            bh, bw = self._basemap_day.shape[:2]
            bix = np.clip((u * bw).astype(np.int32), 0, bw - 1)
            biy = np.clip((v * bh).astype(np.int32), 0, bh - 1)
            day_rgb = self._basemap_day[biy, bix].astype(np.float32)

            if self._basemap_night is not None:
                nh, nw = self._basemap_night.shape[:2]
                nix = np.clip((u * nw).astype(np.int32), 0, nw - 1)
                niy = np.clip((v * nh).astype(np.int32), 0, nh - 1)
                night_src = self._basemap_night[niy, nix].astype(np.float32)
                night_rgb = day_rgb * 0.16 + night_src * 1.15
                shade = day_w[..., None]
                r_ch = night_rgb[..., 0] * (1.0 - shade[..., 0]) + day_rgb[..., 0] * shade[..., 0]
                g_ch = night_rgb[..., 1] * (1.0 - shade[..., 0]) + day_rgb[..., 1] * shade[..., 0]
                b_ch = night_rgb[..., 2] * (1.0 - shade[..., 0]) + day_rgb[..., 2] * shade[..., 0]
            else:
                shade = 0.42 + 0.58 * day_w
                r_ch = day_rgb[..., 0] * shade
                g_ch = day_rgb[..., 1] * shade
                b_ch = day_rgb[..., 2] * shade
        else:
            d_r, d_g, d_b = self._pal.globe_ocean_day
            n_r, n_g, n_b = self._pal.globe_ocean_night
            r_ch = n_r + (d_r - n_r) * day_w
            g_ch = n_g + (d_g - n_g) * day_w
            b_ch = n_b + (d_b - n_b) * day_w

        # Blend live RainViewer Doppler radar directly onto spherical surface
        if self._radar_enabled and self._radar_rgba is not None:
            rh, rw = self._radar_rgba.shape[:2]
            rix = np.clip((u * rw).astype(np.int32), 0, rw - 1)
            riy = np.clip((v * rh).astype(np.int32), 0, rh - 1)
            rad_px = self._radar_rgba[riy, rix].astype(np.float32)
            rad_a = (rad_px[..., 3] / 255.0) * np.float32(self._radar_opacity) * merc_ok
            r_ch = r_ch * (1.0 - rad_a) + rad_px[..., 0] * rad_a
            g_ch = g_ch * (1.0 - rad_a) + rad_px[..., 1] * rad_a
            b_ch = b_ch * (1.0 - rad_a) + rad_px[..., 2] * rad_a

        # Atmospheric Rayleigh rim glow
        a_r, a_g, a_b = self._pal.atmosphere
        r_ch += rim * a_r * 0.42
        g_ch += rim * a_g * 0.42
        b_ch += rim * a_b * 0.42

        rgba = np.zeros((n, n, 4), dtype=np.uint8)
        rgba[..., 0] = np.clip(np.where(mask, r_ch, 0.0), 0, 255).astype(np.uint8)
        rgba[..., 1] = np.clip(np.where(mask, g_ch, 0.0), 0, 255).astype(np.uint8)
        rgba[..., 2] = np.clip(np.where(mask, b_ch, 0.0), 0, 255).astype(np.uint8)
        rgba[..., 3] = np.where(mask, 255, 0).astype(np.uint8)

        img = QImage(rgba.tobytes(), n, n, n * 4, QImage.Format.Format_RGBA8888).copy()
        self._cached_sphere = img
        self._sphere_key = key
        return img

    def paintEvent(self, event: Any) -> None:
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)
        w, h = float(self.width()), float(self.height())
        painter.fillRect(self.rect(), QColor(self._pal.bg))

        cx, cy = w * 0.5, h * 0.51
        radius = min(w, h) * 0.40 * self._zoom
        frame = self._frame
        sun_lat = frame.celestial.sun_sub_lat if frame else 0.0
        sun_lon = frame.celestial.sun_sub_lon if frame else 0.0

        # 1. Atmospheric halo + textured sphere (includes projected Doppler radar)
        halo = QColor(*self._pal.atmosphere)
        halo.setAlpha(48)
        painter.setPen(QPen(halo, 6.0))
        painter.drawEllipse(QPointF(cx, cy), radius + 3.0, radius + 3.0)
        sphere_img = self._get_composited_sphere(sun_lat, sun_lon)
        painter.drawImage(QRectF(cx - radius, cy - radius, 2.0 * radius, 2.0 * radius), sphere_img)

        # 2. Graticules
        grat_col = QColor(self._pal.primary)
        grat_col.setAlpha(48 if self._basemap_day is None else 24)
        painter.setPen(QPen(grat_col, 0.9, Qt.PenStyle.DotLine))
        for lat_g in range(-60, 90, 30):
            seg: list[QPointF] = []
            for lon_g in range(-180, 185, 6):
                px, py, vis = self._project(lat_g, lon_g, radius, cx, cy)
                if vis >= 0.0:
                    seg.append(QPointF(px, py))
                else:
                    if len(seg) > 1:
                        painter.drawPolyline(QPolygonF(seg))
                    seg = []
            if len(seg) > 1:
                painter.drawPolyline(QPolygonF(seg))
        for lon_g in range(-180, 180, 30):
            seg = []
            for lat_g in range(-84, 88, 6):
                px, py, vis = self._project(lat_g, lon_g, radius, cx, cy)
                if vis >= 0.0:
                    seg.append(QPointF(px, py))
                else:
                    if len(seg) > 1:
                        painter.drawPolyline(QPolygonF(seg))
                    seg = []
            if len(seg) > 1:
                painter.drawPolyline(QPolygonF(seg))

        # 3. Coastlines
        if self._basemap_day is None:
            land_brush = QColor(self._pal.globe_land)
            land_brush.setAlpha(165)
            painter.setBrush(land_brush)
            painter.setPen(QPen(QColor(self._pal.secondary), 1.3))
        else:
            painter.setBrush(Qt.BrushStyle.NoBrush)
            edge = QColor(self._pal.primary)
            edge.setAlpha(70)
            painter.setPen(QPen(edge, 0.8))
        for poly in CONTINENTS:
            seg = []
            for lat_c, lon_c in poly:
                px, py, vis = self._project(lat_c, lon_c, radius, cx, cy)
                if vis >= -0.02:
                    seg.append(QPointF(px, py))
                else:
                    if len(seg) >= 2:
                        painter.drawPolyline(QPolygonF(seg))
                    seg = []
            if len(seg) >= 2:
                painter.drawPolyline(QPolygonF(seg))
        painter.setBrush(Qt.BrushStyle.NoBrush)

        # 4. Global 24-City Live Weather Markers plotted on the sphere
        hovered_city: tuple[CityWeather, float, float] | None = None
        if self._show_cities and frame is not None and frame.weather.global_cities:
            painter.setFont(QFont("DejaVu Sans Mono", 7, QFont.Weight.Bold))
            pulse = (frame.seq % 12) / 12.0
            for city in frame.weather.global_cities:
                px, py, vis = self._project(city.lat, city.lon, radius, cx, cy)
                if vis < 0.05:
                    continue
                col = temp_to_qcolor(city.temp_c)

                if city.precip_mm > 0.05:
                    ring_r = 6.0 + pulse * 14.0
                    ring_c = QColor("#00D4FF")
                    ring_c.setAlpha(int(210 * (1.0 - pulse)))
                    painter.setPen(QPen(ring_c, 1.8))
                    painter.drawEllipse(QPointF(px, py), ring_r, ring_r)

                ang_r = math.radians(city.wind_dir_deg)
                vec_len = min(18.0, 5.0 + city.wind_kmh * 0.25)
                wx = px + math.sin(ang_r) * vec_len
                wy = py - math.cos(ang_r) * vec_len
                painter.setPen(QPen(QColor(255, 255, 255, 175), 1.2))
                painter.drawLine(QPointF(px, py), QPointF(wx, wy))

                painter.setPen(QPen(QColor("#070A10"), 1.0))
                painter.setBrush(col)
                painter.drawEllipse(QPointF(px, py), 4.0, 4.0)

                _, tag = wmo_condition(city.weather_code)
                badge = f"{city.code} {city.temp_c:.0f}° {tag}"
                bw = 66
                bx, by = px + 6.0, py - 8.0
                painter.fillRect(QRectF(bx, by, bw, 13.0), QColor(6, 10, 18, 185))
                painter.setPen(col)
                painter.drawText(int(bx + 3), int(by + 10), badge)

                if self._hover_pos is not None:
                    d2 = (self._hover_pos.x() - px) ** 2 + (self._hover_pos.y() - py) ** 2
                    if d2 <= 256.0:
                        hovered_city = (city, px, py)

        # 5. Sub-solar, Sub-lunar markers & 12 satellites
        if frame is not None:
            painter.setFont(QFont("DejaVu Sans Mono", 7, QFont.Weight.Bold))
            sx, sy, s_vis = self._project(frame.celestial.sun_sub_lat, frame.celestial.sun_sub_lon, radius, cx, cy)
            if s_vis >= 0.0:
                painter.setPen(QPen(QColor(self._pal.warn), 2.0))
                painter.setBrush(QColor(self._pal.warn))
                painter.drawEllipse(QPointF(sx, sy), 5.5, 5.5)
                painter.drawText(int(sx + 7), int(sy + 4), "SUN")

            mx, my, m_vis = self._project(frame.celestial.moon_sub_lat, frame.celestial.moon_sub_lon, radius, cx, cy)
            if m_vis >= 0.0:
                painter.setPen(QPen(QColor("#DDE7F5"), 1.5))
                painter.setBrush(QColor("#DDE7F5"))
                painter.drawEllipse(QPointF(mx, my), 4.0, 4.0)
                painter.drawText(int(mx + 6), int(my + 4), "MOON")

            painter.setBrush(Qt.BrushStyle.NoBrush)
            for sat in frame.celestial.satellites:
                scale = 1.0 + min(0.26, sat.alt_km / 95000.0 + 0.04)
                px, py, vis = self._project(sat.lat_deg, sat.lon_deg, radius, cx, cy)
                ox, oy = cx + (px - cx) * scale, cy + (py - cy) * scale
                if vis < 0.0 and (ox - cx) ** 2 + (oy - cy) ** 2 < radius * radius:
                    continue
                if vis >= 0.0:
                    link = QColor(self._pal.primary)
                    link.setAlpha(95)
                    painter.setPen(QPen(link, 0.8, Qt.PenStyle.DashLine))
                    painter.drawLine(QPointF(px, py), QPointF(ox, oy))
                painter.setPen(QPen(QColor(self._pal.primary), 1.4))
                painter.drawRect(QRectF(ox - 2.0, oy - 2.0, 4.0, 4.0))

        # 6. Hover Tooltip Card for World Weather Stations
        if hovered_city is not None:
            city, hpx, hpy = hovered_city
            cond, _ = wmo_condition(city.weather_code)
            tx = min(w - 220.0, max(10.0, hpx + 14.0))
            ty = min(h - 90.0, max(36.0, hpy - 70.0))
            painter.fillRect(QRectF(tx, ty, 208.0, 74.0), QColor(8, 12, 22, 235))
            painter.setPen(QPen(QColor(self._pal.primary), 1.2))
            painter.drawRect(QRectF(tx, ty, 208.0, 74.0))
            painter.setFont(QFont("DejaVu Sans Mono", 8, QFont.Weight.Bold))
            painter.drawText(int(tx + 8), int(ty + 16), f"{city.name} ({city.code}) — {cond}")
            painter.setFont(QFont("DejaVu Sans Mono", 7))
            painter.setPen(QColor(self._pal.text))
            painter.drawText(int(tx + 8), int(ty + 32), f"Temp: {city.temp_c:+.1f}°C | RH: {city.humidity_pct:.0f}% | Clouds: {city.cloud_cover_pct:.0f}%")
            painter.drawText(int(tx + 8), int(ty + 46), f"Pressure: {city.pressure_hpa:.1f} hPa | Precip: {city.precip_mm:.2f} mm")
            painter.drawText(int(tx + 8), int(ty + 60), f"Wind: {city.wind_kmh:.1f} km/h @ {city.wind_dir_deg:.0f}°")

        # 7. Top HUD & Bottom Required Attribution Lines
        painter.setFont(QFont("DejaVu Sans Mono", 8, QFont.Weight.Bold))
        painter.setPen(QColor(self._pal.primary))
        if frame is not None:
            hud = (
                f"{self._view_mode.value.upper()}  |  {frame.celestial.source}  |  "
                f"RADAR: {'ON' if self._radar_enabled else 'OFF'} ({int(self._radar_opacity*100)}%)  |  "
                f"SUN {frame.celestial.sun_alt_deg:+.1f}°  MOON {frame.celestial.moon_alt_deg:+.1f}° ({frame.celestial.moon_illum_pct:.0f}%)"
            )
        else:
            hud = "Initializing global spherical display..."
        painter.drawText(10, 20, hud)

        painter.setFont(QFont("DejaVu Sans Mono", 7))
        painter.setPen(QColor(self._pal.muted))
        painter.drawText(10, int(h - 22), self._basemap_attr)
        painter.drawText(10, int(h - 9), self._radar_caption)


class SpectrumScopeWidget(QWidget):
    def __init__(self, palette: ThemePalette) -> None:
        super().__init__()
        self._pal = palette
        self._frame: TelemetryFrame | None = None
        self._history: collections.deque[float] = collections.deque(maxlen=120)
        self.setMinimumHeight(250)

    def set_palette(self, pal: ThemePalette) -> None:
        self._pal = pal
        self.update()

    def set_frame(self, frame: TelemetryFrame) -> None:
        self._frame = frame
        self._history.append(frame.dsp.stability_kf)
        self.update()

    def paintEvent(self, event: Any) -> None:
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)
        w, h = self.width(), self.height()
        p.fillRect(self.rect(), QColor(self._pal.panel))
        if self._frame is None:
            p.setPen(QColor(self._pal.muted))
            p.drawText(20, 30, "Awaiting DSP frames...")
            return

        mid_y = int(h * 0.48)
        raw, filt = self._frame.raw_wave[:360], self._frame.filt_wave[:360]
        p.setPen(QColor(self._pal.primary))
        p.setFont(QFont("DejaVu Sans Mono", 8, QFont.Weight.Bold))
        p.drawText(10, 16, "N01_YVR RAW (muted) vs SOS ZERO-PHASE FILTERED (cyan)")

        cy_top = mid_y * 0.56
        scale = max(0.35, float(np.max(np.abs(raw))) * 1.15)
        amp_h = mid_y * 0.34
        for arr, col, width in [(raw, QColor(self._pal.muted), 1.0), (filt, QColor(self._pal.primary), 1.6)]:
            pts = [QPointF(10.0 + (i / max(len(arr) - 1, 1)) * (w - 20.0), cy_top - (float(v) / scale) * amp_h) for i, v in enumerate(arr)]
            p.setPen(QPen(col, width))
            p.drawPolyline(QPolygonF(pts))

        p.setPen(QPen(QColor(self._pal.border), 1.0))
        p.drawLine(8, mid_y, w - 8, mid_y)
        p.setPen(QColor(self._pal.secondary))
        p.drawText(10, mid_y + 16, "WELCH PSD (0.5 - 45 Hz, log dB)  |  KALMAN STABILITY TREND")

        mask = (self._frame.psd_freqs >= 0.5) & (self._frame.psd_freqs <= 45.0)
        f_sub = self._frame.psd_freqs[mask]
        db = 10.0 * np.log10(np.maximum(self._frame.psd_power[mask], 1e-10))
        db_min, db_max = float(np.min(db)), max(float(np.min(db)) + 10.0, float(np.max(db)))
        top_psd, bot_psd = mid_y + 26, h - 20
        span_h, n_bins = max(20, bot_psd - top_psd), max(len(f_sub), 1)
        bar_w = max(2.0, (w - 24.0) / n_bins)
        for i, (fq, val) in enumerate(zip(f_sub, db)):
            bh = max(2.0, ((float(val) - db_min) / (db_max - db_min)) * span_h)
            x = 12.0 + (i / n_bins) * (w - 24.0)
            c = QColor("#3A86FF") if fq < 4 else (QColor("#8338EC") if fq < 8 else (QColor(self._pal.secondary) if fq < 13 else (QColor(self._pal.primary) if fq < 30 else QColor(self._pal.accent))))
            p.fillRect(QRectF(x, bot_psd - bh, max(1.5, bar_w - 0.8), bh), c)

        if len(self._history) > 2:
            hist = list(self._history)
            pts = [QPointF(w - 160.0 + (i / (len(hist) - 1)) * 145.0, top_psd + 36.0 - (v / 100.0) * 30.0) for i, v in enumerate(hist)]
            p.setPen(QPen(QColor(self._pal.warn), 1.6))
            p.drawPolyline(QPolygonF(pts))


class PLVMatrixWidget(QWidget):
    def __init__(self, palette: ThemePalette) -> None:
        super().__init__()
        self._pal = palette
        self._plv: np.ndarray | None = None
        self.setMinimumSize(320, 320)

    def set_palette(self, pal: ThemePalette) -> None:
        self._pal = pal
        self.update()

    def set_matrix(self, plv: np.ndarray) -> None:
        self._plv = plv
        self.update()

    def paintEvent(self, event: Any) -> None:
        p = QPainter(self)
        p.fillRect(self.rect(), QColor(self._pal.panel))
        if self._plv is None:
            return
        n = self._plv.shape[0]
        margin_l, margin_t = 58, 28
        cell = max(14.0, min((self.width() - margin_l - 12) / n, (self.height() - margin_t - 12) / n))
        p.setFont(QFont("DejaVu Sans Mono", 7))
        for i in range(n):
            p.setPen(QColor(self._pal.muted))
            p.drawText(6, int(margin_t + (i + 0.65) * cell), NODES_META[i][0][:6])
            for j in range(n):
                val = float(self._plv[i, j])
                col = QColor(int(20 + 235 * (val**1.4)), int(35 + 210 * val * (1.0 - 0.35 * val)), int(95 + 160 * (1.0 - val * 0.5)))
                rx, ry = margin_l + j * cell, margin_t + i * cell
                p.fillRect(QRectF(rx, ry, cell - 1.2, cell - 1.2), col)
                if cell >= 24.0:
                    p.setPen(QColor("#05070B" if val > 0.62 else "#EAEFF7"))
                    p.drawText(int(rx + 2), int(ry + cell * 0.63), f"{val:.2f}")
        p.setPen(QColor(self._pal.primary))
        p.setFont(QFont("DejaVu Sans Mono", 8, QFont.Weight.Bold))
        p.drawText(margin_l, 16, "12×12 HILBERT PHASE-LOCKING VALUE (PLV)")


# ---------------------------------------------------------------------------
# Main Workbench Window
# ---------------------------------------------------------------------------
class AeroOrbitalWorkbenchV61(QMainWindow):
    def __init__(self) -> None:
        super().__init__()
        self.setWindowTitle("Aero-Orbital Global Weather & Spherical Doppler Radar v6.1")
        self.resize(1460, 890)

        self._theme_mode = ThemeMode.CYBER_DARK
        self._palette = THEMES[self._theme_mode]
        self._latest_frame: TelemetryFrame | None = None
        self._ai_worker: GeminiBriefingWorker | None = None
        self._basemap_worker: BasemapLoaderWorker | None = None
        self._retired_workers: list[QThread] = []
        self._ai_accumulated = ""

        self.dsp = DSPEngine(fs=256.0, window_sec=4.0, n_channels=12)
        self.celestial = CelestialEngine(DEFAULT_OBS_LAT, DEFAULT_OBS_LON)
        self.store = TelemetryStore(DATA_DIR)

        # Create workers BEFORE _build_ui() so UI buttons can connect cleanly
        self.sim_worker = SimulationWorker(self.dsp, self.celestial, self.store, interval_ms=250)
        self.wx_worker = GlobalWeatherAndRadarWorker(DEFAULT_OBS_LAT, DEFAULT_OBS_LON)

        self._build_ui()
        self._apply_theme(self._theme_mode)

        self.sim_worker.frame_ready.connect(self._on_frame)
        self.wx_worker.weather_ready.connect(self._on_weather)
        self.wx_worker.radar_mosaic_ready.connect(self.globe.set_radar_mosaic)
        self.wx_worker.status_msg.connect(lambda m: self.statusBar().showMessage(m, 6000))

        self.sim_worker.start()
        self.wx_worker.start()

        self.statusBar().showMessage(
            f"Ready | Ephemeris: {self.celestial.mode_label} | MNE: {HAS_MNE} | GenAI SDK: {HAS_GENAI} | "
            "Hover any city on globe for live weather card"
        )

    def _build_ui(self) -> None:
        central = QWidget()
        self.setCentralWidget(central)
        root = QVBoxLayout(central)
        root.setContentsMargins(8, 6, 8, 6)
        root.setSpacing(5)

        # Create globe BEFORE connecting radar_chk / radar_op_sl / cities_chk
        self.globe = EarthRadarGlobeWidget(self._palette)

        # --- Row 1: Earth Display, Spherical Doppler & Keys ---
        earth_box = QGroupBox("Spherical Earth Display, Doppler Radar Overlay & Basemap Controls")
        elay = QHBoxLayout(earth_box)

        elay.addWidget(QLabel("Earth View:"))
        self.view_cb = QComboBox()
        for vm in EarthViewMode:
            self.view_cb.addItem(vm.value, vm)
        self.view_cb.currentIndexChanged.connect(self._on_view_changed)
        elay.addWidget(self.view_cb)

        self.radar_chk = QCheckBox("Doppler Radar")
        self.radar_chk.setChecked(True)
        self.radar_chk.toggled.connect(self.globe.set_radar_enabled)
        elay.addWidget(self.radar_chk)

        elay.addWidget(QLabel("Opacity:"))
        self.radar_op_sl = QSlider(Qt.Orientation.Horizontal)
        self.radar_op_sl.setRange(10, 100)
        self.radar_op_sl.setValue(78)
        self.radar_op_sl.setFixedWidth(85)
        self.radar_op_sl.valueChanged.connect(lambda v: self.globe.set_radar_opacity(v / 100.0))
        elay.addWidget(self.radar_op_sl)

        self.cities_chk = QCheckBox("24 Cities")
        self.cities_chk.setChecked(True)
        self.cities_chk.toggled.connect(self.globe.set_show_cities)
        elay.addWidget(self.cities_chk)

        elay.addWidget(QLabel("Theme:"))
        self.theme_cb = QComboBox()
        for mode in ThemeMode:
            self.theme_cb.addItem(mode.value, mode)
        self.theme_cb.currentIndexChanged.connect(lambda: self._apply_theme(self.theme_cb.currentData()))
        elay.addWidget(self.theme_cb)

        self.gmaps_key_edit = QLineEdit()
        self.gmaps_key_edit.setPlaceholderText("Google Maps Key (optional; blank=OSM fallback)")
        self.gmaps_key_edit.setEchoMode(QLineEdit.EchoMode.Password)
        self.gmaps_key_edit.setMaximumWidth(230)
        elay.addWidget(self.gmaps_key_edit)

        refresh_wx_btn = QPushButton("Refresh Radar & Wx")
        refresh_wx_btn.clicked.connect(self.wx_worker.trigger_refresh)
        elay.addWidget(refresh_wx_btn)

        root.addWidget(earth_box)

        # --- Row 2: DSP, Observer & Storage Controls ---
        ctrl_box = QGroupBox("DSP Filter, Observer GPS & Telemetry Integrity")
        clay = QHBoxLayout(ctrl_box)

        clay.addWidget(QLabel("Band:"))
        self.band_cb = QComboBox()
        self.band_cb.addItems(list(BANDPASS_PRESETS.keys()))
        self.band_cb.currentIndexChanged.connect(self._push_controls)
        clay.addWidget(self.band_cb)

        clay.addWidget(QLabel("Coupling:"))
        self.coupling_sl = QSlider(Qt.Orientation.Horizontal)
        self.coupling_sl.setRange(5, 98)
        self.coupling_sl.setValue(72)
        self.coupling_sl.setFixedWidth(85)
        self.coupling_sl.valueChanged.connect(self._push_controls)
        clay.addWidget(self.coupling_sl)

        clay.addWidget(QLabel("Hz:"))
        self.rhythm_sp = QDoubleSpinBox()
        self.rhythm_sp.setRange(1.0, 35.0)
        self.rhythm_sp.setValue(10.0)
        self.rhythm_sp.setSingleStep(0.5)
        self.rhythm_sp.valueChanged.connect(self._push_controls)
        clay.addWidget(self.rhythm_sp)

        clay.addWidget(QLabel("Lat:"))
        self.lat_sp = QDoubleSpinBox()
        self.lat_sp.setRange(-85.0, 85.0)
        self.lat_sp.setDecimals(4)
        self.lat_sp.setValue(DEFAULT_OBS_LAT)
        clay.addWidget(self.lat_sp)

        clay.addWidget(QLabel("Lon:"))
        self.lon_sp = QDoubleSpinBox()
        self.lon_sp.setRange(-180.0, 180.0)
        self.lon_sp.setDecimals(4)
        self.lon_sp.setValue(DEFAULT_OBS_LON)
        clay.addWidget(self.lon_sp)

        loc_btn = QPushButton("Set Loc")
        loc_btn.clicked.connect(self._apply_location)
        clay.addWidget(loc_btn)

        self.pause_btn = QPushButton("Pause")
        self.pause_btn.setCheckable(True)
        self.pause_btn.toggled.connect(self._toggle_pause)
        clay.addWidget(self.pause_btn)

        flush_btn = QPushButton("Flush + Verify .mccos")
        flush_btn.clicked.connect(self._flush_and_verify)
        clay.addWidget(flush_btn)

        root.addWidget(ctrl_box)

        # --- KPI Ribbon ---
        kpi_lay = QHBoxLayout()
        self.kpi_labels: dict[str, QLabel] = {}
        for key, title in [
            ("stab", "KF-Stab"), ("plv", "PLV"), ("coh", "Coh01"),
            ("ent", "Entropy"), ("wx", "Observer Wx"), ("cities", "World"), ("moon", "Lunar"),
        ]:
            lbl = QLabel(f"{title}: --")
            lbl.setFont(QFont("DejaVu Sans Mono", 9, QFont.Weight.Bold))
            self.kpi_labels[key] = lbl
            kpi_lay.addWidget(lbl)
        root.addLayout(kpi_lay)

        # --- Main Splitter ---
        splitter = QSplitter(Qt.Orientation.Horizontal)
        splitter.addWidget(self.globe)

        tabs = QTabWidget()

        # Tab 1: Global Weather Table (24 world cities)
        wx_wrap = QWidget()
        wx_lay = QVBoxLayout(wx_wrap)
        self.wx_table = QTableWidget(len(WORLD_CITIES), 7)
        self.wx_table.setHorizontalHeaderLabels(["Code", "City", "Temp °C", "hPa", "Wind km/h", "Precip mm", "Condition"])
        self.wx_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.wx_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.wx_table.setAlternatingRowColors(True)
        wx_lay.addWidget(self.wx_table)
        tabs.addTab(wx_wrap, "Global Weather (24)")

        # Tab 2: Gemini v3 350-word briefing terminal
        ai_wrap = QWidget()
        ai_lay = QVBoxLayout(ai_wrap)
        ai_top = QHBoxLayout()
        self.model_cb = QComboBox()
        self.model_cb.addItems(GEMINI_MODELS)
        ai_top.addWidget(QLabel("Model:"))
        ai_top.addWidget(self.model_cb)

        self.gemini_key_edit = QLineEdit()
        self.gemini_key_edit.setPlaceholderText("GEMINI_API_KEY (blank = env or 350w local heuristic)")
        self.gemini_key_edit.setEchoMode(QLineEdit.EchoMode.Password)
        ai_top.addWidget(self.gemini_key_edit)

        self.json_chk = QCheckBox("JSON Schema")
        ai_top.addWidget(self.json_chk)

        self.ai_btn = QPushButton("Run 350w Brief")
        self.ai_btn.clicked.connect(self._run_ai_brief)
        ai_top.addWidget(self.ai_btn)

        self.word_lbl = QLabel("Words: 0")
        self.word_lbl.setFont(QFont("DejaVu Sans Mono", 9, QFont.Weight.Bold))
        ai_top.addWidget(self.word_lbl)
        ai_lay.addLayout(ai_top)

        self.ai_log = QTextEdit()
        self.ai_log.setReadOnly(True)
        self.ai_log.setFont(QFont("DejaVu Sans Mono", 9))
        ai_lay.addWidget(self.ai_log)
        tabs.addTab(ai_wrap, "Gemini v3 (350w)")

        # Tab 3: DSP Scope
        self.scope = SpectrumScopeWidget(self._palette)
        tabs.addTab(self.scope, "DSP Scope & PSD")

        # Tab 4: 12x12 PLV Matrix
        self.plv_widget = PLVMatrixWidget(self._palette)
        tabs.addTab(self.plv_widget, "12×12 PLV Matrix")

        # Tab 5: Nodes & Satellites
        tbl_wrap = QWidget()
        tbl_lay = QVBoxLayout(tbl_wrap)
        self.node_table = QTableWidget(12, 4)
        self.node_table.setHorizontalHeaderLabels(["Node", "Lat", "Lon", "RMS"])
        self.node_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.node_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.sat_table = QTableWidget(12, 6)
        self.sat_table.setHorizontalHeaderLabels(["Vehicle", "Orbit", "Lat", "Lon", "Alt km", "El °"])
        self.sat_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.sat_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        tbl_lay.addWidget(QLabel("12 Harmonic Monitoring Nodes"))
        tbl_lay.addWidget(self.node_table)
        tbl_lay.addWidget(QLabel("12 Propagated Constellation Vehicles"))
        tbl_lay.addWidget(self.sat_table)
        tabs.addTab(tbl_wrap, "Nodes & Satellites")

        splitter.addWidget(tabs)
        splitter.setSizes([740, 700])
        root.addWidget(splitter, stretch=1)
        self.setStatusBar(QStatusBar())

    def _apply_theme(self, mode: ThemeMode) -> None:
        self._theme_mode = mode
        self._palette = THEMES[mode]
        self.setStyleSheet(build_qss(self._palette))
        self.globe.set_palette(self._palette)
        self.scope.set_palette(self._palette)
        self.plv_widget.set_palette(self._palette)

    def _prune_retired_workers(self) -> None:
        self._retired_workers = [w for w in self._retired_workers if w.isRunning()]

    def _on_view_changed(self) -> None:
        mode: EarthViewMode = self.view_cb.currentData()
        if mode == EarthViewMode.REGULAR:
            self.globe.set_view_mode(mode, clear_tex=True)
            self.statusBar().showMessage("Switched to Regular View (vector + solar terminator + Doppler radar)", 4000)
            return

        self.globe.set_view_mode(mode, clear_tex=False)
        self._prune_retired_workers()
        if self._basemap_worker is not None and self._basemap_worker.isRunning():
            # Keep previous QThread referenced until it exits cleanly
            self._retired_workers.append(self._basemap_worker)

        gmaps_key = self.gmaps_key_edit.text().strip() or os.getenv("GOOGLE_MAPS_API_KEY", "")
        worker = BasemapLoaderWorker(mode, gmaps_api_key=gmaps_key)
        worker.basemap_ready.connect(self._on_basemap_ready)
        worker.status_msg.connect(lambda m: self.statusBar().showMessage(m, 6000))
        worker.finished.connect(self._prune_retired_workers)
        self._basemap_worker = worker
        worker.start()

    def _on_basemap_ready(self, mode_label: str, day_rgb: np.ndarray, night_rgb: np.ndarray | None, attr: str) -> None:
        if self.view_cb.currentText() == mode_label:
            self.globe.set_basemap_mosaic(day_rgb, night_rgb, attr)
            self.statusBar().showMessage(f"Basemap active: {attr}", 5000)

    def _push_controls(self) -> None:
        lo, hi = BANDPASS_PRESETS[self.band_cb.currentText()]
        self.sim_worker.update_controls(self.coupling_sl.value() / 100.0, self.rhythm_sp.value(), lo, hi)

    def _apply_location(self) -> None:
        lat, lon = self.lat_sp.value(), self.lon_sp.value()
        self.celestial.set_observer(lat, lon)
        self.wx_worker.set_location(lat, lon)
        self.statusBar().showMessage(f"Observer updated to ({lat:.4f}, {lon:.4f})", 4000)

    def _toggle_pause(self, checked: bool) -> None:
        self.sim_worker.set_paused(checked)
        self.pause_btn.setText("Resume" if checked else "Pause")

    def _on_weather(self, snap: WeatherSnapshot) -> None:
        self.sim_worker.update_weather(snap)
        if snap.global_cities:
            for r, city in enumerate(snap.global_cities):
                cond, _ = wmo_condition(city.weather_code)
                self.wx_table.setItem(r, 0, QTableWidgetItem(city.code))
                self.wx_table.setItem(r, 1, QTableWidgetItem(city.name))
                t_item = QTableWidgetItem(f"{city.temp_c:+.1f}")
                t_item.setForeground(QBrush(temp_to_qcolor(city.temp_c)))
                self.wx_table.setItem(r, 2, t_item)
                self.wx_table.setItem(r, 3, QTableWidgetItem(f"{city.pressure_hpa:.1f}"))
                self.wx_table.setItem(r, 4, QTableWidgetItem(f"{city.wind_kmh:.1f}"))
                self.wx_table.setItem(r, 5, QTableWidgetItem(f"{city.precip_mm:.2f}"))
                self.wx_table.setItem(r, 6, QTableWidgetItem(cond))

    def _on_frame(self, frame: TelemetryFrame) -> None:
        self._latest_frame = frame
        self.globe.set_frame(frame)
        self.scope.set_frame(frame)
        self.plv_widget.set_matrix(frame.plv_matrix)

        self.kpi_labels["stab"].setText(f"KF-Stab: {frame.dsp.stability_kf:.1f}")
        self.kpi_labels["plv"].setText(f"PLV: {frame.dsp.mean_plv:.3f}")
        self.kpi_labels["coh"].setText(f"Coh01: {frame.dsp.coherence_01:.3f}")
        self.kpi_labels["ent"].setText(f"Ent: {frame.dsp.spectral_entropy:.3f}")
        self.kpi_labels["wx"].setText(f"Obs: {frame.weather.temp_c:.1f}°C/{frame.weather.pressure_hpa:.0f}hPa")
        self.kpi_labels["cities"].setText(f"World: {len(frame.weather.global_cities)}/24")
        self.kpi_labels["moon"].setText(f"Moon: {frame.celestial.moon_illum_pct:.0f}%")

        if frame.seq % 4 == 1:
            for r, (name, lat, lon) in enumerate(NODES_META):
                self.node_table.setItem(r, 0, QTableWidgetItem(name))
                self.node_table.setItem(r, 1, QTableWidgetItem(f"{lat:+.2f}"))
                self.node_table.setItem(r, 2, QTableWidgetItem(f"{lon:+.2f}"))
                self.node_table.setItem(r, 3, QTableWidgetItem(f"{frame.dsp.node_rms[r]:.4f}"))
            for r, sat in enumerate(frame.celestial.satellites):
                self.sat_table.setItem(r, 0, QTableWidgetItem(sat.sat_id))
                self.sat_table.setItem(r, 1, QTableWidgetItem(sat.orbit_type))
                self.sat_table.setItem(r, 2, QTableWidgetItem(f"{sat.lat_deg:+.2f}"))
                self.sat_table.setItem(r, 3, QTableWidgetItem(f"{sat.lon_deg:+.2f}"))
                self.sat_table.setItem(r, 4, QTableWidgetItem(f"{sat.alt_km:.0f}"))
                self.sat_table.setItem(r, 5, QTableWidgetItem(f"{sat.elevation_deg:+.1f}"))

    def _flush_and_verify(self) -> None:
        flushed = self.store.flush()
        _, _, summary = verify_mccos_file(self.store.mccos_path)
        QMessageBox.information(
            self, "Telemetry Flush & CRC32 Check",
            f"Flushed {flushed} pending frames.\nFile: {self.store.mccos_path}\n\n{summary}",
        )

    def _run_ai_brief(self) -> None:
        if self._latest_frame is None or (self._ai_worker is not None and self._ai_worker.isRunning()):
            return
        api_key = self.gemini_key_edit.text().strip() or os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY") or ""
        model_name = self.model_cb.currentText()
        self.ai_btn.setEnabled(False)
        self._ai_accumulated = ""
        self.word_lbl.setText("Words: ...")
        self.ai_log.setPlainText(f"[{dt.datetime.now().strftime('%H:%M:%S')}] Generating ~350-word brief ({model_name})...\n\n")
        self._ai_worker = GeminiBriefingWorker(
            api_key=api_key, model_name=model_name, frame=self._latest_frame,
            view_mode=self.view_cb.currentText(), structured_json=self.json_chk.isChecked(),
        )
        self._ai_worker.chunk_ready.connect(self._append_ai_chunk)
        self._ai_worker.finished_text.connect(self._on_ai_done)
        self._ai_worker.start()

    def _append_ai_chunk(self, text: str) -> None:
        self._ai_accumulated += text
        cursor = self.ai_log.textCursor()
        cursor.movePosition(QTextCursor.MoveOperation.End)
        cursor.insertText(text)
        self.ai_log.setTextCursor(cursor)
        self.word_lbl.setText(f"Words: {len(self._ai_accumulated.split())}")

    def _on_ai_done(self, model_label: str, full_text: str) -> None:
        self.ai_btn.setEnabled(True)
        wc = len(full_text.split())
        self.word_lbl.setText(f"Words: {wc}")
        self.store.save_briefing(model_label, full_text)
        self.statusBar().showMessage(f"Saved {wc}-word briefing ({model_label})", 6000)

    def closeEvent(self, event: Any) -> None:
        self.sim_worker.request_stop()
        self.wx_worker.request_stop()
        self.sim_worker.wait(3000)
        self.wx_worker.wait(3000)
        if self._basemap_worker is not None and self._basemap_worker.isRunning():
            self._basemap_worker.wait(2000)
        for worker in self._retired_workers:
            if worker.isRunning():
                worker.wait(1500)
        if self._ai_worker is not None and self._ai_worker.isRunning():
            self._ai_worker.wait(2500)
        self.store.close()
        event.accept()


def main() -> int:
    parser = argparse.ArgumentParser(description="Aero-Orbital Global Weather & Spherical Doppler Radar v6.1")
    parser.add_argument("--verify", type=Path, help="Verify CRC32 integrity of a .mccos binary telemetry file")
    args = parser.parse_args()
    if args.verify is not None:
        _, corrupt, msg = verify_mccos_file(args.verify)
        print(msg)
        return 0 if corrupt == 0 else 1

    app = QApplication(sys.argv)
    win = AeroOrbitalWorkbenchV61()
    win.show()
    return app.exec()


if __name__ == "__main__":
    raise SystemExit(main())
