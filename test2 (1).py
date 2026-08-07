#!/usr/bin/env python3
"""
╔═══════════════════════════════════════════════════════════════════════╗
║          AKSA MICROSTRUCTURE SCREENER  v2.0                           ║
║          Interdependency Scoring Matrix │ Market Microstructure       ║
║          Binance Spot + Futures (fapi)  │ Async  │ Telegram Alerts    ║
╠═══════════════════════════════════════════════════════════════════════╣
║  Engine    : Interdependency Scoring Matrix (0–100)                   ║
║  Variables : Rolling VWAP · CVD Spot · CVD Futures                    ║
║              Open Interest Momentum · Funding Rate                    ║
╠═══════════════════════════════════════════════════════════════════════╣
║  Scenarios:                                                           ║
║    A  → Organic Spot Accumulation     (max +40)  Healthy move         ║
║    B  → Speculative Futures Rally     (max +15)  Leverage-driven      ║
║    C  → Short Squeeze Fuel            (+25)      OI drops + neg FR    ║
║    D  → Exhaustion / Overleverage     (−35)      Long squeeze risk    ║
║    E  → Distribution / Reversion Trap (cap 30)   Spot distributing    ║
║                                                                       ║
║  NO lagging indicators (no ADX, no MACD). Pure microstructure.        ║
╚═══════════════════════════════════════════════════════════════════════╝

Install deps:
    pip install aiohttp pandas numpy

Run:
    python aksa_microstructure_screener_v2.py
"""

from __future__ import annotations

import asyncio
import ssl
import sys
import logging
import time
import warnings
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

import aiohttp
import numpy as np
import pandas as pd
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
warnings.filterwarnings("ignore")


# ═══════════════════════════════════════════════════════════════════════
# ⚙️  CONFIGURATION  ─ Edit values below
# ═══════════════════════════════════════════════════════════════════════
CONFIG: Dict = {
    # ── Telegram ─────────────────────────────────────────────────────────
    "TELEGRAM_TOKEN":   ":",
    "TELEGRAM_CHAT_ID": "",

    # ── 3-Cycle Settings ──────────────────────────────────────────────────
    # Setiap siklus punya batas koin dan minimum volume sendiri.
    # Koin dari siklus sebelumnya TIDAK akan muncul lagi.
    "CYCLES": [
        {"label": "Siklus 1 (Large Cap)",  "max_coins": 150, "min_volume": 10_000_000},
        {"label": "Siklus 2 (Mid Cap)",    "max_coins": 150, "min_volume":  5_000_000},
        {"label": "Siklus 3 (Small Cap)",  "max_coins": 150, "min_volume":  2_000_000},
    ],
    # Total pool yang di-fetch dari Binance sebelum dipartisi
    "TOTAL_POOL":         500,

    # ── Scan interval (berlaku untuk SETIAP siklus, bukan total) ─────────
    "SCAN_INTERVAL_MIN":  0.30,
    "MIN_SCORE":          70,

    # ── Lookback & Timeframe ──────────────────────────────────────────────
    "TIMEFRAME":          "15m",
    "LOOKBACK_N":         35,
    "FETCH_LIMIT":        55,

    # ── Threshold Scoring Matrix ──────────────────────────────────────────
    "VWAP_OVEREXT_PCT":   3.0,
    "VWAP_SIDEWAYS_PCT":  1.0,
    "OI_PARABOLIC_PCT":   10.0,
    "OI_SQUEEZE_PCT":    -2.0,
    "FR_OVERLEVERAGE":    0.0001,
    "FR_NEGATIVE":        0.0,
    "CVD_SPOT_FLAT":      5.0,

    # ── Concurrency & Network ─────────────────────────────────────────────
    "CONCURRENT_TASKS":   25,
    "REQUEST_TIMEOUT":    15,
    "MSG_DELAY":          0.6,
    "SSL_VERIFY":         False,
}
# ── In-memory FR Velocity Tracker (reset saat bot restart) ───────────
# Key: symbol, Value: FR dari scan sebelumnya
_FR_HISTORY: Dict[str, float] = {}
# ── API Base URLs ─────────────────────────────────────────────────────
SPOT_BASE    = "https://api.binance.com"
FUTURES_BASE = "https://fapi.binance.com"
TELEGRAM_API = "https://api.telegram.org"

# ── Grade scale ───────────────────────────────────────────────────────
GRADE_SCALE = [
    (85, "A+", "🔥 PRIME SIGNAL"),
    (70, "A",  "✅ STRONG SIGNAL"),
    (55, "B+", "🟡 DECENT SIGNAL"),
    (40, "B",  "📊 WATCH SIGNAL"),
    (25, "C",  "⚠️ WEAK SIGNAL"),
    (0,  "D",  "⚪ NO SIGNAL"),
]

# ── OI period mapping (timeframe → Binance OI period string) ─────────
OI_PERIOD_MAP = {
    "1m": "5m", "3m": "5m", "5m": "5m",
    "15m": "15m", "30m": "30m",
    "1h": "1h", "2h": "2h", "4h": "4h",
    "6h": "4h", "8h": "4h", "12h": "4h",
    "1d": "4h",
}


# ═══════════════════════════════════════════════════════════════════════
# 📋  LOGGING SETUP
# ═══════════════════════════════════════════════════════════════════════
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s │ %(levelname)-7s │ %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("aksa_v2.log", encoding="utf-8"),
    ],
)
log = logging.getLogger("AksaV2")


# ═══════════════════════════════════════════════════════════════════════
# 🔌  HTTP SESSION FACTORY
# ═══════════════════════════════════════════════════════════════════════
def _build_ssl_ctx() -> ssl.SSLContext:
    """Buat SSL context dengan opsi bypass untuk ISP Indonesia."""
    ctx = ssl.create_default_context()
    if not CONFIG["SSL_VERIFY"]:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        log.info("🔓 SSL verification disabled (ISP bypass mode)")
    return ctx


def create_session() -> aiohttp.ClientSession:
    """Buat aiohttp session dengan connector yang tepat."""
    connector = aiohttp.TCPConnector(
        ssl=_build_ssl_ctx(),
        limit=60,
        limit_per_host=10,
        ttl_dns_cache=300,
    )
    return aiohttp.ClientSession(connector=connector)


# ═══════════════════════════════════════════════════════════════════════
# 📥  ASYNC DATA FETCHERS
# ═══════════════════════════════════════════════════════════════════════
async def _get(
    session: aiohttp.ClientSession,
    url: str,
    params: Optional[Dict] = None,
) -> Optional[any]:
    """Generic async GET → JSON. Returns None on any error."""
    try:
        timeout = aiohttp.ClientTimeout(total=CONFIG["REQUEST_TIMEOUT"])
        async with session.get(url, params=params, timeout=timeout) as resp:
            if resp.status == 200:
                return await resp.json(content_type=None)
            log.debug(f"HTTP {resp.status} | {url} | params={params}")
            return None
    except asyncio.TimeoutError:
        log.debug(f"Timeout: {url}")
        return None
    except Exception as exc:
        log.debug(f"GET error [{url}]: {exc}")
        return None


async def fetch_full_symbol_pool(
    session: aiohttp.ClientSession,
) -> List[Tuple[str, float]]:
    """
    Fetch seluruh pool simbol dari Binance Futures.
    Return: list of (symbol, volume_24h_usd), sudah diurutkan volume DESC.
    Diambil hingga TOTAL_POOL koin teratas.
    """
    try:
        info = await _get(session, f"{FUTURES_BASE}/fapi/v1/exchangeInfo")
        if not info:
            return []

        perp_set = {
            s["symbol"]
            for s in info.get("symbols", [])
            if s.get("contractType") == "PERPETUAL"
            and s.get("quoteAsset") == "USDT"
            and s.get("status") == "TRADING"
        }

        tickers = await _get(session, f"{FUTURES_BASE}/fapi/v1/ticker/24hr")
        if not tickers:
            log.warning("Ticker tidak tersedia — pool kosong.")
            return []

        # Volume minimum absolut = volume floor siklus terkecil
        min_vol_global = min(c["min_volume"] for c in CONFIG["CYCLES"])

        pool = [
            (t["symbol"], float(t.get("quoteVolume", 0) or 0))
            for t in tickers
            if t["symbol"] in perp_set
            and float(t.get("quoteVolume", 0) or 0) >= min_vol_global
        ]
        pool.sort(key=lambda x: x[1], reverse=True)
        pool = pool[: CONFIG["TOTAL_POOL"]]

        log.info(
            f"📦 Pool fetched: {len(pool)} simbol "
            f"(min vol ${min_vol_global/1e6:.0f}M, max {CONFIG['TOTAL_POOL']} koin)"
        )
        return pool

    except Exception as exc:
        log.error(f"fetch_full_symbol_pool error: {exc}")
        return []


def partition_symbols(
    pool: List[Tuple[str, float]],
) -> List[List[str]]:
    """
    Partisi pool simbol menjadi 3 siklus tanpa overlap.

    Algoritma:
      - Pool sudah diurutkan volume DESC (terbesar duluan).
      - Siklus 1 ambil dari atas (volume >= min_vol_1), max N koin.
      - Siklus 2 ambil dari sisa (volume >= min_vol_2), max N koin.
      - Siklus 3 ambil dari sisa (volume >= min_vol_3), max N koin.
      - Koin yang sudah masuk siklus sebelumnya TIDAK bisa masuk lagi.

    Return: list of 3 list (masing-masing = simbol untuk satu siklus).
    """
    cycles_cfg  = CONFIG["CYCLES"]
    used        = set()
    partitions  = []

    for cfg in cycles_cfg:
        batch = []
        for sym, vol in pool:
            if sym in used:
                continue
            if vol < cfg["min_volume"]:
                continue
            batch.append(sym)
            if len(batch) >= cfg["max_coins"]:
                break

        for sym in batch:
            used.add(sym)

        partitions.append(batch)
        log.info(
            f"  📋 {cfg['label']}: {len(batch)} koin "
            f"(min vol ${cfg['min_volume']/1e6:.0f}M, max {cfg['max_coins']})"
        )

    total = sum(len(p) for p in partitions)
    log.info(f"  ✅ Total unik ter-partisi: {total} koin dari {len(pool)} pool")
    return partitions


async def fetch_futures_klines(
    session: aiohttp.ClientSession,
    symbol: str,
    interval: str,
    limit: int,
) -> Optional[pd.DataFrame]:
    """
    Ambil klines Binance Futures (fapi) beserta taker buy volume.
    Binance kline field index:
      [0] open_time  [1] open  [2] high  [3] low  [4] close
      [5] volume     [9] taker_buy_base_asset_volume
    """
    raw = await _get(
        session,
        f"{FUTURES_BASE}/fapi/v1/klines",
        {"symbol": symbol, "interval": interval, "limit": limit},
    )
    if not raw or len(raw) < 3:
        return None

    rows = []
    for k in raw:
        total_vol = float(k[5])
        taker_buy = float(k[9])
        rows.append(
            {
                "ts":             int(k[0]),
                "open":           float(k[1]),
                "high":           float(k[2]),
                "low":            float(k[3]),
                "close":          float(k[4]),
                "volume":         total_vol,
                "taker_buy_vol":  taker_buy,
                "taker_sell_vol": total_vol - taker_buy,
            }
        )
    return pd.DataFrame(rows)


async def fetch_spot_klines(
    session: aiohttp.ClientSession,
    symbol: str,
    interval: str,
    limit: int,
) -> Optional[pd.DataFrame]:
    """
    Ambil klines Binance SPOT beserta taker buy volume.
    Format kline identik dengan futures — field index sama.
    """
    raw = await _get(
        session,
        f"{SPOT_BASE}/api/v3/klines",
        {"symbol": symbol, "interval": interval, "limit": limit},
    )
    if not raw or len(raw) < 3:
        return None

    rows = []
    for k in raw:
        total_vol = float(k[5])
        taker_buy = float(k[9])
        rows.append(
            {
                "ts":             int(k[0]),
                "open":           float(k[1]),
                "high":           float(k[2]),
                "low":            float(k[3]),
                "close":          float(k[4]),
                "volume":         total_vol,
                "taker_buy_vol":  taker_buy,
                "taker_sell_vol": total_vol - taker_buy,
            }
        )
    return pd.DataFrame(rows)


async def fetch_funding_rate(
    session: aiohttp.ClientSession,
    symbol: str,
) -> Tuple[Optional[float], float]:
    """
    Ambil funding rate terkini dan hitung Spot-Futures Basis.

    Basis = (MarkPrice − IndexPrice) / IndexPrice × 100
      Basis > 0 → Futures lebih mahal dari Spot → leverage driven ⚠️
      Basis < 0 → Spot memimpin → organik ✅
      Basis ≈ 0 → netral

    premiumIndex endpoint menyediakan keduanya dalam 1 request:
      markPrice  = harga mark futures
      indexPrice = harga index spot (sangat dekat dengan spot aktual)

    Returns: (funding_rate, basis_pct)
    """
    data = await _get(
        session,
        f"{FUTURES_BASE}/fapi/v1/premiumIndex",
        {"symbol": symbol},
    )
    if not data:
        return None, 0.0
    try:
        fr         = float(data.get("lastFundingRate", 0) or 0)
        mark_price = float(data.get("markPrice", 0) or 0)
        idx_price  = float(data.get("indexPrice", 0) or 0)

        if idx_price > 0:
            basis_pct = (mark_price - idx_price) / idx_price * 100
        else:
            basis_pct = 0.0

        return fr, round(basis_pct, 4)
    except (ValueError, TypeError):
        return None, 0.0


async def fetch_oi_history(
    session: aiohttp.ClientSession,
    symbol: str,
    period: str,
    limit: int,
) -> Optional[List[float]]:
    """
    Ambil riwayat Open Interest dari Binance Futures.
    Mendukung period: 5m, 15m, 30m, 1h, 2h, 4h, 6h, 12h, 1d
    Return: list nilai OI dari lama → baru.
    """
    data = await _get(
        session,
        f"{FUTURES_BASE}/futures/data/openInterestHist",
        {"symbol": symbol, "period": period, "limit": limit},
    )
    if not data or len(data) < 2:
        return None
    try:
        return [float(r["sumOpenInterest"]) for r in data]
    except (KeyError, TypeError, ValueError):
        return None


# ═══════════════════════════════════════════════════════════════════════
# 📐  MICROSTRUCTURE INDICATORS
# ═══════════════════════════════════════════════════════════════════════
def calc_rolling_vwap(df: pd.DataFrame, n: int) -> Tuple[float, float]:
    """
    Rolling VWAP berbasis N candle terakhir.

        VWAP = Σ(TP_i × Vol_i) / Σ(Vol_i)
        TP   = (High + Low + Close) / 3   ← Typical Price

        D_vwap = (Price_current − VWAP) / VWAP × 100

    Returns: (vwap, d_vwap_pct)
      d_vwap > 0 → harga di atas VWAP (premium)
      d_vwap < 0 → harga di bawah VWAP (discount)
    """
    tail = df.tail(n).copy()
    typical_price = (tail["high"] + tail["low"] + tail["close"]) / 3
    total_vol = tail["volume"].sum()

    if total_vol == 0:
        return float(df["close"].iloc[-1]), 0.0

    vwap = float((typical_price * tail["volume"]).sum() / total_vol)
    price_now = float(df["close"].iloc[-1])

    if vwap == 0:
        return price_now, 0.0

    d_vwap = (price_now - vwap) / vwap * 100
    return round(vwap, 8), round(d_vwap, 4)


def calc_cvd_and_momentum(df: pd.DataFrame, n: int) -> Tuple[float, float]:
    """
    Hitung Cumulative Volume Delta (CVD) dan momentum perubahan-nya.

        CVD = Σ(TakerBuyVol_i − TakerSellVol_i)   dari candle ke-1 s/d N

    Momentum (ΔCVD):
        Split N candle menjadi dua paruh.
        CVD_past    = CVD dari paruh pertama (candle awal)
        CVD_current = CVD dari paruh kedua  (candle terbaru)
        ΔCVD = (CVD_current − CVD_past) / |CVD_past| × 100

        Nilai positif → tekanan beli semakin kuat
        Nilai negatif → tekanan jual semakin kuat

    Returns: (cvd_total, delta_cvd_pct)
    """
    tail  = df.tail(n).copy()
    delta = tail["taker_buy_vol"] - tail["taker_sell_vol"]
    cvd_total = float(delta.sum())

    half = max(1, n // 2)
    cvd_past    = float(delta.iloc[:half].sum())
    cvd_current = float(delta.iloc[half:].sum())

    # Normalisasi by total taker volume — stabil, tidak bisa meledak
    total_vol = float(tail["taker_buy_vol"].sum() + tail["taker_sell_vol"].sum())
    if total_vol < 1e-10:
        delta_cvd_pct = 0.0
    else:
        # Hasil range sekitar -100% s/d +100%
        delta_cvd_pct = (cvd_current - cvd_past) / total_vol * 100.0

    # Clamp ke rentang [-500, +500] agar tidak meledak
    delta_cvd_pct = max(-500.0, min(500.0, delta_cvd_pct))
    return round(cvd_total, 4), round(delta_cvd_pct, 2)


def calc_oi_momentum(oi_list: List[float]) -> float:
    """
    ΔOI = (OI_current − OI_past) / OI_past × 100

    OI_past    = nilai OI candle pertama dalam list
    OI_current = nilai OI candle terakhir

    Nilai positif → posisi terbuka bertambah (leverage naik)
    Nilai negatif → posisi terbuka berkurang (deleveraging)
    """
    if not oi_list or len(oi_list) < 2:
        return 0.0
    oi_past    = oi_list[0]
    oi_current = oi_list[-1]
    if oi_past == 0:
        return 0.0
    return round((oi_current - oi_past) / oi_past * 100, 4)


def calc_price_momentum(df: pd.DataFrame, n: int) -> float:
    """
    ΔPrice = (Price_current − Price_past) / Price_past × 100

    Price_past    = close candle ke-(len-N)
    Price_current = close candle terakhir
    """
    if len(df) < n + 1:
        n = len(df) - 1
    if n <= 0:
        return 0.0
    p_past    = float(df["close"].iloc[-n - 1])
    p_current = float(df["close"].iloc[-1])
    if p_past == 0:
        return 0.0
    return round((p_current - p_past) / p_past * 100, 4)
def calc_absorption(
    fut_df:         pd.DataFrame,
    delta_cvd_spot: float,
    delta_price:    float,
    n:              int,
) -> Tuple[float, str]:
    """
    Deteksi Absorption: CVD Spot naik tapi harga tidak bergerak.

    Fenomena ini terjadi ketika ada "iceberg" limit sell order raksasa
    yang secara diam-diam menyerap semua tekanan beli agresif (taker buy).
    Hasilnya CVD naik tapi harga stagnan — ini bukan akumulasi sehat,
    ini bisa jadi exhaustion atau jebakan sebelum reversal.

    Cara ukur:
      - CVD_spot naik signifikan (delta > threshold)
      - Tapi ΔPrice sangat kecil relatif terhadap ATR candle
      - Rasio price_move / ATR < 0.25 → harga bergerak < 25% dari normalnya

    Returns: (penalty_multiplier, description)
      penalty_multiplier: 0.40–1.0
        1.0  = tidak ada absorpsi
        0.4  = absorpsi sangat kuat → skor dipotong 60%
    """
    # ATR sederhana dari N candle (High − Low, bukan true range penuh)
    tail    = fut_df.tail(n).copy()
    hl_avg  = float((tail["high"] - tail["low"]).mean())
    price   = float(fut_df["close"].iloc[-1])
    atr_pct = (hl_avg / price * 100) if price > 0 else 0.5
    atr_pct = max(0.1, min(atr_pct, 10.0))

    # Syarat 1: CVD Spot naik cukup kuat (> 3% normalized)
    cvd_kuat = delta_cvd_spot > 3.0

    # Syarat 2: Harga hampir tidak kemana-mana relatif terhadap ATR
    price_vs_atr = abs(delta_price) / atr_pct if atr_pct > 0 else 1.0
    harga_stagnan = price_vs_atr < 0.40

    if cvd_kuat and harga_stagnan:
        # Kekuatan absorpsi: semakin besar CVD vs semakin kecil gerak harga
        strength = min(delta_cvd_spot / 8.0, 1.0)   # normalize 0–1
        penalty  = max(0.40, 1.0 - strength * 0.60)  # range 0.40–1.0
        desc = (
            f"🧱 Absorption: CVD Spot +{delta_cvd_spot:.1f}% "
            f"tapi harga hanya {delta_price:+.2f}% "
            f"({price_vs_atr:.2f}× ATR) — kemungkinan Iceberg Sell"
        )
        return round(penalty, 3), desc

    return 1.0, ""
def calc_volume_anomaly(df: pd.DataFrame, n: int) -> Tuple[float, str]:
    """
    Bandingkan volume candle terakhir vs rata-rata N candle sebelumnya.

    vol_ratio = vol_candle_terakhir / avg_vol_(n-1)_candle_sebelumnya

    Candle terakhir TIDAK dimasukkan ke rata-rata agar tidak bias diri sendiri.

    Returns: (vol_ratio, label)
    """
    if len(df) < n + 1:
        return 1.0, "─ Normal"

    tail     = df.tail(n + 1)
    last_vol = float(tail["volume"].iloc[-1])
    avg_vol  = float(tail["volume"].iloc[:-1].mean())

    if avg_vol < 1e-10:
        return 1.0, "─ Normal"

    ratio = last_vol / avg_vol

    if ratio >= 3.5:
        label = f"🔴🔴🔴🔴🔴 {ratio:.1f}x — EKSTREM"
    elif ratio >= 2.5:
        label = f"🔴🔴🔴🔴⚪ {ratio:.1f}x — Sangat Tinggi"
    elif ratio >= 1.5:
        label = f"🔴🔴🔴⚪⚪ {ratio:.1f}x — Elevated"
    elif ratio >= 0.8:
        label = f"⚪⚪⚪⚪⚪ {ratio:.1f}x — Normal"
    else:
        label = f"🔵 {ratio:.1f}x — Sepi / Low Vol"

    return round(ratio, 2), label

def calc_cvd_volume_consistency(
    delta_cvd_spot: float,
    vol_ratio:      float,
) -> Tuple[float, str]:
    """
    Cek apakah volume candle terakhir konsisten dengan CVD momentum.

    CVD dibangun dari akumulasi N candle. Tapi kalau candle terakhir
    volume-nya sangat sepi, berarti momentum yang terlihat di CVD
    sudah memudar — tidak ada lagi "uang baru" yang masuk sekarang.

    Sebaliknya kalau volume candle terakhir tinggi dan CVD juga naik,
    berarti momentum masih aktif dan terkonfirmasi.

    Contoh kasus:
      CVD +33% tapi vol 0.1x → sinyal lama, tidak ada konfirmasi baru
      CVD +33% tapi vol 2.5x → sinyal kuat dan masih aktif sekarang

    Returns: (consistency_multiplier, description)
      1.0+  = konsisten / volume mengkonfirmasi CVD
      < 1.0 = inkonsisten / momentum mungkin sudah memudar
    """
    # Hanya relevan jika CVD menunjukkan sinyal beli (positif)
    if delta_cvd_spot <= 0:
        return 1.0, ""

    if vol_ratio < 0.3:
        # Volume sangat sepi — momentum CVD hampir pasti sudah habis
        mult = 0.65
        desc = (
            f"⚠️ CVD-Vol Inconsistent: CVD +{delta_cvd_spot:.1f}% "
            f"tapi volume hanya {vol_ratio:.1f}x — momentum memudar"
        )
    elif vol_ratio < 0.5:
        # Volume sepi tapi tidak ekstrem
        mult = 0.80
        desc = (
            f"🟡 CVD-Vol Lemah: CVD +{delta_cvd_spot:.1f}% "
            f"dengan volume {vol_ratio:.1f}x — konfirmasi tipis"
        )
    elif vol_ratio < 0.8:
        # Sedikit di bawah normal — slight concern
        mult = 0.92
        desc = ""
    elif vol_ratio >= 2.0 and delta_cvd_spot > 5.0:
        # Volume tinggi + CVD kuat → momentum sangat aktif
        mult = 1.06
        desc = (
            f"✅ CVD-Vol Kuat: CVD +{delta_cvd_spot:.1f}% "
            f"dikonfirmasi volume {vol_ratio:.1f}x"
        )
    else:
        # Normal — tidak ada koreksi
        mult = 1.0
        desc = ""

    return round(mult, 3), desc


def calc_squeeze_stage(
    delta_oi:    float,
    funding_rate: float,
    delta_price: float,
) -> Tuple[str, str, float]:
    """
    Deteksi seberapa jauh squeeze sudah berlangsung.

    Logika:
      - Squeeze "fresh" jika OI baru mulai turun, FR masih negatif,
        dan harga belum naik terlalu jauh.
      - Squeeze "exhausted" jika OI sudah turun banyak, FR sudah balik
        positif, dan harga sudah naik kencang.

    Returns: (stage, description, fuel_remaining_pct)
      stage: "early" | "mid" | "late" | "exhausted" | "none"
      fuel_remaining_pct: estimasi % bahan bakar squeeze yang tersisa (0–100)
    """
    # Hanya relevan jika ada tanda squeeze
    if delta_oi >= 0 or delta_price <= 0:
        return "none", "─ Tidak ada squeeze aktif", 0.0

    # Skor komponen (masing-masing 0–1, lebih tinggi = lebih fresh)
    # 1. OI drop: semakin besar drop → squeeze lebih matang (sisa fuel berkurang)
    oi_drop_abs = abs(delta_oi)
    if oi_drop_abs < 2:
        oi_score = 0.9     # baru mulai
    elif oi_drop_abs < 5:
        oi_score = 0.65
    elif oi_drop_abs < 10:
        oi_score = 0.35
    else:
        oi_score = 0.1     # OI sudah habis terkuras

    # 2. Funding rate: masih negatif = masih ada shorts → fuel tersisa
    if funding_rate < -0.0010:
        fr_score = 1.0     # sangat negatif → banyak shorts tersisa
    elif funding_rate < -0.0003:
        fr_score = 0.75
    elif funding_rate < 0:
        fr_score = 0.5
    elif funding_rate < 0.0002:
        fr_score = 0.25    # FR sudah hampir netral
    else:
        fr_score = 0.05    # FR positif → shorts sudah tutup

    # 3. Price move: semakin besar kenaikan → lebih banyak shorts sudah dilikuidasi
    if delta_price < 1:
        price_score = 0.9
    elif delta_price < 3:
        price_score = 0.65
    elif delta_price < 6:
        price_score = 0.35
    else:
        price_score = 0.1

    fuel = (oi_score * 0.4 + fr_score * 0.35 + price_score * 0.25) * 100

    if fuel >= 70:
        stage = "early"
        desc  = f"🔫 Early Squeeze — Bahan bakar ~{fuel:.0f}% tersisa"
    elif fuel >= 45:
        stage = "mid"
        desc  = f"🔫 Mid Squeeze — Bahan bakar ~{fuel:.0f}% tersisa"
    elif fuel >= 20:
        stage = "late"
        desc  = f"⚠️ Late Squeeze — Hampir habis (~{fuel:.0f}%)"
    else:
        stage = "exhausted"
        desc  = f"💨 Squeeze Exhausted — Fuel ~{fuel:.0f}%, potensi reversal"

    return stage, desc, round(fuel, 1)


def calc_price_targets(
    price:      float,
    vwap:       float,
    d_vwap:     float,
    df:         "pd.DataFrame",
    n:          int,
    flags:      List[str],
    squeeze_stage: str,
) -> Dict:
    """
    Hitung target harga dan level invalidasi berdasarkan kondisi microstructure.

    ATR (Average True Range) dihitung dari N candle terakhir sebagai
    proxy volatilitas — menggantikan kebutuhan akan indikator eksternal.

        ATR_candle = max(High, Close_prev) − min(Low, Close_prev)
        ATR_avg    = mean(ATR_candle, N candle terakhir)
        ATR_pct    = ATR_avg / Price × 100

    Target dan stop diekspresikan dalam % dari harga saat ini.
    """
    # ── Hitung ATR sebagai proxy volatilitas ─────────────────────────
    tail      = df.tail(n + 1).copy()
    prev_close = tail["close"].shift(1)
    high_prevclose = pd.concat([tail["high"], prev_close], axis=1)
    low_prevclose  = pd.concat([tail["low"], prev_close], axis=1)
    true_range = high_prevclose.max(axis=1) - low_prevclose.min(axis=1)
    atr_pct = float(true_range.iloc[1:].mean() / price * 100)
    atr_pct = max(0.1, min(atr_pct, 10.0))  # clamp 0.1–10%

    targets: Dict = {
        "atr_pct":    round(atr_pct, 3),
        "target1":    None,
        "target2":    None,
        "invalidasi": None,
        "direction":  "NEUTRAL",
        "horizon":    "─",
        "rationale":  "─",
    }

    # ── Skenario A: Organic Accumulation ─────────────────────────────
    if "A" in flags and "E_DISTRIBUTION" not in flags:
        targets["direction"] = "BULLISH"
        targets["horizon"]   = "3–8 candle"

        if d_vwap < 0:
            # Harga di bawah VWAP → target pertama adalah VWAP itu sendiri
            t1 = vwap
            t2 = vwap * (1 + atr_pct / 100 * 1.5)
            targets["rationale"] = "Akumulasi dari discount — target mean reversion ke VWAP"
        else:
            # Harga sudah di atas VWAP → target ekstensi
            t1 = price * (1 + atr_pct / 100 * 1.2)
            t2 = price * (1 + atr_pct / 100 * 2.2)
            targets["rationale"] = "Akumulasi di atas VWAP — target ekstensi ATR"

        targets["target1"]    = round(t1, 6)
        targets["target2"]    = round(t2, 6)
        targets["invalidasi"] = round(price * (1 - atr_pct / 100 * 0.8), 6)

    # ── Skenario C: Short Squeeze ─────────────────────────────────────
    elif "C_SQUEEZE" in flags:
        targets["direction"] = "BULLISH"

        if squeeze_stage == "early":
            mult1, mult2       = 1.8, 3.2
            targets["horizon"] = "2–6 candle"
            targets["rationale"] = "Early squeeze — momentum belum puncak"
        elif squeeze_stage == "mid":
            mult1, mult2       = 1.2, 2.0
            targets["horizon"] = "2–4 candle"
            targets["rationale"] = "Mid squeeze — target lebih konservatif"
        else:
            mult1, mult2       = 0.6, 1.0
            targets["horizon"] = "1–2 candle"
            targets["rationale"] = "Late/exhausted squeeze — target sangat ketat, waspadai reversal"

        targets["target1"]    = round(price * (1 + atr_pct / 100 * mult1), 6)
        targets["target2"]    = round(price * (1 + atr_pct / 100 * mult2), 6)
        targets["invalidasi"] = round(price * (1 - atr_pct / 100 * 0.6), 6)

    # ── Skenario E: Distribution / Mean Reversion ─────────────────────
    elif "E_DISTRIBUTION" in flags:
        targets["direction"]  = "BEARISH / AVOID LONG"
        targets["horizon"]    = "2–5 candle"
        targets["rationale"]  = "Distribusi di level tinggi — target mean reversion ke VWAP"
        targets["target1"]    = round(vwap, 6)           # kembali ke VWAP
        targets["target2"]    = round(vwap * 0.985, 6)  # sedikit di bawah VWAP
        targets["invalidasi"] = round(price * 1.015, 6) # 1.5% di atas = sinyal invalid

    # ── Skenario B: Speculative ───────────────────────────────────────
    elif "B_SPECULATIVE" in flags:
        targets["direction"]  = "SPECULATIVE BULLISH ⚠️"
        targets["horizon"]    = "1–3 candle"
        targets["rationale"]  = "Futures-driven — target sempit, stop ketat"
        targets["target1"]    = round(price * (1 + atr_pct / 100 * 0.8), 6)
        targets["target2"]    = round(price * (1 + atr_pct / 100 * 1.4), 6)
        targets["invalidasi"] = round(price * (1 - atr_pct / 100 * 0.5), 6)

    return targets


# ═══════════════════════════════════════════════════════════════════════
# 🏆  CORE ENGINE: INTERDEPENDENCY SCORING MATRIX
# ═══════════════════════════════════════════════════════════════════════
def calculate_market_score(
    d_vwap:         float,
    delta_cvd_spot: float,
    delta_cvd_fut:  float,
    delta_oi:       float,
    delta_price:    float,
    funding_rate:   float,
    basis_pct:      float = 0.0,   # Spot-Futures basis
    fr_velocity:    float = 0.0,   # Kecepatan perubahan FR antar siklus
) -> Tuple[float, List[str], List[str]]:
    """
    Interdependency Scoring Matrix — Arsitektur Multiplicative.

    Tiga layer yang saling mempengaruhi:

      Layer 1 — Raw Signal Strength (kontinu -1 sampai +1)
        spot_dominance = CVD_spot / (|CVD_spot| + |CVD_fut| + ε)
        Mengukur seberapa dominan spot vs futures — TIDAK pernah on/off.

      Layer 2 — Context Quality Multipliers (0.1 sampai 1.5 per variabel)
        VWAP, OI, dan FR TIDAK menambah skor — mereka memodifikasi
        kepercayaan terhadap sinyal Layer 1. Ketiganya dikalikan satu sama lain.

      Layer 3 — Final Score
        raw_score = spot_dominance × 60  (range: -60 s/d +60)
        quality   = vwap_mod × oi_mod × fr_mod  (saling memperlemah/memperkuat)
        final     = clamp(raw_score × quality, 0, 100)

    Hasilnya selalu kontinu — tidak pernah bulat sempurna di angka tetap.
    """
    flags:    List[str] = []
    contexts: List[str] = []

    # ══════════════════════════════════════════════════════════════════
    # LAYER 1 — Raw Signal Strength
    # Spot dominance: seberapa besar spot menggerakkan pasar vs futures
    # Selalu kontinu, tidak pernah binary
    # ══════════════════════════════════════════════════════════════════
    eps            = 1e-6
    total_cvd_mag  = abs(delta_cvd_spot) + abs(delta_cvd_fut) + eps
    spot_dominance = delta_cvd_spot / total_cvd_mag
    # range: -1.0 (futures 100% dominan) sampai +1.0 (spot 100% dominan)

    # ── Basis Modifier (Layer 1 Refinement) ──────────────────────────
    # Basis positif besar → futures jauh lebih mahal dari spot → leverage driven
    # Basis negatif → spot memimpin → sinyal organik lebih valid
    if basis_pct > 0.3:
        spot_dominance *= 0.70
        contexts.append(f"⚠️ Basis +{basis_pct:.3f}% — Futures premium, leverage driven")
    elif basis_pct > 0.1:
        spot_dominance *= 0.85
    elif basis_pct < -0.05:
        spot_dominance *= 1.15   # spot memimpin → perkuat sinyal
    # basis netral (-0.05 s/d 0.1) → tidak ada modifikasi

    # Konfirmasi arah harga — spot accumulation tapi harga turun = sinyal lemah
    if delta_price > 1.5:
        price_conf = 1.2    # harga naik kuat → konfirmasi penuh
    elif delta_price > 0:
        price_conf = 1.0    # harga naik tipis → netral
    elif delta_price > -1.0:
        price_conf = 0.7    # harga sedikit turun → sinyal dilemahkan
    else:
        price_conf = 0.4    # harga turun kuat → sinyal sangat lemah

    # Raw score: range -72 sampai +72 (sebelum quality modifier)
    raw_score = spot_dominance * 60.0 * price_conf

    # ══════════════════════════════════════════════════════════════════
    # LAYER 2 — Context Quality Multipliers
    # Setiap modifier mengubah bobot sinyal, BUKAN menambah skor
    # ══════════════════════════════════════════════════════════════════

    # ── VWAP Modifier ────────────────────────────────────────────────
    # Akumulasi dekat/di bawah VWAP jauh lebih valid daripada di puncak
    abs_vwap = abs(d_vwap)
    if d_vwap < -CONFIG["VWAP_OVEREXT_PCT"]:
        # Harga di diskon besar → akumulasi dari support = sangat valid
        vwap_mod = 1.45
    elif d_vwap < 0:
        # Harga sedikit di bawah VWAP → akumulasi valid
        vwap_mod = 1.2
    elif abs_vwap <= CONFIG["VWAP_SIDEWAYS_PCT"]:
        # Harga dekat VWAP (sideways) → akumulasi terkonfirmasi
        vwap_mod = 1.1
    elif d_vwap <= CONFIG["VWAP_OVEREXT_PCT"]:
        # Sedikit di atas VWAP → mulai hati-hati
        vwap_mod = 0.85
    elif d_vwap <= 5.0:
        # Overextended → akumulasi di level tinggi mencurigakan
        vwap_mod = 0.5
        flags.append("E_DISTRIBUTION")
        contexts.append(f"E: Overextended +{d_vwap:.1f}% dari VWAP 🪤")
    else:
        # Sangat overextended → sinyal hampir tidak dipercaya
        vwap_mod = 0.2
        flags.append("E_DISTRIBUTION")
        contexts.append(f"E: Sangat Overextended +{d_vwap:.1f}% 🪤 BAHAYA")

    # ── OI Modifier ──────────────────────────────────────────────────
    # OI turun + harga naik → deleveraging organik (squeeze fuel) = diperkuat
    # OI naik parabolik → posisi menumpuk = risiko bantingan = dilemahkan
    if delta_oi < -5.0:
        # OI turun drastis → short squeeze besar sedang berlangsung
        oi_mod = 1.45
        flags.append("C_SQUEEZE")
        contexts.append(f"C: Squeeze Kuat — OI {delta_oi:+.1f}% 🔫")
    elif delta_oi < CONFIG["OI_SQUEEZE_PCT"]:
        # OI turun moderat → squeeze ringan
        oi_mod = 1.25
        if "C_SQUEEZE" not in flags:
            flags.append("C_SQUEEZE")
            contexts.append(f"C: Squeeze — OI {delta_oi:+.1f}% 🔫")
    elif delta_oi < 0:
        # OI turun sedikit → sedikit bullish
        oi_mod = 1.05
    elif delta_oi <= 4.0:
        # OI naik normal → netral, pasar sehat
        oi_mod = 1.0
    elif delta_oi <= CONFIG["OI_PARABOLIC_PCT"]:
        # OI naik cepat → leverage mulai menumpuk
        oi_mod = 0.72
    else:
        # OI parabolik → bom waktu leverage
        oi_mod = 0.3
        flags.append("D_EXHAUSTION")
        contexts.append(f"D: OI Parabolik {delta_oi:+.1f}% 💀 Overleverage")

    # ── Funding Rate Modifier ─────────────────────────────────────────
    # FR sangat negatif → market skeptis = squeeze fuel = diperkuat
    # FR sangat positif → too many longs = risiko bantingan = dilemahkan
    fr = funding_rate
    if fr < -0.0010:
        # FR sangat negatif → squeeze fuel ekstrem
        fr_mod = 1.4
        if "C_SQUEEZE" not in flags:
            flags.append("C_SQUEEZE")
        contexts.append(f"C: FR Sangat Negatif ({fr*100:+.4f}%) 🔫")
    elif fr < -0.0003:
        fr_mod = 1.2
    elif fr < CONFIG["FR_NEGATIVE"]:
        fr_mod = 1.08
    elif fr <= CONFIG["FR_OVERLEVERAGE"]:
        fr_mod = 1.0    # netral
    elif fr <= 0.0005:
        fr_mod = 0.82
    elif fr <= 0.0010:
        fr_mod = 0.6
        if "D_EXHAUSTION" not in flags:
            flags.append("D_EXHAUSTION")
            contexts.append(f"D: FR Tinggi ({fr*100:+.4f}%) 💀")
    else:
        # FR ekstrem → overleverage parah
        fr_mod = 0.35
        if "D_EXHAUSTION" not in flags:
            flags.append("D_EXHAUSTION")
        contexts.append(f"D: FR Ekstrem ({fr*100:+.4f}%) 💀 BAHAYA")
    # ── FR Velocity Modifier ──────────────────────────────────────────
    # FR naik cepat = FOMO akut, pasar menuju blow-off top
    # FR turun cepat (makin negatif) = shorts menumpuk, squeeze fuel bertambah
    if fr_velocity > 0.0003:
        # FR melonjak > 0.03% dalam satu siklus scan → puncak FOMO
        fr_mod *= 0.55
        contexts.append(
            f"💥 FR Velocity +{fr_velocity*100:.4f}%/siklus — "
            f"FOMO akut, potensi blow-off top"
        )
    elif fr_velocity > 0.0001:
        fr_mod *= 0.80
    elif fr_velocity < -0.0003:
        # FR makin negatif cepat → shorts baru masuk → squeeze fuel makin besar
        fr_mod *= 1.20
        contexts.append(
            f"🔫 FR Velocity {fr_velocity*100:.4f}%/siklus — "
            f"Shorts menumpuk, squeeze fuel bertambah"
        )
    elif fr_velocity < -0.0001:
        fr_mod *= 1.08

    # ══════════════════════════════════════════════════════════════════
    # LAYER 3 — Final Score
    # Ketiga modifier saling berinteraksi: satu modifier jelek
    # langsung menekan seluruh skor, meski modifier lain bagus
    # ══════════════════════════════════════════════════════════════════
    quality = vwap_mod * oi_mod * fr_mod
    quality = max(0.08, min(2.5, quality))  # clamp ekstrem

    final_score = raw_score * quality
    final_score = max(0.0, min(100.0, final_score))

    # ── Identifikasi skenario utama untuk konteks ─────────────────────
    if spot_dominance > 0.15 and raw_score > 0:
        flags.insert(0, "A")
        spot_pct = spot_dominance * 100
        contexts.insert(
            0,
            f"A: Spot Dominan {spot_pct:.0f}% "
            f"(quality×{quality:.2f} → {final_score:.1f}pts)"
        )
    elif spot_dominance < -0.15 and delta_price > 0:
        flags.append("B_SPECULATIVE")
        fut_pct = abs(spot_dominance) * 100
        contexts.append(
            f"B: Futures Memimpin {fut_pct:.0f}% ⚠️ Speculative"
        )

    return round(final_score, 1), flags, contexts


# ═══════════════════════════════════════════════════════════════════════
# 🎯  GRADE SYSTEM
# ═══════════════════════════════════════════════════════════════════════
def get_grade(score: float) -> Tuple[str, str]:
    """Convert skor 0–100 ke (grade_letter, display_label)."""
    for threshold, grade, label in GRADE_SCALE:
        if score >= threshold:
            return grade, label
    return "D", "⚪ NO SIGNAL"


def _scenario_summary(flags: List[str]) -> str:
    """Buat ringkasan emoji dari skenario aktif."""
    parts = []
    if "A"              in flags: parts.append("🟢 Spot Accum")
    if "B_SPECULATIVE"  in flags: parts.append("🟡 Spec Rally")
    if "C_SQUEEZE"      in flags: parts.append("🔫 Squeeze")
    if "D_EXHAUSTION"   in flags: parts.append("💀 Overleveraged")
    if "E_DISTRIBUTION" in flags: parts.append("🪤 Distribution")
    return " │ ".join(parts) if parts else "─ Neutral"


# ═══════════════════════════════════════════════════════════════════════
# 📤  TELEGRAM NOTIFIER
# ═══════════════════════════════════════════════════════════════════════
async def send_telegram(
    session: aiohttp.ClientSession,
    message: str,
) -> bool:
    """Kirim pesan HTML ke Telegram chat/group yang dikonfigurasi."""
    url = f"{TELEGRAM_API}/bot{CONFIG['TELEGRAM_TOKEN']}/sendMessage"
    try:
        timeout = aiohttp.ClientTimeout(total=15)
        async with session.post(
            url,
            json={
                "chat_id":    CONFIG["TELEGRAM_CHAT_ID"],
                "text":       message,
                "parse_mode": "HTML",
            },
            timeout=timeout,
        ) as resp:
            ok = resp.status == 200
            if not ok:
                body = await resp.text()
                log.warning(f"Telegram HTTP {resp.status}: {body[:120]}")
            return ok
    except Exception as exc:
        log.error(f"send_telegram error: {exc}")
        return False


def build_telegram_message(r: Dict) -> str:
    """
    Format pesan Telegram untuk satu koin.
    Menggunakan HTML parse_mode.
    """
    sym     = r["symbol"].replace("USDT", "")
    now     = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    fr      = r["funding_rate"]
    fr_str  = f"{fr * 100:+.4f}%" if fr is not None else "N/A"

    # VWAP distance label
    if r["d_vwap"] > CONFIG["VWAP_OVEREXT_PCT"]:
        vwap_lbl = f"<b>{r['d_vwap']:+.2f}%</b> di atas ⚠️ Overextended"
    elif r["d_vwap"] < -CONFIG["VWAP_OVEREXT_PCT"]:
        vwap_lbl = f"<b>{r['d_vwap']:+.2f}%</b> di bawah 💡 Diskon"
    else:
        vwap_lbl = f"{r['d_vwap']:+.2f}% (dekat VWAP)"

    # CVD arrows
    def _arrow(v: float) -> str:
        return "🟢▲" if v > 0 else ("🔴▼" if v < 0 else "⚪─")

    # OI interpretation
    oi_context = ""
    if r["delta_oi"] > CONFIG["OI_PARABOLIC_PCT"]:
        oi_context = " ⚠️ Parabolic"
    elif r["delta_oi"] < CONFIG["OI_SQUEEZE_PCT"]:
        oi_context = " 🔫 Deleveraging"

    # FR interpretation
    fr_context = ""
    if fr is not None:
        if fr > CONFIG["FR_OVERLEVERAGE"]:
            fr_context = " 💀 Overleverage"
        elif fr < CONFIG["FR_NEGATIVE"]:
            fr_context = " 🔫 Squeeze Fuel"

    # Peringatan tambahan dari skenario
    warnings_lines = []
    if "B_SPECULATIVE" in r["flags"] and "A" not in r["flags"]:
        warnings_lines.append(
            "⚠️ <b>SPECULATIVE MOVE</b> — Digerakkan leverage, "
            "tidak ada konfirmasi dari Spot"
        )
    if "E_DISTRIBUTION" in r["flags"]:
        warnings_lines.append(
            "🪤 <b>DISTRIBUTION TRAP</b> — "
            "Spot sedang distribusi di level tinggi. ABAIKAN sinyal LONG."
        )
    if "D_EXHAUSTION" in r["flags"]:
        warnings_lines.append(
            "💀 <b>OVERLEVERAGE DETECTED</b> — "
            "Risiko Long Squeeze sangat tinggi."
        )

    warnings_block = (
        "\n" + "\n".join(warnings_lines) if warnings_lines else ""
    )

    # Context ringkasan
    ctx_str = (
        "\n".join(f"  • {c}" for c in r["contexts"])
        if r["contexts"]
        else "  • Neutral — tidak ada skenario aktif"
    )

    # Spot data availability note
    spot_note = (
        ""
        if r["spot_available"]
        else "\n⚠️ <i>Spot data tidak tersedia (perp-only / listing baru)</i>"
    )

    lines = [
        f"<b>{r['grade_label']}</b>",
        "",
        f"<b>📌 #{sym}USDT</b>  │  <code>${r['price']:,.5g}</code>",
        f"⏰ {now}",
        "─" * 34,
        f"<b>🏆 SCORE   {r['score']:.1f} / 100   [ {r['grade']} ]</b>",
        "",
        "<b>🔍 Market Context:</b>",
        ctx_str,
        warnings_block,
        "─" * 34,
        "",
        "<b>📊 MICROSTRUCTURE BREAKDOWN</b>",
        f"💹 ΔPrice      :  <code>{r['delta_price']:+.2f}%</code>",
        f"📏 VWAP Dist   :  {vwap_lbl}",
        f"   VWAP        :  <code>${r['vwap']:,.5g}</code>",
        f"🟢 ΔCVD Spot   :  {_arrow(r['delta_cvd_spot'])} <code>{r['delta_cvd_spot']:+.1f}%</code>",
        f"🟡 ΔCVD Futures:  {_arrow(r['delta_cvd_fut'])} <code>{r['delta_cvd_fut']:+.1f}%</code>",
        f"📈 ΔOpen Int   :  <code>{r['delta_oi']:+.2f}%</code>{oi_context}",
        f"💸 Funding Rate:  <code>{fr_str}</code>{fr_context}",
        f"📡 Basis F-S    :  <code>{r.get('basis_pct', 0):+.4f}%</code>"
        + (" ⚠️ Futures Premium" if r.get('basis_pct', 0) > 0.1 else
           " ✅ Spot Leads" if r.get('basis_pct', 0) < -0.05 else " Netral"),
        f"⚡ FR Velocity  :  <code>{r.get('fr_velocity', 0)*100:+.5f}%</code>"
        + (" 💥 Naik Cepat!" if r.get('fr_velocity', 0) > 0.0003 else
           " 🔫 Turun Cepat" if r.get('fr_velocity', 0) < -0.0003 else ""),
        "─" * 34,
        f"🎯 Signals     :  {_scenario_summary(r['flags'])}",
        spot_note,
        "",
        f"<i>⚡ TF: {CONFIG['TIMEFRAME']} │ Lookback: {CONFIG['LOOKBACK_N']} candles</i>",
    ]

    # ── FORECAST BLOCK ────────────────────────────────────────────────
    tgt = r.get("targets", {})
    if tgt and tgt.get("direction", "NEUTRAL") != "NEUTRAL":

        def _fmt_price(p):
            if p is None: return "─"
            return f"${p:,.5g}"

        def _fmt_pct(current, target):
            if target is None: return ""
            pct = (target - current) / current * 100
            return f"  ({pct:+.2f}%)"

        sq_desc  = r.get("squeeze_desc", "")
        sq_fuel  = r.get("squeeze_fuel", 0)
        sq_stage = r.get("squeeze_stage", "none")

        forecast_lines = [
            "",
            "─" * 34,
            "<b>📡 FORECAST</b>",
            f"🧭 Arah      : <b>{tgt['direction']}</b>",
            f"⏳ Horizon   : {tgt['horizon']}",
        ]

        if sq_stage != "none":
            fuel_bar = "█" * int(sq_fuel / 20) + "░" * (5 - int(sq_fuel / 20))
            forecast_lines.append(
                f"🔫 Squeeze   : [{fuel_bar}] {sq_fuel:.0f}% fuel"
            )
            forecast_lines.append(f"   {sq_desc}")

        t1 = tgt.get("target1")
        t2 = tgt.get("target2")
        iv = tgt.get("invalidasi")
        pr = r["price"]

        forecast_lines += [
            f"🏹 Target 1  : <code>{_fmt_price(t1)}</code>{_fmt_pct(pr, t1)}",
            f"🏹 Target 2  : <code>{_fmt_price(t2)}</code>{_fmt_pct(pr, t2)}",
            f"🛑 Invalidasi: <code>{_fmt_price(iv)}</code>{_fmt_pct(pr, iv)}",
            f"📐 ATR       : {tgt['atr_pct']:.2f}%",
            f"<i>💡 {tgt['rationale']}</i>",
            "",
            f"📊 Volume    : {r.get('vol_label', '─')}",
            f"🔗 CVD-Vol   : "
            + ("✅ Konsisten" if r.get("cvd_vol_mult", 1.0) >= 1.0
               else f"⚠️ Penalty ×{r.get('cvd_vol_mult', 1.0):.2f}"),
        ]

        lines += forecast_lines

    lines.append(f"<i>⚡ TF: {CONFIG['TIMEFRAME']} │ Lookback: {CONFIG['LOOKBACK_N']} candles</i>")
    return "\n".join(lines)


def build_startup_message() -> str:
    cycle_lines = "\n".join(
        f"  {i+1}. {c['label']}: max {c['max_coins']} koin, "
        f"min vol ${c['min_volume']/1e6:.0f}M"
        for i, c in enumerate(CONFIG["CYCLES"])
    )
    return (
        "🤖 <b>AKSA Microstructure Screener v2.0 aktif!</b>\n\n"
        "📐 Engine  : <b>Interdependency Scoring Matrix</b>\n"
        "📡 Data    : Spot CVD + Futures CVD + OI + FR + VWAP\n"
        f"⏱ Interval: <b>{CONFIG['SCAN_INTERVAL_MIN']} menit per siklus</b>\n"
        f"🎯 Min Score: <b>{CONFIG['MIN_SCORE']}/100</b>\n\n"
        f"<b>🔄 Sistem 3 Siklus:</b>\n{cycle_lines}\n\n"
        "<b>Skenario Aktif:</b>\n"
        "  🟢 A — Organic Spot Accumulation (max +40)\n"
        "  🟡 B — Speculative Futures Rally  (max +15)\n"
        "  🔫 C — Short Squeeze Fuel         (+25)\n"
        "  💀 D — Exhaustion Penalty         (−35)\n"
        "  🪤 E — Distribution Trap          (cap 30)"
    )


# ═══════════════════════════════════════════════════════════════════════
# 🔍  SINGLE-COIN SCANNER  (async)
# ═══════════════════════════════════════════════════════════════════════
async def scan_coin(
    session:   aiohttp.ClientSession,
    symbol:    str,
    semaphore: asyncio.Semaphore,
) -> Optional[Dict]:
    """
    Pipeline analisis lengkap untuk satu simbol.
    Semua HTTP call dijalankan secara paralel (asyncio.gather).
    Return: dict hasil, atau None jika data tidak cukup.
    """
    async with semaphore:
        tf      = CONFIG["TIMEFRAME"]
        limit   = CONFIG["FETCH_LIMIT"]
        N       = CONFIG["LOOKBACK_N"]
        oi_per  = OI_PERIOD_MAP.get(tf, "15m")

        try:
            # ── Ambil semua data secara paralel ────────────────────────
            fut_df, spot_df, funding_data, oi_hist = await asyncio.gather(
                fetch_futures_klines(session, symbol, tf, limit),
                fetch_spot_klines(session, symbol, tf, limit),
                fetch_funding_rate(session, symbol),
                fetch_oi_history(session, symbol, oi_per, N + 5),
                return_exceptions=False,
            )
            # Unpack tuple (fr, basis_pct) dari fetch_funding_rate
            if funding_data and isinstance(funding_data, tuple):
                _raw_fr, basis_pct = funding_data
            else:
                _raw_fr, basis_pct = None, 0.0

            # ── Validasi data minimal ──────────────────────────────────
            if fut_df is None or len(fut_df) < N + 2:
                return None   # data futures tidak cukup → skip

            current_price = float(fut_df["close"].iloc[-1])

            # ── Rolling VWAP ───────────────────────────────────────────
            vwap, d_vwap = calc_rolling_vwap(fut_df, N)

            # ── CVD Futures ────────────────────────────────────────────
            _, delta_cvd_fut = calc_cvd_and_momentum(fut_df, N)

            # ── CVD Spot ───────────────────────────────────────────────
            spot_available = spot_df is not None and len(spot_df) >= N + 2
            if spot_available:
                _, delta_cvd_spot = calc_cvd_and_momentum(spot_df, N)
            else:
                # Spot tidak tersedia (perp-only atau listing baru)
                # Asumsikan nol — skenario A tidak akan aktif tanpa spot data
                delta_cvd_spot = 0.0

            # ── OI Momentum ────────────────────────────────────────────
            delta_oi = calc_oi_momentum(oi_hist) if oi_hist else 0.0

            # ── Price Momentum ─────────────────────────────────────────
            delta_price = calc_price_momentum(fut_df, N)

            # ── Funding Rate & Velocity ────────────────────────────────
            fr = _raw_fr if _raw_fr is not None else 0.0

            # FR Velocity: selisih FR sekarang vs FR scan sebelumnya
            _prev_fr   = _FR_HISTORY.get(symbol, fr)
            fr_velocity = fr - _prev_fr
            _FR_HISTORY[symbol] = fr   # simpan untuk siklus berikutnya

            # ── SCORING MATRIX ─────────────────────────────────────────
            score, flags, contexts = calculate_market_score(
                d_vwap         = d_vwap,
                delta_cvd_spot = delta_cvd_spot,
                delta_cvd_fut  = delta_cvd_fut,
                delta_oi       = delta_oi,
                delta_price    = delta_price,
                funding_rate   = fr,
                basis_pct      = basis_pct,
                fr_velocity    = fr_velocity,
            )

            # ── FORECAST ENGINE ────────────────────────────────────────
            vol_ratio, vol_label = calc_volume_anomaly(fut_df, N)

            # ── ABSORPTION DETECTION ───────────────────────────────────
            absorption_penalty, absorption_desc = calc_absorption(
                fut_df         = fut_df,
                delta_cvd_spot = delta_cvd_spot,
                delta_price    = delta_price,
                n              = N,
            )
            if absorption_penalty < 1.0:
                score = round(score * absorption_penalty, 1)
                contexts.append(absorption_desc)
                flags.append("ABSORPTION")
                
            # ── CVD-VOLUME CONSISTENCY ─────────────────────────────────
            cvd_vol_mult, cvd_vol_desc = calc_cvd_volume_consistency(
                delta_cvd_spot = delta_cvd_spot,
                vol_ratio      = vol_ratio,
            )
            if cvd_vol_mult != 1.0:
                score = round(min(100.0, score * cvd_vol_mult), 1)
            if cvd_vol_desc:
                contexts.append(cvd_vol_desc)

            squeeze_stage, squeeze_desc, squeeze_fuel = calc_squeeze_stage(
                delta_oi    = delta_oi,
                funding_rate = fr,
                delta_price = delta_price,
            )

            targets = calc_price_targets(
                price         = current_price,
                vwap          = vwap,
                d_vwap        = d_vwap,
                df            = fut_df,
                n             = N,
                flags         = flags,
                squeeze_stage = squeeze_stage,
            )

            # Volume anomaly langsung memodifikasi skor akhir
            # Sinyal kuat + volume sepi = kurang konvinsif
            # Sinyal kuat + volume anomali = lebih dipercaya
            if vol_ratio >= 2.5:
                vol_multiplier = 1.10   # +10% kepercayaan
            elif vol_ratio >= 1.5:
                vol_multiplier = 1.04
            elif vol_ratio >= 0.8:
                vol_multiplier = 1.0    # netral
            else:
                vol_multiplier = 0.88   # volume sepi → kurangi kepercayaan
            score = round(min(100.0, score * vol_multiplier), 1)

            grade, grade_label = get_grade(score)
            
            return {
                "symbol":         symbol,
                "price":          current_price,
                "vwap":           vwap,
                "d_vwap":         d_vwap,
                "delta_cvd_spot": delta_cvd_spot,
                "delta_cvd_fut":  delta_cvd_fut,
                "delta_oi":       delta_oi,
                "delta_price":    delta_price,
                "funding_rate":   fr,
                "score":          score,
                "grade":          grade,
                "grade_label":    grade_label,
                "flags":          flags,
                "contexts":       contexts,
                "spot_available":    spot_available,
                "basis_pct":         basis_pct,
                "fr_velocity":       fr_velocity,
                "absorption_penalty": absorption_penalty,
                # ── forecast fields ────────────────────────────────────
                "vol_ratio":      vol_ratio,
                "vol_label":      vol_label,
                "squeeze_stage":  squeeze_stage,
                "squeeze_desc":   squeeze_desc,
                "squeeze_fuel":   squeeze_fuel,
                "targets":        targets,
            }
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.info(f"scan_coin [{symbol}] error: {exc}")
            return None


# ═══════════════════════════════════════════════════════════════════════
# 🔁  MAIN SCAN CYCLE
# ═══════════════════════════════════════════════════════════════════════
async def run_scan_batch(
    session: aiohttp.ClientSession,
    symbols: List[str],
    cycle_label: str = "",
) -> None:
    t_start = time.time()
    log.info("═" * 60)
    log.info(f"  🔍 {cycle_label} — {len(symbols)} koin")
    log.info("═" * 60)

    if not symbols:
        log.warning("Batch kosong — skip.")
        return

    semaphore = asyncio.Semaphore(CONFIG["CONCURRENT_TASKS"])
    tasks     = [scan_coin(session, sym, semaphore) for sym in symbols]

    # Jalankan semua scan secara paralel
    raw_results = await asyncio.gather(*tasks, return_exceptions=True)

    results = []
    errors  = 0
    for r in raw_results:
        if isinstance(r, Exception):
            errors += 1
        elif r is not None:
            results.append(r)

    # Filter koin yang lolos threshold minimum
    alerts = [r for r in results if r["score"] >= CONFIG["MIN_SCORE"]]
    alerts.sort(key=lambda x: x["score"], reverse=True)

    t_elapsed = time.time() - t_start
    log.info("═" * 60)
    log.info(
        f"  ✅ Scan selesai — {len(alerts)} alert / {len(results)} hasil "
        f"/ {errors} error | waktu: {t_elapsed:.1f}s"
    )
    log.info("═" * 60)

    # Terminal summary table
    if alerts:
        log.info("  📊 TOP RESULTS:")
        log.info(f"  {'Symbol':<18} {'Score':>6} {'Grade':>3} │ {'ΔPrice':>8} {'DVWAP':>7} {'ΔCVDs':>8} {'ΔCVDf':>8} {'ΔOI':>7} {'FR%':>8} │ Flags")
        log.info("  " + "─" * 110)
        for r in alerts[:20]:
            fr_pct = r["funding_rate"] * 100 if r["funding_rate"] else 0.0
            log.info(
                f"  {r['symbol']:<18} {r['score']:>6.1f} {r['grade']:>3} │ "
                f"{r['delta_price']:>+7.2f}% {r['d_vwap']:>+6.2f}% "
                f"{r['delta_cvd_spot']:>+7.1f}% {r['delta_cvd_fut']:>+7.1f}% "
                f"{r['delta_oi']:>+6.2f}% {fr_pct:>+7.4f}% │ "
                f"{','.join(r['flags']) or '─'}"
            )

    # Kirim alert ke Telegram
    for r in alerts:
        msg = build_telegram_message(r)
        ok  = await send_telegram(session, msg)
        status = "✓ terkirim" if ok else "✗ gagal"
        log.info(f"  📤 {r['symbol']:<18} [{r['grade']:>2}] score={r['score']:5.1f} → {status}")
        await asyncio.sleep(CONFIG["MSG_DELAY"])


# ═══════════════════════════════════════════════════════════════════════
# 🚀  ENTRY POINT
# ═══════════════════════════════════════════════════════════════════════
async def main_async() -> None:
    log.info("╔══════════════════════════════════════════════════════════╗")
    log.info("║      AKSA MICROSTRUCTURE SCREENER  v2.0                  ║")
    log.info("║      3-Cycle System │ Spot + Futures Async               ║")
    log.info("╚══════════════════════════════════════════════════════════╝")

    cycles_cfg = CONFIG["CYCLES"]
    log.info("  Konfigurasi Siklus:")
    for i, c in enumerate(cycles_cfg, 1):
        log.info(f"    Siklus {i}: max {c['max_coins']} koin, min vol ${c['min_volume']/1e6:.0f}M")

    async with create_session() as session:
        await send_telegram(session, build_startup_message())

        full_cycle_count = 0   # berapa kali 3 siklus penuh selesai
        cycle_idx        = 0   # 0, 1, 2 → berputar terus
        partitions       = []  # [list_siklus1, list_siklus2, list_siklus3]

        while True:
            # ── Refresh partisi setiap awal putaran baru (setiap 3 siklus) ──
            if cycle_idx == 0:
                full_cycle_count += 1
                log.info(f"\n{'═'*60}")
                log.info(f"  🔄 Putaran ke-{full_cycle_count} — Refresh daftar koin dari Binance")
                log.info(f"{'═'*60}")
                pool       = await fetch_full_symbol_pool(session)
                partitions = partition_symbols(pool)

            current_cfg    = cycles_cfg[cycle_idx]
            current_batch  = partitions[cycle_idx] if cycle_idx < len(partitions) else []
            cycle_label    = current_cfg["label"]

            log.info(f"\n{'─'*60}")
            log.info(f"  ▶ {cycle_label} ({len(current_batch)} koin)")
            log.info(f"{'─'*60}")

            if not current_batch:
                log.warning(f"  ⚠️ {cycle_label}: batch kosong, skip.")
            else:
                try:
                    await run_scan_batch(session, current_batch, cycle_label)
                except KeyboardInterrupt:
                    raise
                except Exception as exc:
                    log.error(f"Siklus crash [{cycle_label}]: {exc}", exc_info=True)
                    await send_telegram(
                        session,
                        f"⚠️ <b>Error pada {cycle_label}:</b>\n"
                        f"<code>{str(exc)[:300]}</code>",
                    )

            # Maju ke siklus berikutnya
            cycle_idx = (cycle_idx + 1) % len(cycles_cfg)

            wait_sec = CONFIG["SCAN_INTERVAL_MIN"] * 60
            log.info(f"\n  ⏳ Jeda {CONFIG['SCAN_INTERVAL_MIN']} menit sebelum siklus berikutnya…\n")
            await asyncio.sleep(wait_sec)

def main() -> None:
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        log.info("\n⛔ Dihentikan oleh user (Ctrl+C).")
    except Exception as exc:
        log.critical(f"Fatal error: {exc}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
