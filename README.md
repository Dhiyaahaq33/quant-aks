# quant-aks — AKSA Microstructure Screener

Screener kripto otomatis berbasis **market microstructure** untuk pasangan **USDT-Perpetual di Binance Futures** (dikombinasikan dengan data Binance Spot). Bot ini memindai ratusan koin secara berkala, menghitung skor 0–100 lewat mesin scoring bernama **Interdependency Scoring Matrix**, lalu mengirim alert ke Telegram untuk koin dengan sinyal microstructure terkuat.

Bot ini **tidak** menggunakan indikator lagging seperti ADX/MACD — murni berbasis data order flow: VWAP, Cumulative Volume Delta (CVD), Open Interest, dan Funding Rate.

## Isi Repo

Repo ini berisi dua varian script yang hampir identik (v2.0), keduanya berdiri sendiri (single-file):

- `test (1).py` — versi dasar Interdependency Scoring Matrix + deteksi absorption.
- `test2 (1).py` — versi lanjutan dengan tambahan modul **CVD-Volume Consistency Check** (mengecek apakah lonjakan CVD dikonfirmasi oleh volume candle terakhir) dan sedikit perbedaan default konfigurasi (`SCAN_INTERVAL_MIN`, `MIN_SCORE`, `FETCH_LIMIT`).

Keduanya dapat dijalankan secara independen; pilih salah satu sesuai kebutuhan.

## Fitur Utama

- **Interdependency Scoring Matrix** — sistem skor multiplicative 3 lapis:
  - Layer 1: *Spot Dominance* dari selisih CVD Spot vs CVD Futures (siapa yang benar-benar menggerakkan harga).
  - Layer 2: modifier kualitas dari jarak harga ke VWAP, momentum Open Interest, dan Funding Rate (saling mengalikan, bukan menambah).
  - Layer 3: skor akhir 0–100 dengan grading A+/A/B+/B/C/D.
- **5 skenario pasar** yang dideteksi otomatis: Organic Spot Accumulation (A), Speculative Futures Rally (B), Short Squeeze Fuel (C), Exhaustion/Overleverage (D), Distribution/Reversion Trap (E).
- **Spot-Futures Basis** — mendeteksi apakah pergerakan harga dipimpin oleh spot (organik) atau futures (leverage-driven).
- **FR Velocity Tracker** — melacak kecepatan perubahan funding rate antar siklus scan untuk mendeteksi FOMO akut atau penumpukan short.
- **Absorption Detection** — mendeteksi kondisi CVD naik tapi harga stagnan (indikasi iceberg sell order / potensi jebakan).
- **Volume Anomaly & CVD-Volume Consistency** (khusus `test2 (1).py`) — mengecek apakah sinyal CVD masih dikonfirmasi oleh volume candle terbaru.
- **Squeeze Stage Detector** — mengklasifikasikan tahap short squeeze (early/mid/late/exhausted) beserta estimasi sisa "bahan bakar".
- **Forecast Engine** — menghasilkan target harga (target 1, target 2), level invalidasi, dan horizon waktu berdasarkan skenario aktif dan ATR.
- **Sistem 3 Siklus (Large/Mid/Small Cap)** — memindai pool koin secara bergiliran dalam 3 batch volume berbeda tanpa duplikasi koin per putaran.
- **Async & paralel** — seluruh HTTP request (kline, funding rate, open interest) dijalankan bersamaan dengan `asyncio` + `aiohttp` untuk kecepatan scan.
- **Notifikasi Telegram** — hasil scan yang lolos skor minimum dikirim otomatis ke chat/grup Telegram dengan format lengkap (skor, breakdown microstructure, forecast).
- **Logging ke file & console** (`aksa_v2.log`).

## Tech Stack

- Python 3.10+ (menggunakan `from __future__ import annotations`)
- [`aiohttp`](https://docs.aiohttp.org/) — HTTP client asynchronous
- [`pandas`](https://pandas.pydata.org/) — pengolahan data candlestick
- [`numpy`](https://numpy.org/)
- REST API publik **Binance Spot** (`api.binance.com`) dan **Binance Futures/fapi** (`fapi.binance.com`)
- Telegram Bot API untuk notifikasi

## Instalasi

```bash
git clone https://github.com/Dhiyaahaq33/quant-aks.git
cd quant-aks
pip install aiohttp pandas numpy
```

## Konfigurasi

Semua konfigurasi diatur langsung di dalam dictionary `CONFIG` di bagian atas file script (tidak menggunakan file `.env` terpisah). Sebelum menjalankan, edit nilai berikut sesuai kebutuhan:

```python
CONFIG = {
    "TELEGRAM_TOKEN":   "GANTI_DENGAN_TOKEN_BOT_TELEGRAM_ANDA",
    "TELEGRAM_CHAT_ID": "GANTI_DENGAN_CHAT_ID_ANDA",

    "CYCLES": [
        {"label": "Siklus 1 (Large Cap)", "max_coins": 150, "min_volume": 10_000_000},
        {"label": "Siklus 2 (Mid Cap)",   "max_coins": 150, "min_volume":  5_000_000},
        {"label": "Siklus 3 (Small Cap)", "max_coins": 150, "min_volume":  2_000_000},
    ],
    "TOTAL_POOL":        500,
    "SCAN_INTERVAL_MIN": 0.5,   # jeda antar siklus (menit)
    "MIN_SCORE":         60,    # skor minimum agar alert dikirim
    "TIMEFRAME":         "15m",
    "LOOKBACK_N":        35,
    ...
}
```

**PENTING:** Jangan pernah commit `TELEGRAM_TOKEN` atau `TELEGRAM_CHAT_ID` asli ke repository publik. Isi field tersebut secara lokal sebelum menjalankan bot, dan jangan push perubahan itu ke Git (atau pindahkan ke environment variable/file `.env` yang di-gitignore jika ingin lebih aman).

Kebutuhan lain:
- **Bot Telegram** — buat lewat [@BotFather](https://t.me/BotFather) untuk mendapatkan `TELEGRAM_TOKEN`, dan dapatkan `TELEGRAM_CHAT_ID` tujuan alert.
- **Koneksi internet ke Binance** — endpoint publik Binance Spot & Futures tidak memerlukan API key (hanya data publik), tapi mungkin diblokir di beberapa region.
- Skrip ini menonaktifkan SSL verification (`SSL_VERIFY: False`) sebagai workaround untuk ISP tertentu di Indonesia — ubah ke `True` jika lingkungan Anda tidak memerlukannya.

## Cara Menjalankan

```bash
python "test (1).py"
# atau varian dengan CVD-Volume Consistency:
python "test2 (1).py"
```

Bot akan berjalan terus-menerus (`while True`), memindai 3 siklus (Large/Mid/Small Cap) secara bergantian dengan jeda `SCAN_INTERVAL_MIN` menit per siklus, dan mengirim alert Telegram untuk setiap koin dengan skor ≥ `MIN_SCORE`. Log tersimpan di `aksa_v2.log` dan juga tampil di console.

## Disclaimer

Proyek ini adalah alat bantu analisis (screener) berbasis data microstructure pasar kripto, **bukan nasihat keuangan** dan tidak menjamin profit. Sinyal yang dihasilkan bersifat probabilistik dan dapat salah. Trading aset kripto (khususnya futures/leverage) memiliki risiko kerugian tinggi, termasuk risiko kehilangan seluruh modal. Gunakan dengan manajemen risiko yang tepat dan lakukan riset/verifikasi mandiri sebelum mengambil keputusan trading. Penulis tidak bertanggung jawab atas kerugian yang timbul dari penggunaan bot ini (lihat `LICENSE` — MIT License).
