# AKSA: Radar Mikrostruktur Pemburu Sinyal Crypto

### Nama Asli Proyek: QUANT AKS (AKSA MICROSTRUCTURE SCREENER v2.0)

## Apa Ini?

Ini adalah bot **screener (pemindai) pasar crypto** untuk Binance, bukan bot yang otomatis buka/tutup posisi (bukan auto-trader eksekusi order). Tugasnya memindai ratusan koin futures Binance secara terus-menerus, menghitung skor 0–100 berdasarkan **"Interdependency Scoring Matrix"** — sebuah sistem skoring buatan sendiri yang membandingkan pergerakan di pasar **Spot** dan **Futures** secara bersamaan — lalu mengirim sinyal ke Telegram kalau skornya cukup tinggi.

Filosofi bot ini: **tidak pakai indikator lagging** seperti ADX atau MACD. Fokusnya murni ke mikrostruktur pasar — yaitu dari mana sebenarnya pergerakan harga itu datang (uang asli di spot, atau cuma leverage di futures).

Bot ini mendeteksi 5 skenario pasar:
- **A — Organic Spot Accumulation**: kenaikan sehat, didorong beli asli di spot (skor +40)
- **B — Speculative Futures Rally**: reli spekulatif, didorong leverage (skor +15)
- **C — Short Squeeze Fuel**: bahan bakar short squeeze, OI turun + funding rate negatif (skor +25)
- **D — Exhaustion / Overleverage**: kelelahan tren, risiko long squeeze (skor −35, penalti)
- **E — Distribution / Reversion Trap**: jebakan distribusi, spot sedang dijual (dibatasi maks skor 30)

Folder ini bernama **"QUANT AKS"** — kemungkinan besar merujuk ke inisial pembuat/proyek pribadi ("AKS") ditambah kata "Quant" (quantitative trading). Nama bot di dalam kode sendiri adalah **"AKSA"**.

## Fitur Utama

- **Pemindaian 3 Siklus (Cycle)**: koin dibagi otomatis jadi 3 kelompok berdasarkan volume 24 jam — Siklus 1 (Large Cap, min $10 juta), Siklus 2 (Mid Cap, min $5 juta), Siklus 3 (Small Cap, min $2 juta). Koin yang sudah masuk satu siklus tidak akan dobel muncul di siklus lain.
- **Async & Concurrent**: memindai banyak koin sekaligus pakai `asyncio` + `aiohttp` supaya cepat, bukan satu-satu berurutan.
- **Kombinasi Data Spot + Futures**: mengambil kline dari Binance Spot API dan Binance Futures (fapi) API sekaligus untuk membandingkan keduanya.
- **Indikator Kustom Non-Lagging**:
  - Rolling VWAP (volume-weighted average price)
  - CVD (Cumulative Volume Delta) — versi Spot dan Futures
  - Open Interest (OI) Momentum
  - Funding Rate & Spot-Futures Basis
  - Deteksi anomali volume & absorption (penyerapan order)
  - Deteksi tahap short squeeze
  - Estimasi target harga & titik invalidasi otomatis (berbasis ATR)
- **Grading Sinyal**: skor diterjemahkan jadi grade A+ (Prime Signal) sampai D (No Signal) dengan emoji supaya cepat dibaca di HP.
- **Notifikasi Telegram Otomatis**: setiap koin dengan skor di atas ambang batas (`MIN_SCORE`) langsung dikirim ke Telegram berupa pesan HTML yang rapi (harga, target, skenario, dsb).
- **Bypass SSL untuk ISP Indonesia**: ada opsi matikan verifikasi SSL karena beberapa ISP di Indonesia suka bermasalah dengan koneksi HTTPS ke API luar negeri.
- **Logging ke File**: semua aktivitas discan dicatat ke file log (`aksa_v2.log`) selain ditampilkan di terminal.

Catatan: `test2 (1).py` adalah versi yang sedikit lebih baru/berkembang dari `test (1).py` — ia menambahkan satu fungsi ekstra bernama `calc_cvd_volume_consistency` yang mengecek apakah volume candle terakhir konsisten dengan sinyal CVD (mendeteksi momentum yang mulai memudar). Selain itu isi kedua file ini hampir identik.

## Teknologi yang Dipakai

- **Bahasa**: Python 3 (pakai fitur `from __future__ import annotations`, cocok untuk Python 3.9+)
- **Library Python**:
  - `aiohttp` — HTTP client asynchronous untuk memanggil API Binance & Telegram
  - `pandas` — mengolah data kline jadi DataFrame
  - `numpy` — perhitungan numerik pendukung
  - `urllib3` — dipakai untuk mematikan warning SSL
  - Modul bawaan Python: `asyncio`, `ssl`, `sys`, `logging`, `time`, `warnings`, `datetime`, `typing`
- **API Eksternal**:
  - Binance Spot API (`api.binance.com`)
  - Binance Futures API / fapi (`fapi.binance.com`)
  - Telegram Bot API (`api.telegram.org`) untuk kirim notifikasi
- Tidak ada database, tidak ada web server — murni script command-line yang jalan terus (loop tanpa henti) di terminal/background.

## Cara Instalasi

Kondisi laptop: Python 3.11.6 sudah terpasang di `C:\Users\izayy\AppData\Local\Programs\Python\Python311` (ada juga Python 3.14.3), pip 26.1.1 sudah tersedia. Belum ada conda/Anaconda, jadi pakai `pip` + `venv` bawaan Python saja.

1. Buka PowerShell, masuk ke folder proyek:
   ```powershell
   cd "D:\BOT\MONEY\QUANT AKS"
   ```
2. (Opsional tapi disarankan) Buat virtual environment supaya library tidak bentrok dengan proyek lain:
   ```powershell
   python -m venv venv
   .\venv\Scripts\Activate.ps1
   ```
3. Install library yang dibutuhkan (hasil pengecekan `import` di kedua file python):
   ```powershell
   pip install aiohttp pandas numpy urllib3
   ```
4. Pastikan versi Python yang dipakai adalah 3.11.6 (bukan 3.14.3), karena library seperti `aiohttp`/`pandas` biasanya lebih stabil di versi Python yang sudah lama didukung. Cek dengan:
   ```powershell
   python --version
   ```
   Kalau yang terpanggil ternyata Python 3.14, panggil Python 3.11 secara eksplisit lewat Python Launcher:
   ```powershell
   py -3.11 -m venv venv
   ```

## Cara Menjalankan

1. Buka salah satu file (misalnya `test2 (1).py` karena versinya lebih baru) dan isi bagian `CONFIG` di bagian atas file:
   ```python
   "TELEGRAM_TOKEN":   "ISI_TOKEN_BOT_TELEGRAM_KAMU",
   "TELEGRAM_CHAT_ID": "ISI_CHAT_ID_TELEGRAM_KAMU",
   ```
   Tanpa dua nilai ini, bot tetap bisa jalan dan mencetak hasil scan ke terminal/log, tapi tidak akan bisa mengirim notifikasi ke Telegram.
2. Jalankan scriptnya dari PowerShell (ingat, nama file ada spasi dan tanda kurung — **WAJIB pakai tanda kutip**):
   ```powershell
   python "test2 (1).py"
   ```
   atau untuk versi yang lebih lama:
   ```powershell
   python "test (1).py"
   ```
3. Bot akan langsung mulai memindai secara berulang (loop tanpa henti) — siklus 1, 2, 3, lalu balik ke siklus 1 lagi, dengan jeda sesuai `SCAN_INTERVAL_MIN` di CONFIG.
4. Untuk menghentikan, tekan `Ctrl+C` di terminal.
5. Cek file `aksa_v2.log` di folder yang sama untuk melihat riwayat log lengkap.

## Catatan Penting

- **Struktur proyek ini masih berantakan dan belum dirapikan.** Nama file `test (1).py` dan `test2 (1).py` terlihat seperti hasil download ganda dari browser (Google Colab, Jupyter, atau editor online lain yang otomatis menambahkan `(1)` saat nama file bentrok). Sangat disarankan untuk:
  - Rename `test (1).py` menjadi nama yang jelas, misalnya `aksa_screener_v2_old.py`
  - Rename `test2 (1).py` menjadi misalnya `aksa_screener_v2_latest.py` (karena isinya lebih baru/lengkap)
  - Hapus salah satu kalau memang sudah tidak dipakai lagi, supaya tidak bingung file mana yang aktif dipakai untuk trading
  - Tambahkan file `requirements.txt` agar instalasi dependency lebih mudah dan konsisten
- **Tentang kredensial/API key**: Setelah diperiksa, kedua file **tidak ditemukan** menyimpan API key Binance atau token Telegram yang benar-benar terisi (hardcoded) di dalam kode — nilai `TELEGRAM_TOKEN` dan `TELEGRAM_CHAT_ID` di CONFIG dalam keadaan kosong di kedua file. Namun tetap **jangan pernah commit / push token Telegram asli kamu ke Git** setelah kamu mengisinya nanti — gunakan file `.env` terpisah atau minimal pastikan file tersebut masuk `.gitignore` sebelum push ke GitHub (repo ini sudah terhubung ke `github.com/Dhiyaahaq33/quant-aks.git`).
- Bot ini murni **screener/pemberi sinyal**, bukan eksekutor order — tidak ada fungsi buka/tutup posisi otomatis di kode ini, jadi tetap butuh keputusan manual dari trader.
- Karena SSL verification bisa dimatikan (`SSL_VERIFY: False`) untuk mengakali ISP di Indonesia, ini sedikit mengurangi keamanan koneksi. Nyalakan kembali (`True`) kalau koneksi internet kamu sudah stabil ke API luar negeri.
- Bot berjalan sebagai loop tanpa henti di terminal — kalau ingin jalan terus 24 jam, pertimbangkan menjalankannya di background/service (misalnya lewat Task Scheduler Windows, atau di dalam Docker container karena laptop sudah ada Docker Desktop).

## Riwayat Perbaikan (2026-07-22)

**Bug rumus ATR di kedua file (`test (1).py` dan `test2 (1).py`, fungsi `calc_price_targets()`)** — sama persis dengan bug yang ditemukan di proyek `axamer` (kemungkinan besar keduanya turunan dari basis kode yang sama. True Range dihitung sebagai `max(High, Close) − min(Low, Close_prev)`, memakai **close candle saat ini** di sisi max, bukan `Close_prev`. Karena `High >= Close` selalu berlaku, komponen "gap-up" dari True Range tidak pernah tertangkap, jadi `atr_pct` under-estimate volatilitas pada candle gap-up dan target harga/invalidasi jadi terlalu sempit.

**Fix:** True Range dihitung ulang pakai `Close_prev` di kedua sisi (`max(High, Close_prev) − min(Low, Close_prev)`), sesuai definisi standar. Diterapkan identik di kedua file. Sudah lolos `py_compile` untuk keduanya.

## Kebutuhan API LLM

- **Butuh API LLM?** Tidak — skor "Interdependency Scoring Matrix" dan deteksi 5 skenario pasar (A-E) semuanya dihitung dari rumus mikrostruktur pasar (VWAP, CVD, OI, funding rate), murni matematis/rule-based, tidak ada pemrosesan bahasa alami.
- **Bisa pakai API Claude (Anthropic)?** Tidak relevan untuk cara kerja inti — proyek ini tidak memproses bahasa alami / tidak butuh LLM sama sekali. Kalau mau nambah fitur opsional seperti penjelasan naratif kenapa suatu koin masuk skenario tertentu di pesan Telegram, Claude Haiku 4.5 bisa ditempel sebagai lapisan tambahan ringan tanpa mengubah logic scoring yang sudah ada.

## Instalasi & Eksekusi Offline

- **Bisa instalasi offline?** Tidak untuk instalasi pertama — `pip install aiohttp pandas numpy urllib3` narik package dari PyPI, wajib online.
- **Bisa dijalankan offline (setelah terinstall)?** Tidak — bot ini bekerja dengan memindai data pasar live lewat `aiohttp` (harga, volume, funding rate real-time) dan mengirim notifikasi Telegram, jadi wajib online supaya scoring/deteksi skenarionya berarti.
