# Wallet Deep Screener — Design Spec

**Tanggal:** 2026-07-23
**Status:** Disetujui untuk lanjut ke implementation plan

## 1. Latar Belakang & Tujuan

Trader ingin melacak wallet market maker/whale di ekosistem Solana yang sering menjadi faktor pergerakan harga token. Caranya: mulai dari 1 alamat wallet yang dicurigai (misal wallet yang aktif trading token tertentu), lalu telusuri asal-usul dananya sampai ke sumber paling awal (wallet exchange/CEX/DEX atau wallet tanpa histori dana masuk). Dari sumber itu ("root"), telusuri balik ke arah luar untuk menemukan wallet-wallet lain yang juga didanai dari sumber yang sama — kandidat wallet market maker/whale yang berelasi dengan wallet awal.

Tujuan akhir: membangun basis data wallet market maker/whale yang terus bertambah, lengkap dengan status aktif/idle-nya, dan mendapat notifikasi otomatis ketika status sebuah wallet berubah (misal wallet idle tiba-tiba aktif lagi — sinyal potensi pergerakan harga).

## 2. Ruang Lingkup MVP

**Termasuk:**
- Screening 1 wallet Solana via input manual ke bot Telegram.
- Backward trace (cari root/Level 0) dan forward trace (cari sibling wallet, Level 1-6+).
- Penyimpanan permanen hasil screening ke database.
- Klasifikasi idle/aktif berdasarkan saldo.
- Notifikasi proaktif otomatis saat status wallet berubah.
- Perintah dasar Telegram untuk screening, melihat pohon wallet, dan melihat status.

**Tidak termasuk (out of scope untuk MVP):**
- Multi-chain (selain Solana).
- Dashboard web.
- Dukungan multi-user / multi-chat Telegram (asumsi: 1 bot untuk 1 user/chat pemilik).
- Analisis pola trading/perilaku (candlestick, volume, dll) — fokus MVP murni pada funding graph & level.
- Deteksi otomatis token/koin yang "digerakkan" oleh wallet ini — MVP hanya funding graph antar wallet, bukan korelasi ke harga token.

## 3. Konsep Inti: Leveling

- **Level 0 (root):** wallet yang teridentifikasi sebagai DEX/CEX (dari daftar label yang dikelola lokal + label Solscan bila tersedia), ATAU wallet yang tidak memiliki histori transaksi masuk (SOL maupun SPL token) yang bisa ditelusuri lebih lanjut.
- **Level 1-5:** jarak hop wallet dari root, dihitung ke arah maju (root → penerima dana → penerima berikutnya, dst).
- **Level 6+:** semua wallet yang jaraknya lebih dari 5 hop dari root — dikelompokkan sebagai satu bucket "jauh", tidak dipecah lebih detail lagi di MVP.

Wallet yang awalnya dimasukkan user ke bot bisa berada di level berapa pun (1-6+), tergantung berapa hop jauhnya dari root yang ditemukan.

## 4. Alur Kerja (Algoritma)

### Fase 1 — Backward Trace (temukan root)

Fase ini menyusuri **satu jalur linear** (bukan bercabang) dari wallet input menuju root — ini yang membuat konsep "satu wallet input = satu root" di skema database tetap konsisten. Percabangan (top-N) baru dipakai di Fase 2.

1. Mulai dari wallet input, tandai sebagai wallet "current".
2. Cek dulu apakah wallet "current" berlabel DEX/CEX (lihat Bagian 6) → jika ya, ini Level 0 (root), berhenti.
3. Ambil histori transaksi masuk (SOL + SPL token) wallet "current" via Solscan, buang transfer di bawah dust threshold (Bagian 5).
4. Jika tidak ada transfer masuk signifikan tersisa → wallet "current" adalah Level 0 (root, "tidak ada sumber dana lain"), berhenti.
5. Jika ada, ambil **satu** pengirim dengan nilai transfer terbesar (bukan top-N) sebagai wallet berikutnya untuk ditelusuri, jadikan wallet ini "current" yang baru.
6. Jika wallet "current" yang baru ini sudah pernah muncul sebelumnya di jalur yang sama (siklus, mis. A→B→A), hentikan dan tandai wallet sebelumnya (yang masih baru) sebagai Level 0 fallback.
7. Ulangi dari langkah 2, sampai root natural ditemukan atau batas pengaman tercapai.
8. Batas pengaman: maksimal 8 hop backward. Jika sampai batas ini root belum "natural" ditemukan, wallet terakhir yang berhasil ditelusuri dipaksa dianggap Level 0 (fallback).

Hasil Fase 1 adalah satu rantai wallet: `[wallet_input, ..., root]`. Panjang rantai ini menentukan level tiap wallet di dalamnya (lihat langkah 7 Fase 2 di bawah).

### Fase 2 — Forward Trace (temukan sibling wallet)
1. Mulai dari wallet Level 0 (root) hasil Fase 1.
2. Ambil histori transaksi keluar (SOL + SPL token) dari root via Solscan.
3. Ambil top-N (default 5) penerima dana bernilai terbesar → ini menjadi Level 1.
4. Ulangi untuk tiap wallet Level 1 guna mendapat Level 2, dan seterusnya sampai Level 5.
5. Wallet yang ditemukan lebih dari 5 hop dari root ditandai Level 6+ dan traversal cabang tersebut dihentikan (tidak ditelusuri lebih lanjut).
6. Simpan seluruh wallet & relasi (edge) yang ditemukan ke database, terlepas dari apakah itu wallet yang sama dengan input awal atau wallet baru.
7. Rantai wallet yang ditemukan di Fase 1 (wallet input → ... → root) selalu digabungkan eksplisit ke pohon hasil Fase 2, dengan level tiap wallet di rantai itu mengikuti jarak hop aktualnya dari root. Ini penting karena top-N forward trace di Fase 2 tidak dijamin secara alami menemukan kembali jalur yang sama dengan Fase 1 (Fase 2 memilih top-N berdasarkan nilai transfer keluar terbesar dari tiap wallet, yang belum tentu mengarah balik ke wallet input).

**Penanganan siklus/wallet yang ditemukan berulang:** setiap screening menyimpan set wallet yang sudah dikunjungi. Jika sebuah wallet ditemukan lagi lewat jalur lain (baik karena siklus A→B→A, atau karena muncul di banyak cabang), level yang dipakai adalah level dari kemunculan pertama (jarak hop terpendek ke root), dan wallet tersebut tidak diekspansi ulang (tidak dicari lagi sumber/tujuan dananya kedua kalinya) dalam screening yang sama.

### Klasifikasi Idle vs Aktif
- Untuk setiap wallet yang tersimpan, ambil saldo SOL + estimasi total nilai token saat ini.
- Jika total nilai < threshold kecil (default setara $5, dapat dikonfigurasi) → **idle**.
- Selain itu → **aktif**.
- Status dihitung ulang setiap kali wallet dicek ulang (on-demand via `/status` atau `/rescan`, maupun oleh scheduler berkala).

## 5. Pembatasan & Pengendalian Skala

- **Top-N per hop:** default 5 wallet counterparty bernilai terbesar per wallet, berlaku **hanya di Fase 2** (forward trace, mencari sibling wallet). Fase 1 (backward trace) tidak memakai top-N — ia hanya mengikuti satu pengirim dana terbesar per hop untuk membentuk satu jalur linear ke root (lihat Bagian 4). Nilai top-N dapat dikonfigurasi lewat parameter command atau file konfigurasi.
- **Batas hop backward:** maksimal 8 hop sebagai fallback safety net.
- **Batas hop forward:** tetap pada skema level 0-5 eksplisit + bucket 6+ (tidak ditelusuri lebih dalam dari level 6+).
- Transfer dengan nilai di bawah ambang tertentu (default: setara $1) diabaikan sepenuhnya dari perhitungan top-N, supaya tidak mencemari hasil dengan dust transaction.
- **Perbandingan nilai lintas token:** karena satu wallet bisa punya campuran transfer SOL dan berbagai SPL token, "top-N terbesar" dibandingkan menggunakan nilai setara USD pada saat transaksi terjadi (bukan jumlah token mentah). Harga token diambil dari endpoint harga Solscan bila tersedia; untuk token yang tidak punya data harga di Solscan (token baru/tidak likuid), transfer tersebut tetap dicatat sebagai edge tapi diberi nilai USD 0 untuk keperluan ranking top-N (sehingga otomatis kalah prioritas dibanding transfer yang nilainya diketahui).

## 6. Deteksi Root (DEX/CEX Label)

Daftar label dikelola sebagai seed list lokal (file konfigurasi berisi alamat wallet exchange terkenal di Solana: Binance, OKX, Coinbase, dll — dikumpulkan dari sumber publik saat implementasi). Label ini digabung dengan label akun dari Solscan API jika endpoint tersebut mengembalikan informasi tag/label. Daftar ini bisa ditambah manual oleh user seiring waktu lewat command khusus (`/add_exchange_label <address> <nama>`), karena daftar exchange di Solana terus berubah dan tidak mungkin lengkap di awal.

## 7. Sumber Data: Solscan Public API

MVP menggunakan Solscan Public API (gratis, tanpa API key berbayar). Konsekuensi yang perlu diterima:
- Rate limit ketat → semua pemanggilan API dilakukan sekuensial (bukan paralel), dengan retry + exponential backoff saat kena limit.
- Kemungkinan field data lebih terbatas dibanding Solscan Pro API (misal label akun mungkin tidak selalu tersedia) — ini alasan kenapa seed list lokal di Bagian 6 tetap diperlukan sebagai sumber utama deteksi root, bukan hanya mengandalkan label dari API.
- Karena rate limit, satu proses screening penuh (Fase 1 + Fase 2) untuk wallet dengan funding graph yang dalam/lebar bisa memakan waktu beberapa menit. Ini dianggap dapat diterima untuk MVP (bot mengirim pesan "sedang memproses" saat screening berjalan).
- Jika Solscan mengubah/membatasi endpoint publik di kemudian hari, migrasi ke Solscan Pro API atau Solana RPC langsung (mis. Helius) menjadi opsi upgrade — modul `solscan_client.py` didesain sebagai lapisan terisolasi agar penggantian sumber data tidak mengubah logika tracer.

## 8. Model Data (SQLite)

- **wallets**: `address` (PK), `label` (nullable, exchange name kalau ada), `last_balance_usd`, `status` (`active`/`idle`/`unknown`), `last_checked_at`.
- **screenings**: `id` (PK), `input_wallet_address`, `root_wallet_address`, `created_at`, `status` (`completed`/`partial`/`failed`).
- **wallet_edges**: `id` (PK), `screening_id` (FK), `from_wallet`, `to_wallet`, `level`, `total_value_usd`, `last_tx_at`.
- **status_history**: `id` (PK), `wallet_address` (FK), `status`, `recorded_at` — dipakai scheduler untuk mendeteksi perubahan status dibanding pengecekan sebelumnya.

Wallet yang gagal diambil datanya (error API, dsb) ditandai `status = unknown` dan dicatat, tidak menggagalkan keseluruhan proses screening (screening tetap selesai dengan status `partial`).

## 9. Perintah Bot Telegram

| Command | Fungsi |
|---|---|
| `/screen <address>` | Mulai screening baru (Fase 1 + Fase 2), simpan hasil, kirim ringkasan (root, jumlah wallet per level, jumlah idle/aktif) |
| `/tree <address atau screening_id>` | Tampilkan struktur pohon level wallet dari suatu screening |
| `/status <address>` | Cek status idle/aktif terkini sebuah wallet yang sudah tersimpan |
| `/rescan <address>` | Paksa cek ulang saldo & status sebuah wallet/root yang sudah ada di database |
| `/list_active` | Daftar semua wallet tersimpan berstatus aktif |
| `/list_idle` | Daftar semua wallet tersimpan berstatus idle |
| `/add_exchange_label <address> <nama>` | Tambah wallet ke seed list label DEX/CEX secara manual |

## 10. Notifikasi Proaktif (Scheduler)

Job berkala (default tiap 6 jam, dikonfigurasi lewat file config) mengecek ulang saldo & status seluruh wallet di tabel `wallets`. Status baru dibandingkan dengan entri terakhir di `status_history`. Jika berubah (idle→aktif atau aktif→idle), bot mengirim pesan notifikasi ke chat Telegram pemilik berisi: alamat wallet, level & root terkait, status lama → status baru, dan perubahan saldo.

## 11. Arsitektur (Monolith Modular)

Satu proses Python (dijalankan sebagai systemd service di VPS milik user), dipecah menjadi modul dengan tanggung jawab jelas:

- `solscan_client.py` — satu-satunya titik akses ke Solscan Public API; menangani retry, rate-limit backoff, dan parsing response mentah jadi struktur data internal (transfer, saldo, label).
- `tracer.py` — algoritma Fase 1 (backward) & Fase 2 (forward); tidak tahu apa-apa soal Telegram atau database secara langsung, menerima/mengembalikan struktur data murni.
- `storage.py` — seluruh akses baca/tulis SQLite (via SQLAlchemy); satu-satunya modul yang menyentuh database.
- `classifier.py` — logika penentuan idle/aktif dari data saldo.
- `bot.py` — handler command Telegram (python-telegram-bot), memanggil `tracer`, `storage`, `classifier`, memformat hasil jadi pesan.
- `scheduler.py` — job APScheduler berkala yang memanggil ulang `classifier` + `storage`, mengirim notifikasi lewat `bot`.

Setiap modul dapat diuji secara independen (lihat Bagian 13). Konfigurasi (top-N, batas hop, threshold idle, interval scheduler) disimpan di satu file config (`.env` atau `config.yaml`), bukan hardcoded.

## 12. Penanganan Error & Edge Case

- **Rate limit Solscan tercapai:** retry dengan exponential backoff (mis. 3 kali percobaan), jika tetap gagal, wallet ditandai `unknown` dan dicatat di log, proses lanjut ke wallet berikutnya.
- **Wallet tidak valid/tidak ditemukan di Solscan:** bot membalas pesan error langsung ke user saat command `/screen` dipanggil, tanpa membuat entri screening baru.
- **Root tidak ditemukan sampai batas 8 hop:** wallet terakhir di rantai dipaksa jadi Level 0 (fallback), dan pesan ringkasan hasil `/screen` menandai bahwa root ini adalah "root fallback" (bukan root natural/exchange), supaya user tahu ini perlu dicek manual.
- **Screening yang sudah pernah dilakukan untuk wallet yang sama:** `/screen` pada address yang root-nya sudah pernah ditemukan sebelumnya tetap membuat entri screening baru (untuk riwayat), tapi bisa memanfaatkan data wallet yang sudah ada di tabel `wallets` (tidak perlu re-fetch saldo kalau baru saja dicek) untuk mengurangi panggilan API.

## 13. Strategi Testing

- Unit test untuk `tracer.py` dan `classifier.py` menggunakan data Solscan tiruan (mocked response), mencakup skenario: root ditemukan lewat label, root ditemukan lewat "tidak ada histori masuk", root fallback lewat batas hop, top-N filtering, dan klasifikasi idle/aktif di sekitar threshold.
- Unit test untuk `storage.py` menggunakan SQLite in-memory.
- Test manual end-to-end dengan 1-2 wallet Solana nyata (dipilih user) sebelum fitur dianggap selesai, memverifikasi hasil `/screen` masuk akal secara manual dibanding data di Solscan langsung.

## 14. Konfigurasi Default (Ringkasan)

| Parameter | Default |
|---|---|
| Top-N counterparty per hop | 5 |
| Batas hop backward (fallback) | 8 |
| Batas level forward eksplisit | 5 (level 6+ = catch-all) |
| Threshold idle | setara $5 |
| Threshold dust (transfer diabaikan) | setara $1 |
| Interval scheduler notifikasi | 6 jam |
