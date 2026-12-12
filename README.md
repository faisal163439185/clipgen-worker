# CLIPGEN AI — Worker GitHub Actions (mesin pemroses gratis)

Mesin pemroses klip CLIPGEN AI untuk masa percobaan, tanpa server
berbayar dan tanpa kartu kredit: robot terjadwal di GitHub Actions
mengecek antrean proyek di Supabase, memprosesnya, dan mengunggah
hasil klip kembali ke Supabase.

## Cara kerja

Setiap run (jadwal tiap 10 menit, atau manual lewat tombol
**Run workflow**) memproses **paling banyak satu job**:

1. Ambil job `queued` tertua dari tabel `jobs`, klaim atomik →
   `processing` (run lain tidak akan mengambil job yang sama).
2. Baca `projects.sumber_url` + `pengaturan` (`clip_count`,
   `duration` dari dashboard).
3. Unduh video maks 720p dengan yt-dlp + subtitle otomatis (id/en).
4. Tanpa subtitle: transkrip faster-whisper `small` (CPU int8).
5. Analisis momen heuristik transparan (angka, kata pemancing,
   pertanyaan, kepadatan, hook detik pertama) → skor viral 40–100
   + alasan tertulis di kolom `clips.alasan`.
6. Render klip 1080×1920 format standar: video utuh di tengah,
   background blur atas-bawah, hook kuning plate hitam, caption
   besar frasa 2–4 kata dengan kata kunci kuning, tanpa branding,
   audio −14 LUFS. SRT dibuat per klip.
7. Unggah MP4+SRT ke bucket Storage `clips` di path
   `<user_id>/<project_id>/NN_HOOK.mp4`, insert baris `clips`,
   job/project → `done`. Gagal → `failed` + pesan error jujur di
   `jobs.error` (terlihat di dashboard).
8. Tidak ada antrean → run selesai dalam hitungan detik.

## Setup (sekali saja)

1. Buat repo GitHub baru (mis. `clipgen-ai-worker`). Isi repo =
   **isi folder `worker/` ini sebagai root repo** (jadi
   `.github/workflows/process-clips.yml` ada di root).
   - Repo **publik**: menit Actions tidak terbatas.
   - Repo **privat**: kuota gratis 2.000 menit/bulan — cukup untuk
     masa percobaan, tapi run terjadwal kosong pun memakan menit.
   - Kode worker tidak mengandung rahasia apa pun; rahasia hanya
     di Secrets (langkah 2), jadi repo publik aman dari sisi kunci.
2. Di repo → **Settings → Secrets and variables → Actions →
   New repository secret**, tambahkan dua secret:
   - `SUPABASE_URL` = `https://layalosqkrnfncekqzow.supabase.co`
   - `SUPABASE_SERVICE_KEY` = secret/service_role key Supabase
     (Dashboard Supabase → Settings → API Keys). **Jangan** pernah
     menaruh key ini di kode, chat, atau frontend — key ini
     melewati Row Level Security.
   - `YT_COOKIES` (opsional, dianjurkan) = isi file `cookies.txt`
     format Netscape dari akun Google **cadangan khusus** (jangan
     akun utama/channel — berisiko ban). Workflow menulisnya ke
     file sementara chmod 600, worker memakainya lewat
     `YT_COOKIES_FILE`, lalu file dihapus setelah run. Tanpa
     secret ini worker tetap jalan, tapi unduhan YouTube dari IP
     GitHub sering kena cek bot.
3. Tab **Actions** → aktifkan workflow bila diminta
   ("I understand my workflows, enable them").
4. Uji: buat proyek dari dashboard https://clipgen-ai.fun/app.html,
   lalu Actions → **Run workflow** (atau tunggu jadwal ≤10 menit).
   Status proyek berubah queued → processing → done, klip muncul
   di Video Library.

## Batas jujur tier gratis

- **Tidak instan**: proyek menunggu jadwal berikutnya (≤10 menit,
  kadang lebih bila GitHub sibuk) + waktu proses. Satu job per run,
  jadi antrean panjang diproses berurutan.
- **Batas 6 jam per job** GitHub (workflow ini timeout 60 menit);
  video sangat panjang bisa gagal/timeout — error-nya tercatat jujur.
- Runner standar 4 vCPU/16 GB: Whisper `small` + render beberapa
  klip 30 detik dari video belasan menit umumnya selesai dalam
  hitungan menit sampai belasan menit.
- Jadwal cron GitHub nonaktif otomatis bila repo publik tidak ada
  aktivitas 60 hari; aktifkan lagi dari tab Actions.
- yt-dlp bisa ditolak sebagian situs (login/geo-block); job seperti
  itu berakhir `failed` dengan pesan apa adanya.
- Ini jalur masa percobaan. Bila customer berbayar masuk, pindah ke
  VPS/backend publik: `worker.py` yang sama bisa jalan sebagai
  proses/cron di server mana pun dengan dua env yang sama.

## Uji lokal

```bash
python -m py_compile worker.py
DRY_RUN=1 python worker.py   # cetak rencana, tanpa jaringan
```

Tanpa env `SUPABASE_URL`/`SUPABASE_SERVICE_KEY`, worker menolak
jalan (exit 2) — tidak ada kunci cadangan di dalam kode.
