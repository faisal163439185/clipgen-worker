#!/usr/bin/env python3
"""CLIPGEN AI — worker pemrosesan klip (GitHub Actions, gratis).

Paralel: tiap pemicu instan membawa TARGET_JOB_ID job-nya sendiri dan
  berjalan di runner GitHub terpisah, jadi banyak pengunjung diproses
  bersamaan tanpa menunggu antrean. Run cron/manual tanpa target
  menguras sampai MAX_JOBS_PER_RUN job berurutan sebagai pengaman.
  ambil job 'queued'/'failed' (failed = retry), klaim atomik →
  tandai 'processing' →
  unduh video sumber (yt-dlp) → transkrip (subtitle otomatis bila ada,
  fallback faster-whisper small CPU int8) → analisis momen →
  render klip vertikal 1080x1920 format standar pemilik →
  unggah MP4+SRT ke bucket Storage 'clips' → insert baris clips →
  job/project 'done'. Gagal di tahap mana pun → 'failed' + pesan error
  jujur di kolom jobs.error. Tidak ada antrean → keluar 0 cepat.

Env wajib (GitHub Secrets, JANGAN hardcode):
  SUPABASE_URL          mis. https://<ref>.supabase.co
  SUPABASE_SERVICE_KEY  service_role/secret key (melewati RLS)
Env opsional:
  DRY_RUN=1             cetak rencana saja, tanpa jaringan/tulisan
  WHISPER_MODEL=small   nama model faster-whisper
  TARGET_JOB_ID=uuid    hanya proses job ini (pemicu instan per job)
  MAX_JOBS_PER_RUN=5    batas job per run cron/manual tanpa target
  YT_COOKIES_FILE=path  file cookies YouTube (Netscape format) dari
                        GitHub Secret YT_COOKIES; dipakai yt-dlp
                        --cookies bila file ada dan tidak kosong

Logika analisis/render/transkrip diadaptasi dari pipeline backend
yang sudah terbukti (backend/app/analysis.py, render.py, transcribe.py).
"""
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

DRY_RUN = os.environ.get("DRY_RUN") == "1"
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").rstrip("/")
SERVICE_KEY = os.environ.get("SUPABASE_SERVICE_KEY", "")
WHISPER_MODEL = os.environ.get("WHISPER_MODEL", "small")
TARGET_JOB_ID = os.environ.get("TARGET_JOB_ID", "").strip()
try:
    MAX_JOBS_PER_RUN = max(1, int(os.environ.get("MAX_JOBS_PER_RUN", "5")))
except ValueError:
    MAX_JOBS_PER_RUN = 5


def log(*args):
    print("[worker]", *args, flush=True)


def now_iso():
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------- Supabase
class Supabase:
    """PostgREST + Storage REST dengan service key (melewati RLS)."""

    def __init__(self):
        import requests
        self.s = requests.Session()
        self.s.headers.update({"apikey": SERVICE_KEY})
        # Kunci sb_secret_* dipakai lewat header apikey saja; Authorization
        # Bearer hanya untuk JWT service_role lama (eyJ...).
        if SERVICE_KEY.startswith("eyJ"):
            self.s.headers["Authorization"] = f"Bearer {SERVICE_KEY}"

    def _check(self, r, what):
        if r.status_code >= 400:
            raise RuntimeError(f"Supabase {what} gagal HTTP {r.status_code}: "
                               f"{r.text[:300]}")
        return r

    def get(self, path):
        r = self.s.get(f"{SUPABASE_URL}/rest/v1{path}", timeout=30)
        return self._check(r, f"GET {path}").json()

    def patch(self, path, body):
        r = self.s.patch(
            f"{SUPABASE_URL}/rest/v1{path}", json=body, timeout=30,
            headers={"Prefer": "return=representation"})
        return self._check(r, f"PATCH {path}").json()

    def insert(self, table, body):
        r = self.s.post(
            f"{SUPABASE_URL}/rest/v1/{table}", json=body, timeout=30,
            headers={"Prefer": "return=representation"})
        return self._check(r, f"INSERT {table}").json()

    def upload(self, bucket, path, file_path, content_type):
        with open(file_path, "rb") as fh:
            r = self.s.post(
                f"{SUPABASE_URL}/storage/v1/object/{bucket}/{path}",
                data=fh, timeout=600,
                headers={"Content-Type": content_type, "x-upsert": "true"})
        self._check(r, f"upload {bucket}/{path}")
        return path

    def download(self, bucket, path, dest):
        """Unduh objek Storage privat dengan service key (streaming)."""
        with self.s.get(
                f"{SUPABASE_URL}/storage/v1/object/{bucket}/{path}",
                timeout=600, stream=True) as r:
            self._check(r, f"download {bucket}/{path}")
            with open(dest, "wb") as fh:
                for chunk in r.iter_content(chunk_size=1024 * 256):
                    if chunk:
                        fh.write(chunk)
        return dest


def _try_claim(sb, job):
    """Klaim atomik satu job; None bila sudah diklaim run paralel lain."""
    claimed = sb.patch(
        f"/jobs?id=eq.{job['id']}&status=eq.{job['status']}",
        {"status": "processing", "tahap": "menyiapkan sumber video",
         "mulai_pada": now_iso(), "error": None})
    if not claimed:
        log("job", job["id"], "sudah diklaim worker lain, lewati")
        return None
    if job["status"] == "failed":
        log("retry job failed", job["id"])
    return job


def claim_job(sb, job_id):
    """Klaim job spesifik milik pemicu instan ini.

    Bila job sudah processing/done (mis. cron keburu mengambilnya),
    keluar tenang — job tetap diproses run yang mengklaimnya.
    """
    rows = sb.get(f"/jobs?id=eq.{job_id}"
                  "&select=id,project_id,user_id,created_at,status")
    if not rows:
        log("job target", job_id, "tidak ditemukan, selesai")
        return None
    job = rows[0]
    if job["status"] not in ("queued", "failed"):
        log("job target", job_id, "status", job["status"],
            "— sudah ditangani run lain, selesai")
        return None
    return _try_claim(sb, job)


def claim_next_job(sb, exclude_ids=()):
    """Ambil job queued/failed tertua dan klaim atomik.

    Job 'failed' ikut diambil agar kegagalan sementara ter-retry.
    Kandidat dibaca beberapa sekaligus: bila yang tertua sudah
    diklaim run paralel lain, lanjut ke kandidat berikutnya, bukan
    berhenti. exclude_ids = job yang sudah dicoba run ini, agar job
    gagal permanen tidak memblokir antrean di belakangnya.
    """
    rows = sb.get("/jobs?status=in.(queued,failed)"
                  "&order=created_at.asc&limit=20"
                  "&select=id,project_id,user_id,created_at,status")
    for job in rows:
        if job["id"] in exclude_ids:
            continue
        claimed = _try_claim(sb, job)
        if claimed:
            return claimed
    return None


def set_stage(sb, job, tahap):
    log(tahap)
    sb.patch(f"/jobs?id=eq.{job['id']}", {"tahap": tahap})


# ------------------------------------------------------------- transkrip
_VTT_TIME = r"(?:(\d+):)?(\d+):(\d+)[.,](\d+)"


def _vtt_seconds(groups):
    h, m, s, ms = groups
    return (int(h or 0) * 3600 + int(m) * 60 + int(s)
            + int((ms + "000")[:3]) / 1000)


def _clean_word(word):
    return re.sub(r"\[.*?\]", "", word).strip()


def parse_vtt(path):
    """Parse WebVTT menjadi cue PER KATA dengan waktu asli.

    Subtitle otomatis YouTube adalah rolling caption: tiap cue
    mengulang baris sebelumnya (polos) lalu menambah kata baru yang
    ditandai tag waktu per kata, mis.
    ``halo<00:00:01.500><c> dunia</c>``. Parser lama membuang tag itu
    dan menggabungkan cue jadi teks panjang, lalu phrases() membagi
    waktunya proporsional — caption jadi delay/meleset dari ucapan.

    Sekarang: kata bertag diambil dengan onset tag-nya (kata pertama
    sebaris memakai waktu mulai cue), baris polos pengulangan
    dilewati. Bila file tidak punya tag sama sekali (subtitle manual),
    rolling didedupe dengan hanya mengambil kata BARU dari tiap cue
    dan menginterpolasi waktunya di dalam cue itu saja.
    Return: [[start, end, kata], ...] urut, tidak mundur.
    """
    raw = Path(path).read_text(encoding="utf-8", errors="ignore")
    cue_re = re.compile(_VTT_TIME + r"\s+-->\s+" + _VTT_TIME)
    tag_re = re.compile(r"<" + _VTT_TIME + r">")
    blocks = []
    for block in re.split(r"\n\n+", raw):
        m = cue_re.search(block)
        if not m:
            continue
        start = _vtt_seconds(m.groups()[:4])
        end = _vtt_seconds(m.groups()[4:])
        lines = [ln for ln in block.splitlines()
                 if "-->" not in ln and ln.strip()
                 and not ln.strip().isdigit()]
        if lines:
            blocks.append((start, end, lines))

    words = []  # [onset, kata]
    has_tags = any(tag_re.search(ln) for _, _, lines in blocks
                   for ln in lines)
    if has_tags:
        for start, end, lines in blocks:
            for ln in lines:
                if not tag_re.search(ln):
                    continue  # baris polos = pengulangan rolling
                # Pecah baris pada tag waktu: potongan pertama mulai
                # di waktu cue, potongan berikutnya di waktu tag-nya.
                parts = tag_re.split(ln)
                # parts: [teks, h,m,s,ms, teks, h,m,s,ms, teks, ...]
                onset = start
                for i in range(0, len(parts), 5):
                    text = re.sub(r"<[^>]+>", "", parts[i])
                    for w in text.split():
                        w = _clean_word(w)
                        if w:
                            words.append([onset, w])
                    if i + 4 < len(parts):
                        onset = _vtt_seconds(parts[i + 1:i + 5])
    else:
        prev_words = []
        for start, end, lines in blocks:
            text = re.sub(r"\s+", " ", re.sub(
                r"<[^>]+>", "", " ".join(lines))).strip()
            cur = [_clean_word(w) for w in text.split()]
            cur = [w for w in cur if w]
            if not cur:
                continue
            # Kata baru = ekor cur setelah tumpang-tindih terpanjang
            # dengan kata-kata cue sebelumnya (rolling caption).
            overlap = 0
            for k in range(min(len(prev_words), len(cur)), 0, -1):
                if prev_words[-k:] == cur[:k]:
                    overlap = k
                    break
            new = cur[overlap:]
            prev_words = cur
            if not new:
                continue
            span = max(end - start, 0.1)
            for j, w in enumerate(new):
                onset = start + span * (overlap + j) / len(cur)
                words.append([onset, w])

    if has_tags:
        # Kata yang hanya muncul di baris polos (versi final rolling,
        # mis. "utama." setelah "di channel") sebelumnya hilang.
        # Bangun transkrip polos lengkap, sejajarkan ke kata bertag,
        # sisipkan kata hilang dengan onset interpolasi tetangganya.
        import difflib
        plain = []
        prev = []
        for start, end, lines in blocks:
            for ln in lines:
                if tag_re.search(ln):
                    continue
                cur = [_clean_word(w) for w in
                       re.sub(r"<[^>]+>", "", ln).split()]
                cur = [w for w in cur if w]
                if not cur:
                    continue
                overlap = 0
                for k in range(min(len(prev), len(cur)), 0, -1):
                    if prev[-k:] == cur[:k]:
                        overlap = k
                        break
                plain += [(w, start) for w in cur[overlap:]]
                prev = cur
        def _n(w):
            return re.sub(r"[^a-z0-9]", "", w.lower())
        tagged = sorted(words, key=lambda x: x[0])
        sm = difflib.SequenceMatcher(
            None, [_n(w) for _, w in tagged],
            [_n(w) for w, _ in plain],
            autojunk=False)
        merged = []
        for tag, i1, i2, j1, j2 in sm.get_opcodes():
            if tag == "equal":
                merged += tagged[i1:i2]
            elif tag in ("insert", "replace"):
                # kata polos hilang: onset di antara tetangga bertag
                before = tagged[i1 - 1][0] if i1 > 0 else None
                after = tagged[i2][0] if i2 < len(tagged) else None
                new_words = plain[j1:j2]
                # replace: kata bertag tetap dipakai bila mirip awalannya
                if tag == "replace" and i2 > i1:
                    merged += tagged[i1:i2]
                    new_words = [w for w in new_words
                                 if _n(w[0]) not in
                                 [_n(x[1]) for x in tagged[i1:i2]]]
                for k, (w, plain_start) in enumerate(new_words):
                    if before is not None and after is not None:
                        onset = before + (after - before) * \
                            (k + 1) / (len(new_words) + 1)
                    elif before is not None:
                        onset = before + 0.25 * (k + 1)
                    elif after is not None:
                        onset = max(0.0, after - 0.25 *
                                    (len(new_words) - k))
                    else:
                        onset = 0.25 * k
                    # kata polos muncul di bloknya sendiri; onset
                    # tidak boleh melewati awal blok itu +0,5 dtk
                    onset = min(onset, plain_start + 0.5)
                    if before is not None:
                        onset = max(onset, before + 0.05)
                    merged.append([onset, w])
            elif tag == "delete":
                merged += tagged[i1:i2]
        if merged:
            words = merged

    # Urutkan, buang duplikat persis (kata+onset sama dari pengulangan),
    # lalu end kata = onset kata berikut (dibatasi maks 1 detik agar
    # jeda diam tidak membuat caption menggantung).
    words.sort(key=lambda x: x[0])
    deduped = []
    for onset, w in words:
        if deduped and deduped[-1][1] == w \
                and abs(deduped[-1][0] - onset) < 0.05:
            continue
        if deduped and onset < deduped[-1][0]:
            onset = deduped[-1][0]
        deduped.append([onset, w])
    cues = []
    for i, (onset, w) in enumerate(deduped):
        nxt = deduped[i + 1][0] if i + 1 < len(deduped) else onset + 0.5
        end = min(max(nxt, onset + 0.12), onset + 1.0)
        cues.append([round(onset, 3), round(end, 3), w])
    return cues


def transcribe_whisper(video_path, language=None):
    """faster-whisper small CPU int8; audio via ffmpeg PCM float32 16kHz."""
    import numpy as np
    from faster_whisper import WhisperModel

    proc = subprocess.run(
        ["ffmpeg", "-v", "error", "-i", str(video_path),
         "-vn", "-ac", "1", "-ar", "16000", "-f", "f32le", "-"],
        capture_output=True)
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg decode audio gagal: "
                           f"{proc.stderr.decode(errors='ignore')[-300:]}")
    audio = np.frombuffer(proc.stdout, dtype=np.float32)
    if audio.size == 0:
        raise RuntimeError("Audio kosong — video sumber tidak punya trek audio?")
    model = WhisperModel(WHISPER_MODEL, device="cpu", compute_type="int8")
    # Bahasa dari pengaturan project (id/en); selain itu auto-detect.
    lang = language if language in ("id", "en") else None
    segments, _ = model.transcribe(audio, vad_filter=True, language=lang,
                                   word_timestamps=True)
    cues = []
    for s in segments:
        seg_words = getattr(s, "words", None) or []
        if seg_words:
            for w in seg_words:
                text = _clean_word(w.word)
                if text:
                    cues.append([round(float(w.start), 3),
                                 round(float(w.end), 3), text])
        elif s.text.strip():
            cues.append([float(s.start), float(s.end), s.text.strip()])
    if not cues:
        raise RuntimeError("Whisper tidak menemukan ucapan di video ini.")
    return cues


def align_cues_to_whisper(cues, whisper_cues):
    """Geser onset cue VTT ke onset Whisper untuk kata yang cocok.

    Teks tetap dari VTT (ASR YouTube lebih paham konteks), timing
    dari audio klip sendiri. Hanya diterapkan bila >=40% kata cocok;
    selain itu cue asli dikembalikan (mis. audio game menenggelamkan
    suara pembicara sehingga Whisper berhalusinasi).
    Return (cues, rasio_cocok).
    """
    import difflib
    def _n(w):
        return re.sub(r"[^a-z0-9]", "", w.lower())
    a = [_n(t) for _, _, t in cues]
    b = [_n(t) for _, _, t in whisper_cues]
    if not a or not b:
        return cues, 0.0
    sm = difflib.SequenceMatcher(None, a, b, autojunk=False)
    out = [list(c) for c in cues]
    matched = 0
    for tag, i1, i2, j1, j2 in sm.get_opcodes():
        if tag != "equal":
            continue
        for k in range(i2 - i1):
            ws, we, _ = whisper_cues[j1 + k]
            # hanya geser bila masuk akal (<1,5 dtk dari VTT)
            if abs(ws - out[i1 + k][0]) <= 1.5:
                dur = max(out[i1 + k][1] - out[i1 + k][0], 0.12)
                out[i1 + k][0] = round(ws, 3)
                out[i1 + k][1] = round(max(we, ws + min(dur, 1.0)), 3)
                matched += 1
    ratio = matched / len(cues)
    if ratio < 0.4:
        return cues, ratio
    out.sort(key=lambda c: c[0])
    for i in range(1, len(out)):
        if out[i][0] < out[i - 1][0]:
            out[i][0] = out[i - 1][0]
        if out[i][1] <= out[i][0]:
            out[i][1] = out[i][0] + 0.12
    return out, ratio


def transcribe_range(video_path, start, end, language=None):
    """Whisper word timestamps hanya untuk rentang klip (relatif)."""
    import numpy as np
    from faster_whisper import WhisperModel
    proc = subprocess.run(
        ["ffmpeg", "-v", "error", "-ss", str(start), "-t",
         str(end - start), "-i", str(video_path),
         "-vn", "-ac", "1", "-ar", "16000", "-f", "f32le", "-"],
        capture_output=True)
    audio = np.frombuffer(proc.stdout, dtype=np.float32)
    if audio.size == 0:
        return []
    model = WhisperModel(WHISPER_MODEL, device="cpu",
                         compute_type="int8")
    lang = language if language in ("id", "en") else None
    segments, _ = model.transcribe(
        audio, vad_filter=True, language=lang, word_timestamps=True,
        condition_on_previous_text=False)
    cues = []
    for seg in segments:
        for w in (getattr(seg, "words", None) or []):
            text = _clean_word(w.word)
            if text:
                cues.append([round(float(w.start), 3),
                             round(float(w.end), 3), text])
    return cues


# IP datacenter (GitHub Actions) kena "Sign in to confirm you're not a
# bot" walau client diganti (run #2 tetap diblokir). Perbaikan: PO Token
# dari provider bgutil yang jalan sebagai service container di workflow
# (127.0.0.1:4416) + plugin bgutil-ytdlp-pot-provider di requirements.
# Client mweb TIDAK lagi di depan: format mweb sekarang SABR-only
# (di-skip yt-dlp, "page needs to be reloaded") sehingga run gagal
# walau PO token ada. Urutan: tv, web_safari, android_vr, ios, lalu
# mweb terakhir sebagai fallback. Cookies akun cadangan (secret
# YT_COOKIES -> file YT_COOKIES_FILE) ditambah bila tersedia: IP
# datacenter GitHub paling sering kena cek bot, cookies + PO token
# peluang lolosnya paling besar.
# Tantangan JS YouTube (n-sig/EJS) wajib JS runtime: Deno dipasang
# workflow (denoland/setup-deno), solver dari paket yt-dlp-ejs
# (ekstra "default" di requirements) + --remote-components ejs:github
# sebagai cadangan bila paket belum terpasang.
YT_EXTRACTOR_ARGS = ("youtube:player_client="
                     "tv,web_safari,android_vr,ios,mweb")
POT_EXTRACTOR_ARGS = "youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416"
YT_FORMAT = ("bv*[height<=720][vcodec^=avc1]+ba[ext=m4a]/"
             "bv*[height<=720]+ba/b[height<=720]/b")
# Sumber lebih dari 2 jam tidak diunduh utuh: analisis dari VTT,
# lalu hanya potongan tiap momen yang diunduh (--download-sections).
LONG_SOURCE_SECONDS = 2 * 60 * 60
# Mode download: bucket Supabase free menolak file >50 MB (EntityTooLarge),
# jadi batas aman 45 MB; tolak SEBELUM unduh penuh bila estimasi melebihi.
MAX_DOWNLOAD_BYTES = 45 * 1024 * 1024


# SUPPORT ALL URL: semua situs yang didukung yt-dlp (1.000+ extractor):
# YouTube, TikTok, Instagram, Facebook, X, Vimeo, Twitch, Dailymotion, dll.
# Argumen khusus YouTube (player_client/PO token/EJS) HANYA untuk YouTube;
# platform lain memakai extractor bawaannya. Sebagian situs (Instagram/
# Facebook/X/TikTok tertentu) bisa meminta login -> error jujur per platform.
PLATFORMS = [
    ("YouTube", ("youtube.com", "youtu.be", "youtube-nocookie.com")),
    ("TikTok", ("tiktok.com",)),
    ("Instagram", ("instagram.com",)),
    ("Facebook", ("facebook.com", "fb.watch", "fb.com")),
    ("X", ("x.com", "twitter.com")),
    ("Vimeo", ("vimeo.com",)),
    ("Twitch", ("twitch.tv",)),
    ("Dailymotion", ("dailymotion.com", "dai.ly")),
    ("Reddit", ("reddit.com", "redd.it")),
    ("SoundCloud", ("soundcloud.com",)),
]

def platform_of(url):
    """Nama platform dari host URL; 'this site' bila tidak dikenal."""
    try:
        from urllib.parse import urlparse
        host = (urlparse(str(url or "")).hostname or "").lower()
    except Exception:
        host = ""
    for name, domains in PLATFORMS:
        if any(host == d or host.endswith("." + d) for d in domains):
            return name
    return host or "this site"

def friendly_download_error(url, stderr, what="download"):
    """Pesan error jujur per platform, bukan dump stderr mentah."""
    platform = platform_of(url)
    text = str(stderr or "")
    low = text.lower()
    if any(k in low for k in ("sign in", "login", "log in", "cookies",
                              "authentication", "not a bot", "confirm your age",
                              "age-restricted", "private", "followers only",
                              "this account is private")):
        return (f"{platform} requires login for this video, so CLIPGEN "
                "could not access it. Try a public video link, or upload "
                "the file instead.")
    if any(k in low for k in ("unsupported url", "no suitable extractor",
                              "unable to extract", "unsupported site")):
        return (f"This link from {platform} is not supported yet. "
                "CLIPGEN supports YouTube, TikTok, Instagram, Facebook, "
                "X, Vimeo and 1,000+ sites via yt-dlp — try another "
                "link or upload the file.")
    if any(k in low for k in ("404", "not found", "unavailable",
                              "removed", "deleted", "does not exist")):
        return (f"This {platform} video was not found or is no longer "
                "available. Check the link and try again.")
    if any(k in low for k in ("geo", "country", "region", "blocked")):
        return (f"This {platform} video is blocked in our server region. "
                "Try another link or upload the file instead.")
    tail = text.strip().splitlines()[-1][:220] if text.strip() else ""
    return (f"Could not {what} this {platform} video. "
            + (f"({tail}) " if tail else "")
            + "Try again, another link, or upload the file.")


def ytdlp_cmd(url=None):
    """Perintah dasar yt-dlp untuk URL apa pun (1.000+ situs).

    Extractor-args player_client + PO token + EJS hanya untuk YouTube;
    platform lain (TikTok/IG/FB/X/Vimeo/dll) memakai extractor bawaannya.
    """
    is_youtube = platform_of(url) == "YouTube"
    import shlex
    cmd = [sys.executable, "-m", "yt_dlp", "--no-playlist",
           "--ignore-errors"]  # subtitle 429 tidak boleh membatalkan video
    # JS runtime untuk EJS challenge solver: Deno (workflow) utama,
    # Node cadangan lokal. Tanpa runtime, format SABR/n-sig gagal.
    import shutil
    if is_youtube:
        for runtime in ("deno", "node"):
            if shutil.which(runtime):
                cmd += ["--js-runtimes", runtime]
                break
        cmd += ["--remote-components", "ejs:github"]
        if os.environ.get("YTDLP_NO_PLAYER_CLIENT") != "1":
            cmd += ["--extractor-args", YT_EXTRACTOR_ARGS]
    # Provider PO token hanya ada di GitHub Actions; run lokal bisa
    # mematikannya (YTDLP_NO_POT=1) dan menambah argumen (mis.
    # YTDLP_EXTRA_ARGS=--no-check-certificates).
    if is_youtube and os.environ.get("YTDLP_NO_POT") != "1":
        cmd += ["--extractor-args", POT_EXTRACTOR_ARGS]
    cookies = os.environ.get("YT_COOKIES_FILE", "")
    if cookies and Path(cookies).is_file() \
            and Path(cookies).stat().st_size > 0:
        cmd += ["--cookies", cookies]
    cmd += shlex.split(os.environ.get("YTDLP_EXTRA_ARGS", ""))
    return cmd


def _cues_from_vtts(work):
    for vtt in sorted(work.glob("source.*.vtt")):
        cues = parse_vtt(vtt)
        if cues:
            return cues
    return None


def probe_source(url, work):
    """Ambil durasi + subtitle saja (tanpa video).

    Return (duration_seconds|None, cues|None). Dipakai untuk memutuskan
    jalur potongan pada video panjang sebelum unduh utuh yang boros.
    """
    cmd = ytdlp_cmd(url) + [
        "--skip-download", "--write-auto-subs", "--write-subs",
        "--sub-langs", "id.*,en.*", "--sub-format", "vtt",
        "--print", "%(duration)s",
        "-o", str(work / "source.%(ext)s"), url]
    r = subprocess.run(cmd, capture_output=True, text=True)
    duration = None
    for line in reversed(r.stdout.splitlines()):
        try:
            duration = float(line.strip())
            break
        except ValueError:
            continue
    return duration, _cues_from_vtts(work)


def download(url, work):
    """Unduh maks 720p + subtitle otomatis. Return (video_path, cues|None).

    Satu panggilan yt-dlp mengambil video sekaligus subtitle, jadi
    extractor-args anti-bot-block berlaku untuk keduanya.
    """
    cmd = ytdlp_cmd(url) + [
           "-f", YT_FORMAT,
           "--merge-output-format", "mp4",
           "--write-auto-subs", "--write-subs",
           "--sub-langs", "id.*,en.*", "--sub-format", "vtt",
           "-o", str(work / "source.%(ext)s"), url]
    r = subprocess.run(cmd, capture_output=True, text=True)
    videos = sorted(work.glob("source.mp4")) or \
        [p for p in work.glob("source.*") if p.suffix != ".vtt"]
    if not videos:
        raise RuntimeError(friendly_download_error(url, r.stderr))
    return videos[0], _cues_from_vtts(work)


def media_duration(path):
    """Durasi detik via ffprobe; None bila tidak terbaca."""
    r = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "format=duration",
         "-of", "default=noprint_wrappers=1:nokey=1", str(path)],
        capture_output=True, text=True)
    try:
        return float(r.stdout.strip())
    except ValueError:
        return None


ALLOWED_HEIGHTS = (144, 240, 360, 480, 720, 1080)


def yt_format(max_height):
    h = max_height if max_height in ALLOWED_HEIGHTS else 720
    return (f"bv*[height<={h}][vcodec^=avc1]+ba[ext=m4a]/"
            f"bv*[height<={h}]+ba/b[height<={h}]/b")


def probe_download_size(url, max_height):
    """Estimasi ukuran format terpilih tanpa mengunduh; None bila tak diketahui."""
    cmd = ytdlp_cmd(url) + ["-f", yt_format(max_height), "--skip-download",
           "--print", "%(filesize,filesize_approx)s", url]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        for line in reversed(r.stdout.strip().splitlines()):
            if line.strip().isdigit():
                return int(line.strip())
    except Exception:
        pass
    return None


def download_full(url, work, max_height=720):
    """Unduh video UTUH maks max_height (mode download). Return path MP4.

    --max-filesize menghentikan unduhan yang ukurannya diketahui
    melebihi batas; ukuran akhir tetap dicek manual karena estimasi
    yt-dlp tidak selalu tersedia (format gabungan video+audio).
    """
    est = probe_download_size(url, max_height)
    if est and est > MAX_DOWNLOAD_BYTES:
        raise RuntimeError(
            f"Full video at {max_height}p is about {est/(1024*1024):.0f} MB, "
            f"over the {MAX_DOWNLOAD_BYTES//(1024*1024)} MB storage limit. "
            "Pick a lower resolution (360p/480p) or use AI Auto / Manual Cut.")
    cmd = ytdlp_cmd(url) + [
           "-f", yt_format(max_height),
           "--merge-output-format", "mp4",
           "--max-filesize", f"{MAX_DOWNLOAD_BYTES // (1024 * 1024)}M",
           "-o", str(work / "full.%(ext)s"), url]
    r = subprocess.run(cmd, capture_output=True, text=True)
    videos = sorted(work.glob("full.mp4")) or \
        [p for p in work.glob("full.*") if p.suffix != ".part"]
    videos = [v for v in videos if v.stat().st_size > 0]
    if not videos:
        raise RuntimeError(
            friendly_download_error(url, r.stderr, "download")
            + f" (Full-video limit: "
            f"{MAX_DOWNLOAD_BYTES // (1024 * 1024)} MB.)")
    video = videos[0]
    size = video.stat().st_size
    if size > MAX_DOWNLOAD_BYTES:
        raise RuntimeError(
            f"Full video is {size / (1024 * 1024):.0f} MB, over the "
            f"{MAX_DOWNLOAD_BYTES // (1024 * 1024)} MB download limit. "
            "Pick a lower resolution or use AI Auto / Manual Cut instead.")
    return video


def process_download(sb, job, project):
    """Mode download: unduh utuh -> bucket clips -> 1 baris clips."""
    url = project.get("sumber_url")
    if not url:
        raise RuntimeError("Full-video download needs a video URL.")
    with tempfile.TemporaryDirectory(prefix="clipgen-") as tmp:
        work = Path(tmp)
        cfg = project.get("pengaturan") or {}
        max_height = cfg.get("max_height") or 720
        set_stage(sb, job, f"mengunduh video utuh (maks {max_height}p)")
        video = download_full(url, work, max_height)
        duration = media_duration(video)
        title = str(project.get("judul") or "Full video").strip()[:120]
        slug = re.sub(r"[^A-Za-z0-9]+", "-", title).strip("-")[:40] \
            or "full-video"
        base = f"{job['user_id']}/{project['id']}/00_{slug}-FULL"
        set_stage(sb, job, "mengunggah video utuh ke Library")
        mp4_path = sb.upload("clips", f"{base}.mp4", video, "video/mp4")
        sb.insert("clips", {
            "project_id": project["id"], "user_id": job["user_id"],
            "judul": title, "hook": "FULL VIDEO",
            "mulai_detik": 0, "selesai_detik": duration,
            "durasi_detik": duration, "viral_score": None,
            "kategori": "Download",
            "alasan": f"Full video download (max {max_height}p)",
            "storage_path": mp4_path, "srt_path": None})
        log(f"download utuh selesai: {mp4_path} "
            f"({video.stat().st_size / (1024 * 1024):.1f} MB, "
            f"durasi {duration})")
    sb.patch(f"/projects?id=eq.{project['id']}",
             {"status": "done", "updated_at": now_iso()})
    sb.patch(f"/jobs?id=eq.{job['id']}",
             {"status": "done", "tahap": "selesai",
              "selesai_pada": now_iso(), "error": None})
    log(f"job {job['id']} done: download utuh")


def download_section(url, start, end, dest):
    """Unduh hanya potongan start-end detik (video panjang)."""
    cmd = ytdlp_cmd(url) + [
        "--download-sections", f"*{start}-{end}",
        "--force-keyframes-at-cuts",
        "-f", YT_FORMAT,
        "--merge-output-format", "mp4",
        "-o", str(dest), url]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if not dest.exists() or dest.stat().st_size == 0:
        raise RuntimeError(friendly_download_error(url, r.stderr))
    return dest


# --------------------------------------------------------------- analisis
EMOTION_WORDS = {
    "gila", "mustahil", "rahasia", "bahaya", "menakutkan", "mengejutkan",
    "terbesar", "pertama", "terakhir", "jangan", "harus", "wajib", "gratis",
    "kaya", "miskin", "bangkrut", "menangis", "tertawa", "marah", "takut",
    "percaya", "bohong", "jujur", "salah", "benar", "menyesal", "fomo",
    "viral", "meledak", "runtuh", "hancur", "nol", "sejuta", "miliar",
    "triliun", "kuadriliun", "burn", "dicuri", "bocor", "bullshit",
    "never", "always", "secret", "shocking", "crazy", "insane", "million",
    "billion", "zero", "free", "dangerous", "biggest", "first", "last",
    "fear", "greed", "crash", "explode", "rich", "broke",
}
NUMBER_RE = re.compile(
    r"(\d[\d.,]*\s*(%|persen|juta|miliar|triliun|ribu|dolar|rupiah|tahun|"
    r"sen|bitcoin|btc|eth)?|\$\s?\d)", re.IGNORECASE)


def _window_text(cues, start, end):
    return " ".join(t for s, e, t in cues if e > start and s < end)


def _score_window(cues, start, end):
    text = _window_text(cues, start, end)
    if not text:
        return 0.0, []
    low = text.lower()
    reasons, score = [], 0.0
    numbers = NUMBER_RE.findall(text)
    if numbers:
        score += min(len(numbers), 6) * 6
        reasons.append(f"{len(numbers)} angka/nilai konkret")
    hits = [w for w in EMOTION_WORDS if re.search(rf"\b{re.escape(w)}\b", low)]
    if hits:
        score += min(len(hits), 8) * 5
        reasons.append("kata pemancing: " + ", ".join(sorted(hits)[:5]))
    if text.count("?"):
        score += min(text.count("?"), 3) * 4
        reasons.append(f"{text.count('?')} pertanyaan")
    if "!" in text:
        score += 4
        reasons.append("seruan/penekanan")
    score += min(len(low.split()) / max(end - start, 1), 3.0) * 6
    head = _window_text(cues, start, start + 3).lower()
    if NUMBER_RE.search(head) or any(
            re.search(rf"\b{re.escape(w)}\b", head) for w in EMOTION_WORDS):
        score += 10
        reasons.append("hook kuat di detik pertama")
    return score, reasons


def _make_hook(cues, start, end):
    # Cue kini per kata: nilai jendela 6 kata berurutan, bukan cue utuh.
    words = _cue_words(cues, start, end)
    best, best_score = "", -1
    for i in range(len(words)):
        window = words[i:i + 6]
        if len(window) < 3:
            break
        text = " ".join(w[2] for w in window)
        sc, _ = _score_window(
            [(window[0][0], window[-1][1], text)],
            window[0][0], window[-1][1])
        if sc > best_score:
            best, best_score = text, sc
    words_out = re.sub(r"\[.*?\]", "", best).strip(" ,.").split()
    return " ".join(words_out[:6]).upper() or "MOMEN TERBAIK"


def _keywords(cues, start, end):
    text = _window_text(cues, start, end)
    keys = [m.group(0).strip() for m in NUMBER_RE.finditer(text)]
    keys += [w for w in EMOTION_WORDS
             if re.search(rf"\b{re.escape(w)}\b", text.lower())]
    seen, out = set(), []
    for k in sorted(keys, key=len, reverse=True):
        if k.lower() not in seen:
            seen.add(k.lower())
            out.append(k)
    return out[:10]


def find_moments(cues, clip_duration=30, clip_count=5):
    if not cues:
        return []
    total_end = cues[-1][1]
    duration = min(float(clip_duration), total_end)
    candidates, start = [], 0.0
    while start + duration <= total_end + 0.01:
        score, reasons = _score_window(cues, start, start + duration)
        if score > 0:
            candidates.append((score, start, start + duration, reasons))
        start += 5.0
    if not candidates:
        candidates = [(1.0, 0.0, total_end, ["video pendek, klip utuh"])]
    candidates.sort(key=lambda c: -c[0])
    chosen = []
    for score, s, e, reasons in candidates:
        if any(s < c["end"] and e > c["start"] for c in chosen):
            continue
        chosen.append({
            "start": round(s, 2), "end": round(e, 2),
            "duration": round(e - s, 2), "_raw": score,
            "reasons": reasons, "hook": _make_hook(cues, s, e),
            "keywords": _keywords(cues, s, e)})
        if len(chosen) >= clip_count:
            break
    top = max(c["_raw"] for c in chosen) or 1
    for c in chosen:
        c["viral_score"] = int(round(40 + 60 * c.pop("_raw") / top))
    chosen.sort(key=lambda c: -c["viral_score"])
    return chosen


# ----------------------------------------------------------------- render
def _ass_time(t):
    return f"{int(t // 3600)}:{int(t % 3600 // 60):02d}:{t % 60:05.2f}"


def _srt_time(t):
    ms = int(round((t - int(t)) * 1000))
    return (f"{int(t // 3600):02d}:{int(t % 3600 // 60):02d}:"
            f"{int(t % 60):02d},{ms:03d}")


def _cue_words(cues, start, end):
    """Ledakkan cue jadi kata [onset, end, kata] di rentang klip.

    Cue per kata (VTT bertag/Whisper) memakai waktu aslinya; cue
    multi-kata lama diinterpolasi di dalam cue-nya saja sebagai
    fallback. Kata yang mulai sebelum klip tapi masih terdengar di
    awal klip ikut ditampilkan dari detik 0 klip.
    """
    words = []
    for s, e, t in cues:
        if e <= start or s >= end:
            continue
        t = re.sub(r"\[.*?\]", "", t).strip()
        if not t:
            continue
        parts = t.replace("\n", " ").split()
        if len(parts) == 1:
            words.append([max(s, start), min(e, end), parts[0]])
        else:
            span = max(e - s, 0.1)
            for j, w in enumerate(parts):
                ws = s + span * j / len(parts)
                we = s + span * (j + 1) / len(parts)
                if we <= start or ws >= end:
                    continue
                words.append([max(ws, start), min(we, end), w])
    words.sort(key=lambda x: x[0])
    return words


def phrases(cues, start, end):
    """Frasa caption 2–4 kata dari waktu kata ASLI.

    Frasa mulai tepat saat kata pertamanya diucapkan dan selesai
    saat kata terakhirnya selesai — bukan pembagian proporsional
    yang membuat caption delay. Kelompok diputus pada tanda baca
    akhir, jeda diam >0,8 dtk, durasi >2,2 dtk, atau 4 kata.
    Hasil urut, tidak overlap mundur, di dalam [start, end].
    """
    words = _cue_words(cues, start, end)
    groups, cur = [], []
    for w in words:
        if cur:
            gap = w[0] - cur[-1][1]
            if len(cur) >= 4 or gap > 0.8 \
                    or w[1] - cur[0][0] > 2.2 \
                    or cur[-1][2].rstrip("\"'”’)]").endswith((".", "?", "!")):
                groups.append(cur)
                cur = []
        cur.append(w)
    if cur:
        # Kata tunggal sisa digabung ke frasa sebelumnya bila jedanya
        # kecil, supaya tidak ada caption 1 kata yang berkedip.
        if len(cur) == 1 and groups and len(groups[-1]) < 5 \
                and cur[0][0] - groups[-1][-1][1] <= 0.8:
            groups[-1] += cur
        else:
            groups.append(cur)
    out = []
    for g in groups:
        s = max(g[0][0], start)
        e = min(max(g[-1][1], s + 0.2), end)
        txt = " ".join(w[2] for w in g).strip(" ,")
        if txt and e > s:
            out.append([s, e, txt])
    # Rapikan overlap: frasa tidak boleh melewati awal frasa berikut.
    for i in range(len(out) - 1):
        if out[i][1] > out[i + 1][0]:
            out[i][1] = max(out[i][0] + 0.1, out[i + 1][0])
    return [(s, e, t) for s, e, t in out if e > s]


def _highlight(text, keys):
    for k in sorted(keys, key=len, reverse=True):
        text = re.compile(re.escape(k), re.IGNORECASE).sub(
            lambda mo: r"{\c&H0000FFFF&}" + mo.group(0) + r"{\c&H00FFFFFF&}",
            text)
    return text


def write_ass(path, cues, moment):
    start, end = moment["start"], moment["end"]
    hook = moment["hook"].replace(":", " ").strip()
    words = hook.split()
    if len(words) > 4:
        hook = (" ".join(words[:len(words) // 2]) + r"\N"
                + " ".join(words[len(words) // 2:]))
    lines = [
        "[Script Info]", "ScriptType: v4.00+", "PlayResX: 1080",
        "PlayResY: 1920", "WrapStyle: 0", "",
        "[V4+ Styles]",
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, "
        "OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, "
        "ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, "
        "Alignment, MarginL, MarginR, MarginV, Encoding",
        "Style: Cap,DejaVu Sans,96,&H00FFFFFF,&H0000FFFF,&H00000000,"
        "&H64000000,-1,0,0,0,100,100,0,0,1,8,3,5,40,40,0,1",
        "Style: Hook,DejaVu Sans,62,&H0000FFFF,&H0000FFFF,&H00000000,"
        "&H96000000,-1,0,0,0,100,100,0,0,3,14,0,8,40,40,120,1",
        "", "[Events]",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, "
        "MarginV, Effect, Text",
        f"Dialogue: 1,{_ass_time(0)},{_ass_time(end - start)},Hook,,0,0,0,,{hook}",
    ]
    # Highlight kata-per-kata mengikuti onset asli tiap kata,
    # supaya caption terasa pas dengan suara (bukan frasa statis
    # yang muncul utuh sebelum semua katanya diucapkan).
    words = _cue_words(cues, start, end)
    groups, cur = [], []
    for w in words:
        if cur:
            gap = w[0] - cur[-1][1]
            if len(cur) >= 4 or gap > 0.8 \
                    or w[1] - cur[0][0] > 2.2 \
                    or cur[-1][2].rstrip("\"'”’)]").endswith(
                        (".", "?", "!")):
                groups.append(cur)
                cur = []
        cur.append(w)
    if cur:
        if len(cur) == 1 and groups and len(groups[-1]) < 5 \
                and cur[0][0] - groups[-1][-1][1] <= 0.8:
            groups[-1] += cur
        else:
            groups.append(cur)
    for g in groups:
        g_start, g_end = g[0][0], min(max(g[-1][1], g[0][0] + 0.2), end)
        for idx, w in enumerate(g):
            ev_start = w[0] if idx else g_start
            ev_end = g[idx + 1][0] if idx + 1 < len(g) else g_end
            if ev_end <= ev_start:
                ev_end = ev_start + 0.08
            parts = []
            for j, gw in enumerate(g):
                txt = gw[2].upper().replace("{", "").replace("}", "")
                if j == idx:
                    txt = r"{\c&H0000FFFF&}" + txt + r"{\c&H00FFFFFF&}"
                parts.append(txt)
            lines.append(
                r"Dialogue: 0,%s,%s,Cap,,0,0,0,,{\pos(540,1520)}%s"
                % (_ass_time(ev_start - start),
                   _ass_time(min(ev_end, end) - start),
                   " ".join(parts)))
    Path(path).write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_srt(path, cues, moment):
    blocks = [f"{i}\n{_srt_time(s - moment['start'])} --> "
              f"{_srt_time(e - moment['start'])}\n{t}\n"
              for i, (s, e, t) in enumerate(
                  phrases(cues, moment["start"], moment["end"]), 1)]
    Path(path).write_text("\n".join(blocks), encoding="utf-8")


def render_clip(video_path, cues, moment, out_mp4, work_dir):
    """Format standar pemilik: 1080x1920, video utuh di tengah, blur
    atas-bawah, hook kuning plate hitam, caption besar kata kunci kuning,
    TANPA branding, audio -14 LUFS. Plus SRT di samping MP4."""
    start, end = moment["start"], moment["end"]
    ass = work_dir / (out_mp4.stem + ".ass")
    write_ass(ass, cues, moment)
    write_srt(out_mp4.with_suffix(".srt"), cues, moment)
    probe = subprocess.run(
        ["ffprobe", "-v", "error", "-select_streams", "v:0",
         "-show_entries", "stream=width,height", "-of", "csv=p=0",
         str(video_path)], capture_output=True, text=True, check=True)
    src_w, src_h = [int(x) for x in probe.stdout.strip().split(",")[:2]]
    fg_h = min(int(round(1080 * src_h / src_w / 2)) * 2, 1920)
    y = (1920 - fg_h) // 2
    fc = (
        f"[0:v]trim=start={start}:end={end},setpts=PTS-STARTPTS,split=2[a][b];"
        "[a]scale=1080:1920:force_original_aspect_ratio=increase,"
        "crop=1080:1920,gblur=sigma=40,eq=brightness=-0.12[bg];"
        f"[b]scale=1080:{fg_h}:flags=lanczos[fg];"
        f"[bg][fg]overlay=0:{y},subtitles={ass}[vout];"
        f"[0:a]atrim=start={start}:end={end},asetpts=PTS-STARTPTS,"
        "loudnorm=I=-14:TP=-1.5:LRA=11[aout]")
    r = subprocess.run(
        ["ffmpeg", "-y", "-v", "error", "-i", str(video_path),
         "-filter_complex", fc, "-map", "[vout]", "-map", "[aout]",
         "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "19",
         "-c:a", "aac", "-b:a", "160k", "-movflags", "+faststart",
         str(out_mp4)], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"ffmpeg gagal render klip: {r.stderr[-500:]}")
    return out_mp4


# -------------------------------------------------------------------- run
def parse_settings(project):
    cfg = project.get("pengaturan") or {}
    try:
        count = int(cfg.get("clip_count") or 5)
    except (TypeError, ValueError):
        count = 5  # 'auto'
    try:
        duration = int(cfg.get("duration") or cfg.get("clip_duration") or 30)
    except (TypeError, ValueError):
        duration = 30
    language = cfg.get("subtitle_language")
    return (max(1, min(count, 20)), max(5, min(duration, 180)),
            language if language in ("id", "en") else None)


def process(sb, job):
    projects = sb.get(f"/projects?id=eq.{job['project_id']}&select=*")
    if not projects:
        raise RuntimeError(f"Project {job['project_id']} tidak ditemukan.")
    project = projects[0]
    url = project.get("sumber_url")
    storage_path = project.get("storage_path")
    if not url and not storage_path:
        raise RuntimeError("Project tidak punya sumber_url maupun "
                           "storage_path (file upload).")
    count, duration, language = parse_settings(project)
    cfg = project.get("pengaturan") or {}
    manual = cfg.get("mode") == "manual"
    manual_start = manual_end = None
    if manual:
        try:
            manual_start = float(cfg["manual_start"])
            manual_end = float(cfg["manual_end"])
        except (KeyError, TypeError, ValueError):
            raise RuntimeError("Mode manual tanpa manual_start/manual_end valid.")
        if manual_start < 0 or not manual_end > manual_start \
                or not 5 <= manual_end - manual_start <= 180:
            raise RuntimeError("Rentang manual harus 5-180 detik, selesai>mulai.")
    sb.patch(f"/projects?id=eq.{project['id']}", {"status": "processing"})
    if cfg.get("mode") == "download":
        process_download(sb, job, project)
        return

    with tempfile.TemporaryDirectory(prefix="clipgen-") as tmp:
        work = Path(tmp)
        if storage_path:
            # Sumber dari upload user di bucket privat 'videos'.
            set_stage(sb, job, "mengunduh file upload dari Storage")
            ext = Path(storage_path).suffix.lower() or ".mp4"
            if ext not in (".mp4", ".mov", ".webm", ".mkv", ".avi", ".m4v"):
                ext = ".mp4"
            video = sb.download("videos", storage_path,
                                work / f"source{ext}")
            cues = None  # file upload tidak punya subtitle otomatis
        long_source = False
        if not storage_path:
            set_stage(sb, job, "memeriksa durasi + subtitle sumber")
            src_duration, cues = probe_source(url, work)
            if src_duration and cues and (src_duration > LONG_SOURCE_SECONDS
                    or (manual and src_duration > 1800)):
                # Video >2 jam: jangan unduh utuh. Analisis dari VTT,
                # tiap momen diunduh per potongan di loop render.
                long_source = True
                video = None
                log(f"sumber panjang {src_duration:.0f} dtk: "
                    "jalur potongan per momen")
            else:
                set_stage(sb, job, f"mengunduh video {platform_of(url)}")
                video, dl_cues = download(url, work)
                cues = cues or dl_cues
        if manual and long_source and not cues:
            cues = []
        if not cues and not long_source:
            set_stage(sb, job, "transkrip Whisper")
            cues = transcribe_whisper(video, language)
        if manual:
            set_stage(sb, job, "potong manual")
            hook = str(cfg.get("manual_hook") or "").strip().upper()[:80] \
                or (_make_hook(cues, manual_start, manual_end)
                    if cues else "POTONGAN MANUAL")
            moments = [{
                "start": round(manual_start, 2),
                "end": round(manual_end, 2),
                "duration": round(manual_end - manual_start, 2),
                "reasons": ["dipilih manual oleh pengguna"],
                "hook": hook,
                "keywords": _keywords(cues, manual_start, manual_end)
                if cues else [],
                "viral_score": None, "kategori": "Manual"}]
        else:
            set_stage(sb, job, "analisis momen")
            moments = find_moments(cues, duration, count)
        if not moments:
            raise RuntimeError("Tidak ada momen yang bisa dipotong "
                               "dari transkrip.")
        for i, moment in enumerate(moments, 1):
            set_stage(sb, job, f"render klip {i}/{len(moments)}")
            slug = re.sub(r"[^A-Za-z0-9]+", "-",
                          moment["hook"]).strip("-")[:40] or "klip"
            name = f"{i:02d}_{slug}"
            out = work / f"{name}.mp4"
            clip_cues = cues
            clip_video, clip_moment = video, moment
            if long_source:
                # Unduh potongan momen ini saja; cue + momen digeser
                # relatif ke awal potongan untuk render.
                section = work / f"section{i}.mp4"
                download_section(url, moment["start"], moment["end"],
                                 section)
                clip_video = section
                clip_moment = dict(
                    moment, start=0.0,
                    end=moment["end"] - moment["start"])
                clip_cues = [[s - moment["start"],
                              e - moment["start"], t]
                             for s, e, t in cues
                             if e > moment["start"]
                             and s < moment["end"]]
            if url:
                # Timing caption dari audio klip sendiri (Whisper),
                # teks tetap VTT; fallback VTT bila cocok <40%.
                try:
                    rel = [[s - moment["start"], e - moment["start"], t]
                           for s, e, t in cues
                           if e > moment["start"]
                           and s < moment["end"]]
                    if long_source:
                        wc = transcribe_range(
                            clip_video, 0,
                            moment["end"] - moment["start"], language)
                    else:
                        wc = transcribe_range(video, moment["start"],
                                              moment["end"], language)
                    aligned, ratio = align_cues_to_whisper(rel, wc)
                    log(f"align klip {i}: {ratio:.0%} kata cocok")
                    if ratio >= 0.4:
                        clip_cues = aligned if long_source else [
                            [s + moment["start"],
                             e + moment["start"], t]
                            for s, e, t in aligned]
                except Exception as exc:  # jangan gagalkan job
                    log(f"align klip {i} dilewati: {exc}")
            render_clip(clip_video, clip_cues, clip_moment, out, work)
            base = f"{job['user_id']}/{project['id']}/{name}"
            mp4_path = sb.upload("clips", f"{base}.mp4", out, "video/mp4")
            srt_path = sb.upload("clips", f"{base}.srt",
                                 out.with_suffix(".srt"),
                                 "application/x-subrip")
            sb.insert("clips", {
                "project_id": project["id"], "user_id": job["user_id"],
                "judul": moment["hook"].title(), "hook": moment["hook"],
                "mulai_detik": moment["start"],
                "selesai_detik": moment["end"],
                "durasi_detik": moment["duration"],
                "viral_score": moment["viral_score"],
                "kategori": moment.get("kategori"),
                "alasan": "; ".join(moment["reasons"]),
                "storage_path": mp4_path, "srt_path": srt_path})
            log(f"klip {i} selesai: {mp4_path} "
                f"(skor {moment['viral_score']})")
    sb.patch(f"/projects?id=eq.{project['id']}",
             {"status": "done", "updated_at": now_iso()})
    sb.patch(f"/jobs?id=eq.{job['id']}",
             {"status": "done", "tahap": "selesai",
              "selesai_pada": now_iso(), "error": None})
    log(f"job {job['id']} done: {len(moments)} klip")


def main():
    if DRY_RUN:
        log("DRY_RUN: rencana run worker CLIPGEN AI")
        log("1. klaim TARGET_JOB_ID saja (paralel) atau kuras antrean maks MAX_JOBS_PER_RUN")
        log("2. Klaim atomik PATCH status=processing "
            "(kondisional status terbaca; failed = retry)")
        log("3. Baca projects.sumber_url/storage_path + pengaturan "
            "clip_count/duration/subtitle_language")
        log("4. URL: probe durasi+subtitle; sumber >2 jam diunduh per "
            "potongan momen, selain itu unduh utuh maks 720p + subtitle "
            "otomatis id/en, "
            f"--extractor-args {YT_EXTRACTOR_ARGS} "
            f"--extractor-args {POT_EXTRACTOR_ARGS} "
            "--cookies $YT_COOKIES_FILE (bila secret YT_COOKIES ada); "
            "upload: unduh file dari bucket privat 'videos'")
        log(f"5. Tanpa subtitle: faster-whisper '{WHISPER_MODEL}' CPU int8 "
            "(bahasa id/en dari pengaturan, selain itu auto)")
        log("6. Analisis momen heuristik (skor viral 40-100 + alasan)")
        log("7. Render 1080x1920 blur bg + hook + caption, audio -14 LUFS")
        log("8. Upload MP4+SRT ke bucket clips: "
            "<user_id>/<project_id>/NN_HOOK.mp4")
        log("9. Insert clips, projects/jobs -> done; error -> failed+pesan")
        log("Tanpa job queued/failed: keluar 0. "
            "Tanpa jaringan/tulisan di dry-run.")
        return 0
    if not SUPABASE_URL or not SERVICE_KEY:
        log("ERROR: env SUPABASE_URL dan SUPABASE_SERVICE_KEY wajib diisi "
            "(GitHub Secrets).")
        return 2
    sb = Supabase()
    attempted = set()
    processed = 0
    failures = 0
    limit = 1 if TARGET_JOB_ID else MAX_JOBS_PER_RUN
    while processed < limit:
        if TARGET_JOB_ID:
            job = claim_job(sb, TARGET_JOB_ID)
        else:
            job = claim_next_job(sb, exclude_ids=attempted)
        if not job:
            break
        attempted.add(job["id"])
        processed += 1
        log("memproses job", job["id"], "project", job["project_id"],
            f"({processed}/{limit} run ini)")
        try:
            process(sb, job)
        except Exception as exc:  # error jujur ke database
            failures += 1
            msg = str(exc)[:1000]
            log("GAGAL:", msg)
            try:
                sb.patch(f"/jobs?id=eq.{job['id']}",
                         {"status": "failed", "tahap": "gagal",
                          "error": msg, "selesai_pada": now_iso()})
                sb.patch(f"/projects?id=eq.{job['project_id']}",
                         {"status": "failed", "updated_at": now_iso()})
            except Exception as patch_exc:
                log("gagal menulis status failed:", patch_exc)
            # lanjut ke job berikutnya: satu kegagalan tidak
            # memblokir pengunjung lain di antrean
    if processed == 0:
        log("tidak ada job untuk diproses, selesai")
        return 0
    log(f"run selesai: {processed} job dicoba, {failures} gagal")
    return 1 if failures == processed else 0


if __name__ == "__main__":
    sys.exit(main())
