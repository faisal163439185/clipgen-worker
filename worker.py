#!/usr/bin/env python3
"""CLIPGEN AI — worker pemrosesan klip (GitHub Actions, gratis).

Satu run = paling banyak SATU job:
  ambil job 'queued'/'failed' tertua dari Supabase (failed = retry) →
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


def claim_next_job(sb):
    """Ambil job queued/failed tertua dan klaim atomik.

    Job 'failed' ikut diambil agar kegagalan sementara (mis. blokir bot
    YouTube) ter-retry otomatis di run berikutnya. Klaim tetap kondisional
    pada status yang terbaca, jadi dua run bersamaan tidak bisa mengklaim
    job yang sama.
    """
    rows = sb.get("/jobs?status=in.(queued,failed)"
                  "&order=created_at.asc&limit=1"
                  "&select=id,project_id,user_id,created_at,status")
    if not rows:
        return None
    job = rows[0]
    if job["status"] == "failed":
        log("retry job failed", job["id"])
    claimed = sb.patch(
        f"/jobs?id=eq.{job['id']}&status=eq.{job['status']}",
        {"status": "processing", "tahap": "menyiapkan sumber video",
         "mulai_pada": now_iso(), "error": None})
    if not claimed:  # sudah diklaim run lain
        log("job", job["id"], "sudah diklaim worker lain, lewati")
        return None
    return job


def set_stage(sb, job, tahap):
    log(tahap)
    sb.patch(f"/jobs?id=eq.{job['id']}", {"tahap": tahap})


# ------------------------------------------------------------- transkrip
def parse_vtt(path):
    """Parse WebVTT subtitle otomatis (rolling caption didedupe)."""
    raw = Path(path).read_text(encoding="utf-8", errors="ignore")
    cues = []
    time_re = re.compile(
        r"(\d+):(\d+):(\d+)[.,](\d+)\s+-->\s+(\d+):(\d+):(\d+)[.,](\d+)")
    for block in re.split(r"\n\n+", raw):
        m = time_re.search(block)
        if not m:
            continue
        g = [int(x) for x in m.groups()]
        start = g[0] * 3600 + g[1] * 60 + g[2] + g[3] / 1000
        end = g[4] * 3600 + g[5] * 60 + g[6] + g[7] / 1000
        lines = [ln for ln in block.splitlines()
                 if "-->" not in ln and ln.strip() and not ln.strip().isdigit()]
        text = re.sub(r"\s+", " ",
                      re.sub(r"<[^>]+>", "", " ".join(lines))).strip()
        if not text:
            continue
        if cues and text.startswith(cues[-1][2]):
            cues[-1][1], cues[-1][2] = end, text
            continue
        if cues and cues[-1][2].endswith(text):
            cues[-1][1] = end
            continue
        cues.append([start, end, text])
    return cues


def transcribe_whisper(video_path):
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
    segments, _ = model.transcribe(audio, vad_filter=True)
    cues = [[float(s.start), float(s.end), s.text.strip()]
            for s in segments if s.text.strip()]
    if not cues:
        raise RuntimeError("Whisper tidak menemukan ucapan di video ini.")
    return cues


# IP datacenter (GitHub Actions) kena "Sign in to confirm you're not a
# bot" walau client diganti (run #2 tetap diblokir). Perbaikan: PO Token
# dari provider bgutil yang jalan sebagai service container di workflow
# (127.0.0.1:4416) + plugin bgutil-ytdlp-pot-provider di requirements.
# Client mweb di depan karena PO token paling efektif di client itu;
# sisanya fallback. Tanpa cookies.
YT_EXTRACTOR_ARGS = "youtube:player_client=mweb,web_safari,tv,android_vr"
POT_EXTRACTOR_ARGS = "youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416"


def download(url, work):
    """Unduh maks 720p + subtitle otomatis. Return (video_path, cues|None).

    Satu panggilan yt-dlp mengambil video sekaligus subtitle, jadi
    extractor-args anti-bot-block berlaku untuk keduanya.
    """
    import shlex
    cmd = [sys.executable, "-m", "yt_dlp", "--no-playlist",
           "--ignore-errors"]  # subtitle 429 tidak boleh membatalkan video
    if os.environ.get("YTDLP_NO_PLAYER_CLIENT") != "1":
        cmd += ["--extractor-args", YT_EXTRACTOR_ARGS]
    # Provider PO token hanya ada di GitHub Actions; run lokal bisa
    # mematikannya (YTDLP_NO_POT=1) dan menambah argumen (mis.
    # YTDLP_EXTRA_ARGS=--no-check-certificates).
    if os.environ.get("YTDLP_NO_POT") != "1":
        cmd += ["--extractor-args", POT_EXTRACTOR_ARGS]
    cmd += shlex.split(os.environ.get("YTDLP_EXTRA_ARGS", ""))
    cmd += [
           "-f", "bv*[height<=720][vcodec^=avc1]+ba[ext=m4a]/"
                 "bv*[height<=720]+ba/b[height<=720]/b",
           "--merge-output-format", "mp4",
           "--write-auto-subs", "--write-subs",
           "--sub-langs", "id.*,en.*", "--sub-format", "vtt",
           "-o", str(work / "source.%(ext)s"), url]
    r = subprocess.run(cmd, capture_output=True, text=True)
    videos = sorted(work.glob("source.mp4")) or \
        [p for p in work.glob("source.*") if p.suffix != ".vtt"]
    if not videos:
        raise RuntimeError(f"yt-dlp gagal mengunduh: {r.stderr[-500:]}")
    cues = None
    for vtt in sorted(work.glob("source.*.vtt")):
        cues = parse_vtt(vtt)
        if cues:
            break
    return videos[0], cues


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
    best, best_score = "", -1
    for s, e, t in cues:
        if e <= start or s >= end:
            continue
        sc, _ = _score_window([(s, e, t)], s, e)
        if sc > best_score and len(t.split()) >= 3:
            best, best_score = t, sc
    words = re.sub(r"\[.*?\]", "", best).strip(" ,.").split()
    return " ".join(words[:6]).upper() or "MOMEN TERBAIK"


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


def phrases(cues, start, end):
    """Frasa caption 2–4 kata, waktu proporsional per kata."""
    out = []
    for s, e, t in cues:
        if e <= start or s >= end:
            continue
        t = re.sub(r"\[.*?\]", "", t).strip()
        if not t:
            continue
        s, e = max(s, start), min(e, end)
        words = t.replace("\n", " ").split()
        chunks = [words[i:i + 4] for i in range(0, len(words), 4)]
        if len(chunks) > 1 and len(chunks[-1]) == 1:
            chunks[-2] += chunks[-1]
            chunks.pop()
        total = sum(len(c) for c in chunks)
        cur = s
        for c in chunks:
            dur = (e - s) * len(c) / total
            txt = " ".join(c).strip(" ,.")
            if txt:
                out.append((cur, cur + dur, txt))
            cur += dur
    return out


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
    for s, e, t in phrases(cues, start, end):
        txt = _highlight(t.upper(), moment.get("keywords", []))
        lines.append(r"Dialogue: 0,%s,%s,Cap,,0,0,0,,{\pos(540,1520)}%s"
                     % (_ass_time(s - start), _ass_time(e - start), txt))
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
    return max(1, min(count, 20)), max(5, min(duration, 180))


def process(sb, job):
    projects = sb.get(f"/projects?id=eq.{job['project_id']}&select=*")
    if not projects:
        raise RuntimeError(f"Project {job['project_id']} tidak ditemukan.")
    project = projects[0]
    url = project.get("sumber_url")
    if not url:
        raise RuntimeError("Project tidak punya sumber_url "
                           "(upload file belum didukung worker).")
    count, duration = parse_settings(project)
    sb.patch(f"/projects?id=eq.{project['id']}", {"status": "processing"})

    with tempfile.TemporaryDirectory(prefix="clipgen-") as tmp:
        work = Path(tmp)
        set_stage(sb, job, "mengunduh video sumber")
        video, cues = download(url, work)
        if not cues:
            set_stage(sb, job, "transkrip Whisper")
            cues = transcribe_whisper(video)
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
            render_clip(video, cues, moment, out, work)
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
        log("1. GET jobs status queued/failed tertua, limit 1 (service key)")
        log("2. Klaim atomik PATCH status=processing "
            "(kondisional status terbaca; failed = retry)")
        log("3. Baca projects.sumber_url + pengaturan clip_count/duration")
        log("4. yt-dlp unduh maks 720p + subtitle otomatis id/en, "
            f"--extractor-args {YT_EXTRACTOR_ARGS} "
            f"--extractor-args {POT_EXTRACTOR_ARGS}")
        log(f"5. Tanpa subtitle: faster-whisper '{WHISPER_MODEL}' CPU int8")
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
    job = claim_next_job(sb)
    if not job:
        log("tidak ada job queued/failed, selesai")
        return 0
    log("memproses job", job["id"], "project", job["project_id"])
    try:
        process(sb, job)
    except Exception as exc:  # error jujur ke database, bukan pura-pura
        msg = str(exc)[:1000]
        log("GAGAL:", msg)
        try:
            sb.patch(f"/jobs?id=eq.{job['id']}",
                     {"status": "failed", "tahap": "gagal", "error": msg,
                      "selesai_pada": now_iso()})
            sb.patch(f"/projects?id=eq.{job['project_id']}",
                     {"status": "failed", "updated_at": now_iso()})
        except Exception as patch_exc:
            log("gagal menulis status failed:", patch_exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
