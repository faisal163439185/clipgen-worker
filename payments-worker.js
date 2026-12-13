// CLIPGEN AI payments Worker — aktivasi plan OTOMATIS setelah bayar.
// PayPal Orders API + webhook PAYMENT.CAPTURE.COMPLETED (verifikasi signature)
// Midtrans QRIS (Core API charge) + notifikasi webhook (verifikasi SHA512)
// Aktivasi: update profiles.plan+credits via Supabase service key,
// payment_requests -> approved. Idempotent (cek status approved + provider_ref).
// Pemicu instan robot: POST /jobs/trigger (JWT Supabase) -> verifikasi
// job queued milik user -> workflow_dispatch GitHub Actions. Tanpa secret
// GITHUB_TOKEN endpoint menjawab not_configured dan cron 5 menit di
// workflow tetap menjadi pengaman (tidak ada yang rusak).
// Secrets (wrangler secret put, JANGAN tulis nilai di kode):
//   PAYPAL_CLIENT_ID, PAYPAL_SECRET, PAYPAL_WEBHOOK_ID, PAYPAL_ENV (sandbox|live)
//   MIDTRANS_SERVER_KEY, MIDTRANS_ENV (sandbox|production)
//   SUPABASE_URL, SUPABASE_SERVICE_KEY
//   GITHUB_TOKEN (fine-grained PAT, repo clipgen-worker saja,
//     permission Actions: Read and write)
// Download langsung: POST /download/direct/start (JWT) -> resolve URL media
// progresif -> potong 35 kredit via RPC spend_credits_direct (service_role)
// -> token HMAC 10 menit -> GET /download/direct/file streaming ke folder
// unduhan browser (Content-Disposition), TANPA Video Library/storage.
// Platform yang tidak bisa di-resolve dari Worker (mis. YouTube memblokir IP
// datacenter / hanya DASH terpisah) menjawab 422; dashboard jatuh ke antrean
// robot lama (Video Library, 45 MB) tanpa potong dobel.
// Vars: IDR_RATE (default 16000), ALLOWED_ORIGIN (https://clipgen-ai.fun),
//   GITHUB_REPO, GITHUB_WORKFLOW, GITHUB_REF (ada default di kode)

export const PLANS = {
  standard: { usd: 10, credits: 3500, label: 'STANDARD' },
  pro:      { usd: 25, credits: 10000, label: 'GO PRO' },
  business: { usd: 70, credits: 0, label: 'BUSINESS' }, // unlimited
};
const IDR_RATE_DEFAULT = 16000;

export function parseCustomId(s) {
  // format: user_id|plan|code
  const m = /^([0-9a-f-]{36})\|(standard|pro|business)\|(\d{3})$/.exec(String(s || ''));
  return m ? { userId: m[1], plan: m[2], code: Number(m[3]) } : null;
}
export function idrAmount(plan, code, rate) {
  return PLANS[plan].usd * (rate || IDR_RATE_DEFAULT) + code;
}
export async function sha512Hex(text) {
  const buf = await crypto.subtle.digest('SHA-512', new TextEncoder().encode(text));
  return [...new Uint8Array(buf)].map(b => b.toString(16).padStart(2, '0')).join('');
}
export async function midtransSignatureValid(n, serverKey) {
  const expect = await sha512Hex(
    `${n.order_id}${n.status_code}${n.gross_amount}${serverKey}`);
  return expect === String(n.signature_key || '').toLowerCase();
}
export function midtransPaid(n) {
  return (n.transaction_status === 'settlement') ||
    (n.transaction_status === 'capture' && n.fraud_status === 'accept');
}

// --- Pemicu instan robot (workflow_dispatch) ---
export function isUuid(s) {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i
    .test(String(s || ''));
}
// Rate-limit in-memory per isolate Worker (lapisan tambahan; gerbang
// utamanya adalah job harus benar-benar queued milik user terautentikasi,
// yang hanya lahir dari RPC kredit/retry server-side).
const triggerHits = new Map(); // key -> [timestamp ms]
export function rateLimitAllow(key, limit, windowMs, now = Date.now()) {
  const hits = (triggerHits.get(key) || []).filter(t => now - t < windowMs);
  if (hits.length >= limit) { triggerHits.set(key, hits); return false; }
  hits.push(now); triggerHits.set(key, hits);
  return true;
}
export function githubDispatch(env, jobId) {
  const repo = env.GITHUB_REPO || 'faisal163439185/clipgen-worker';
  const workflow = env.GITHUB_WORKFLOW || 'process-clips.yml';
  return {
    url: `https://api.github.com/repos/${repo}/actions/workflows/${workflow}/dispatches`,
    init: {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${env.GITHUB_TOKEN}`,
        Accept: 'application/vnd.github+json',
        'X-GitHub-Api-Version': '2022-11-28',
        'Content-Type': 'application/json',
        'User-Agent': 'CLIPGEN-AI-Worker',
      },
      body: JSON.stringify({ ref: env.GITHUB_REF || 'main',
        inputs: jobId ? { job_id: jobId } : {} }),
    },
  };
}

// --- Download langsung ke folder unduhan browser (streaming) ---
export const DIRECT_DOWNLOAD_COST = 35;
export const DIRECT_DOWNLOAD_MAX_BYTES = 2 * 1024 * 1024 * 1024; // 2 GiB
const DIRECT_HEIGHTS = [144, 240, 360, 480, 720, 1080];

export function isPublicHttpUrl(raw) {
  let u; try { u = new URL(String(raw || '')); } catch { return false; }
  if (u.protocol !== 'http:' && u.protocol !== 'https:') return false;
  const h = u.hostname.toLowerCase();
  if (h === 'localhost' || h.endsWith('.local') || h.endsWith('.internal')) return false;
  if (/^(127\.|10\.|192\.168\.|169\.254\.|0\.)/.test(h)) return false;
  if (/^172\.(1[6-9]|2\d|3[01])\./.test(h)) return false;
  if (h === '::1' || h.startsWith('[')) return false;
  return true;
}
export function safeFilename(name, ext = 'mp4') {
  const base = String(name || 'clipgen-video')
    .replace(/[\\/:*?"<>|\u0000-\u001f]/g, ' ').replace(/\s+/g, ' ')
    .trim().slice(0, 90) || 'clipgen-video';
  return base.toLowerCase().endsWith('.' + ext) ? base : base + '.' + ext;
}
export function youtubeId(raw) {
  try {
    const u = new URL(raw);
    if (/(^|\.)youtu\.be$/.test(u.hostname)) return u.pathname.slice(1).split('/')[0] || null;
    if (/(^|\.)youtube\.com$/.test(u.hostname)) {
      if (u.searchParams.get('v')) return u.searchParams.get('v');
      const m = u.pathname.match(/^\/(shorts|live|embed|v)\/([\w-]{6,})/);
      if (m) return m[2];
    }
  } catch {}
  return null;
}
export function pickProgressiveFormat(formats, maxHeight) {
  const usable = (formats || []).filter(f => f && f.url &&
    /video\//.test(f.mimeType || 'video/mp4'));
  if (!usable.length) return null;
  const h = f => Number(f.height) ||
    parseInt(String(f.qualityLabel || '').replace(/\D/g, ''), 10) || 0;
  const under = usable.filter(f => h(f) && h(f) <= maxHeight)
    .sort((a, b) => h(b) - h(a));
  if (under.length) return under[0];
  return usable.slice().sort((a, b) => (h(a) || 9999) - (h(b) || 9999))[0];
}
export function parseOgVideo(html) {
  const m = String(html || '').match(
    /<meta[^>]+(?:property|name)=["'](?:og:video(?::url|:secure_url)?|twitter:player:stream)["'][^>]+content=["']([^"']+)["']/i) ||
    String(html || '').match(
    /<meta[^>]+content=["']([^"']+)["'][^>]+(?:property|name)=["'](?:og:video(?::url|:secure_url)?|twitter:player:stream)["']/i);
  return m ? m[1].replace(/&amp;/g, '&') : null;
}
function b64url(bytes) {
  return btoa(String.fromCharCode(...new Uint8Array(bytes)))
    .replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}
function b64urlDecode(s) {
  const pad = s.length % 4 ? '='.repeat(4 - s.length % 4) : '';
  const bin = atob(s.replace(/-/g, '+').replace(/_/g, '/') + pad);
  return Uint8Array.from(bin, c => c.charCodeAt(0));
}
async function hmacKey(secret) {
  return crypto.subtle.importKey('raw', new TextEncoder().encode(secret),
    { name: 'HMAC', hash: 'SHA-256' }, false, ['sign', 'verify']);
}
export async function signDownloadToken(secret, payload) {
  const body = b64url(new TextEncoder().encode(JSON.stringify(payload)));
  const sig = await crypto.subtle.sign('HMAC', await hmacKey(secret),
    new TextEncoder().encode(body));
  return body + '.' + b64url(sig);
}
export async function verifyDownloadToken(secret, token, now = Date.now()) {
  const [body, sig] = String(token || '').split('.');
  if (!body || !sig) return null;
  const ok = await crypto.subtle.verify('HMAC', await hmacKey(secret),
    b64urlDecode(sig), new TextEncoder().encode(body)).catch(() => false);
  if (!ok) return null;
  let payload; try {
    payload = JSON.parse(new TextDecoder().decode(b64urlDecode(body)));
  } catch { return null; }
  if (!payload.exp || payload.exp < now || !isPublicHttpUrl(payload.url)) return null;
  return payload;
}

async function fetchPublic(rawUrl, init = {}, maxRedirects = 5) {
  let current = rawUrl;
  for (let i = 0; i <= maxRedirects; i++) {
    if (!isPublicHttpUrl(current)) throw new Error('blocked_url');
    const r = await fetch(current, { ...init, redirect: 'manual' });
    if ([301, 302, 303, 307, 308].includes(r.status)) {
      const loc = r.headers.get('location');
      if (!loc) return r;
      current = new URL(loc, current).toString();
      continue;
    }
    return r;
  }
  throw new Error('too_many_redirects');
}

async function resolveYouTube(id, maxHeight) {
  const clients = [
    { clientName: 'ANDROID_VR', clientVersion: '1.60.19', deviceMake: 'Oculus',
      deviceModel: 'Quest 3', androidSdkVersion: 32, hl: 'en', gl: 'US' },
    { clientName: 'IOS', clientVersion: '19.09.3', deviceMake: 'Apple',
      deviceModel: 'iPhone16,2', hl: 'en', gl: 'US' },
  ];
  for (const client of clients) {
    try {
      const r = await fetch('https://www.youtube.com/youtubei/v1/player', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json',
          'User-Agent': 'com.google.android.youtube/' + client.clientVersion },
        body: JSON.stringify({ context: { client }, videoId: id }),
      });
      if (!r.ok) continue;
      const d = await r.json();
      const fmt = pickProgressiveFormat(
        d.streamingData && d.streamingData.formats, maxHeight);
      if (fmt) return {
        url: fmt.url,
        title: (d.videoDetails && d.videoDetails.title) || 'youtube-video',
        size: Number(fmt.contentLength) || null,
      };
    } catch {}
  }
  return null;
}
async function resolveVimeo(raw, maxHeight) {
  const m = String(raw).match(/vimeo\.com\/(?:video\/)?(\d+)/);
  if (!m) return null;
  try {
    const r = await fetchPublic(
      `https://player.vimeo.com/video/${m[1]}/config`,
      { headers: { 'User-Agent': 'Mozilla/5.0' } });
    if (!r.ok) return null;
    const d = await r.json();
    const files = ((d.request && d.request.files &&
      d.request.files.progressive) || [])
      .map(f => ({ url: f.url, height: f.height, mimeType: 'video/mp4' }));
    const fmt = pickProgressiveFormat(files, maxHeight);
    if (fmt) return { url: fmt.url,
      title: (d.video && d.video.title) || 'vimeo-video', size: null };
  } catch {}
  return null;
}
export async function resolveDirectMedia(rawUrl, maxHeight) {
  if (!isPublicHttpUrl(rawUrl)) return null;
  const yt = youtubeId(rawUrl);
  if (yt) return resolveYouTube(yt, maxHeight);
  if (/vimeo\.com/.test(rawUrl)) return resolveVimeo(rawUrl, maxHeight);
  if (/\.(mp4|webm|mov|m4v)(\?|#|$)/i.test(rawUrl)) {
    const name = decodeURIComponent(
      new URL(rawUrl).pathname.split('/').pop() || 'video');
    return { url: rawUrl, title: name.replace(/\.\w+$/, ''), size: null };
  }
  try {
    const r = await fetchPublic(rawUrl,
      { headers: { 'User-Agent': 'Mozilla/5.0' } });
    const type = r.headers.get('content-type') || '';
    if (/video\//.test(type)) return { url: rawUrl, title: 'video', size: null };
    if (!/text\/html/.test(type)) return null;
    const html = (await r.text()).slice(0, 2 * 1024 * 1024);
    const media = parseOgVideo(html);
    if (media && isPublicHttpUrl(media) &&
        /\.(mp4|webm|mov|m4v)(\?|#|$)/i.test(media)) {
      const t = html.match(/<title[^>]*>([^<]+)<\/title>/i);
      return { url: media, title: (t && t[1].trim()) || 'video', size: null };
    }
  } catch {}
  return null;
}

function cors(env) {
  return {
    'Access-Control-Allow-Origin': env.ALLOWED_ORIGIN || 'https://clipgen-ai.fun',
    'Access-Control-Allow-Methods': 'POST,OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type,Authorization',
    'X-Content-Type-Options': 'nosniff',
    'X-Frame-Options': 'DENY',
    'Referrer-Policy': 'no-referrer',
    'Cache-Control': 'no-store',
  };
}
function json(env, obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status, headers: { 'Content-Type': 'application/json', ...cors(env) },
  });
}

// --- Supabase (service key, bypass RLS) ---
async function sb(env, path, opts = {}) {
  const r = await fetch(`${env.SUPABASE_URL}/rest/v1${path}`, {
    ...opts,
    headers: {
      apikey: env.SUPABASE_SERVICE_KEY,
      Authorization: `Bearer ${env.SUPABASE_SERVICE_KEY}`,
      'Content-Type': 'application/json',
      ...(opts.headers || {}),
    },
  });
  const text = await r.text();
  let data = null; try { data = JSON.parse(text); } catch {}
  if (!r.ok) throw new Error(`supabase ${r.status}: ${text.slice(0, 200)}`);
  return data;
}

// Verifikasi user dari JWT Supabase (frontend kirim access_token)
async function authUser(env, req) {
  const auth = req.headers.get('Authorization') || '';
  if (!auth.startsWith('Bearer ')) return null;
  const r = await fetch(`${env.SUPABASE_URL}/auth/v1/user`, {
    headers: { apikey: env.SUPABASE_SERVICE_KEY, Authorization: auth },
  });
  if (!r.ok) return null;
  const u = await r.json();
  return u && u.id ? u : null;
}

// Aktivasi idempotent: hanya sekali per payment_request/provider_ref
export async function activate(env, { userId, plan, code, method, providerRef, amount, currency }) {
  const existing = await sb(env,
    `/payment_requests?provider_ref=eq.${encodeURIComponent(providerRef)}&select=id,status`);
  if (existing.length && existing[0].status === 'approved') {
    return { already: true };
  }
  await sb(env, `/profiles?id=eq.${userId}`, {
    method: 'PATCH',
    headers: { Prefer: 'return=minimal' },
    body: JSON.stringify({
      plan, credits: PLANS[plan].credits, updated_at: new Date().toISOString(),
    }),
  });
  if (existing.length) {
    await sb(env, `/payment_requests?id=eq.${existing[0].id}`, {
      method: 'PATCH', headers: { Prefer: 'return=minimal' },
      body: JSON.stringify({ status: 'approved', reviewed_at: new Date().toISOString() }),
    });
  } else {
    await sb(env, '/payment_requests', {
      method: 'POST', headers: { Prefer: 'return=minimal' },
      body: JSON.stringify({
        user_id: userId, plan, method, amount, currency, code,
        status: 'approved', provider_ref: providerRef,
        reviewed_at: new Date().toISOString(),
      }),
    });
  }
  return { already: false };
}

// --- PayPal ---
function paypalBase(env) {
  return env.PAYPAL_ENV === 'live'
    ? 'https://api-m.paypal.com' : 'https://api-m.sandbox.paypal.com';
}
async function paypalToken(env) {
  const r = await fetch(`${paypalBase(env)}/v1/oauth2/token`, {
    method: 'POST',
    headers: {
      Authorization: 'Basic ' + btoa(`${env.PAYPAL_CLIENT_ID}:${env.PAYPAL_SECRET}`),
      'Content-Type': 'application/x-www-form-urlencoded',
    },
    body: 'grant_type=client_credentials',
  });
  if (!r.ok) throw new Error('paypal auth ' + r.status);
  return (await r.json()).access_token;
}
async function paypalVerifyWebhook(env, req, rawBody) {
  const token = await paypalToken(env);
  const r = await fetch(`${paypalBase(env)}/v1/notifications/verify-webhook-signature`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      auth_algo: req.headers.get('paypal-auth-algo'),
      cert_url: req.headers.get('paypal-cert-url'),
      transmission_id: req.headers.get('paypal-transmission-id'),
      transmission_sig: req.headers.get('paypal-transmission-sig'),
      transmission_time: req.headers.get('paypal-transmission-time'),
      webhook_id: env.PAYPAL_WEBHOOK_ID,
      webhook_event: JSON.parse(rawBody),
    }),
  });
  if (!r.ok) return false;
  return (await r.json()).verification_status === 'SUCCESS';
}

// --- Midtrans ---
function midtransBase(env) {
  return env.MIDTRANS_ENV === 'production'
    ? 'https://api.midtrans.com' : 'https://api.sandbox.midtrans.com';
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.method === 'OPTIONS') return new Response(null, { headers: cors(env) });

    try {
      // Buat order PayPal (frontend JS SDK createOrder -> sini)
      if (url.pathname === '/paypal/create-order' && req.method === 'POST') {
        const user = await authUser(env, req);
        if (!user) return json(env, { error: 'not_authenticated' }, 401);
        const { plan } = await req.json();
        if (!PLANS[plan]) return json(env, { error: 'invalid_plan' }, 400);
        const code = 100 + Math.floor(Math.random() * 900);
        const token = await paypalToken(env);
        const r = await fetch(`${paypalBase(env)}/v2/checkout/orders`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
          body: JSON.stringify({
            intent: 'CAPTURE',
            purchase_units: [{
              custom_id: `${user.id}|${plan}|${code}`,
              description: `CLIPGEN AI ${PLANS[plan].label}`,
              amount: { currency_code: 'USD', value: PLANS[plan].usd.toFixed(2) },
            }],
          }),
        });
        const order = await r.json();
        if (!r.ok) return json(env, { error: 'paypal_order_failed', detail: order }, 502);
        await sb(env, '/payment_requests', {
          method: 'POST', headers: { Prefer: 'return=minimal' },
          body: JSON.stringify({
            user_id: user.id, email: user.email, plan, method: 'paypal',
            amount: PLANS[plan].usd, currency: 'USD', code,
            status: 'pending', provider_ref: order.id,
          }),
        });
        return json(env, { orderId: order.id, code });
      }

      // Capture setelah pembeli approve di PayPal (aktivasi tetap via webhook;
      // capture di sini memicu PAYMENT.CAPTURE.COMPLETED)
      if (url.pathname === '/paypal/capture' && req.method === 'POST') {
        const user = await authUser(env, req);
        if (!user) return json(env, { error: 'not_authenticated' }, 401);
        const { orderId } = await req.json();
        const token = await paypalToken(env);
        const r = await fetch(`${paypalBase(env)}/v2/checkout/orders/${orderId}/capture`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        });
        const data = await r.json();
        return json(env, { status: data.status || 'UNKNOWN' }, r.ok ? 200 : 502);
      }

      // Webhook PayPal -> aktivasi otomatis
      if (url.pathname === '/paypal/webhook' && req.method === 'POST') {
        const raw = await req.text();
        if (!(await paypalVerifyWebhook(env, req, raw))) {
          return new Response('invalid signature', { status: 400 });
        }
        const ev = JSON.parse(raw);
        if (ev.event_type === 'PAYMENT.CAPTURE.COMPLETED') {
          const cap = ev.resource || {};
          const parsed = parseCustomId(cap.custom_id);
          const amount = Number(cap.amount && cap.amount.value);
          if (parsed && cap.amount.currency_code === 'USD' &&
              amount === PLANS[parsed.plan].usd) {
            await activate(env, {
              ...parsed, method: 'paypal', providerRef: cap.id,
              amount, currency: 'USD',
            });
          }
        }
        return new Response('ok');
      }

      // Buat transaksi QRIS Midtrans -> frontend tampilkan QR
      if (url.pathname === '/qris/create' && req.method === 'POST') {
        const user = await authUser(env, req);
        if (!user) return json(env, { error: 'not_authenticated' }, 401);
        const { plan } = await req.json();
        if (!PLANS[plan]) return json(env, { error: 'invalid_plan' }, 400);
        const code = 100 + Math.floor(Math.random() * 900);
        const amount = idrAmount(plan, code, Number(env.IDR_RATE) || IDR_RATE_DEFAULT);
        const orderId = `clipgen-${user.id.slice(0, 8)}-${plan}-${code}-${Date.now()}`;
        const r = await fetch(`${midtransBase(env)}/v2/charge`, {
          method: 'POST',
          headers: {
            Authorization: 'Basic ' + btoa(env.MIDTRANS_SERVER_KEY + ':'),
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({
            payment_type: 'qris',
            transaction_details: { order_id: orderId, gross_amount: amount },
            custom_field1: `${user.id}|${plan}|${code}`,
            customer_details: { email: user.email },
          }),
        });
        const data = await r.json();
        if (!r.ok || !data.actions) {
          return json(env, { error: 'midtrans_failed', detail: data }, 502);
        }
        const qr = (data.actions.find(a => a.name === 'generate-qr-code') || {}).url;
        await sb(env, '/payment_requests', {
          method: 'POST', headers: { Prefer: 'return=minimal' },
          body: JSON.stringify({
            user_id: user.id, email: user.email, plan, method: 'qris',
            amount, currency: 'IDR', code, status: 'pending',
            provider_ref: orderId,
          }),
        });
        return json(env, { orderId, amount, code, qrUrl: qr, expiry: data.expiry_time });
      }

      // Webhook notifikasi Midtrans -> aktivasi otomatis
      if (url.pathname === '/midtrans/webhook' && req.method === 'POST') {
        const n = await req.json();
        if (!(await midtransSignatureValid(n, env.MIDTRANS_SERVER_KEY))) {
          return new Response('invalid signature', { status: 400 });
        }
        if (midtransPaid(n)) {
          // custom_field1 tidak selalu dikirim di notifikasi; ambil dari
          // payment_requests berdasarkan order_id (provider_ref).
          const rows = await sb(env,
            `/payment_requests?provider_ref=eq.${encodeURIComponent(n.order_id)}&select=user_id,plan,code,amount,status`);
          if (rows.length && Number(n.gross_amount) === Number(rows[0].amount)) {
            await activate(env, {
              userId: rows[0].user_id, plan: rows[0].plan, code: rows[0].code,
              method: 'qris', providerRef: n.order_id,
              amount: rows[0].amount, currency: 'IDR',
            });
          }
        }
        return new Response('ok');
      }

      // Pemicu instan: job baru di dashboard -> robot GitHub langsung jalan.
      // Syarat: JWT Supabase valid + ada job queued milik user untuk
      // project itu. Token GitHub hanya secret Worker ini.
      if (url.pathname === '/jobs/trigger' && req.method === 'POST') {
        const user = await authUser(env, req);
        if (!user) return json(env, { error: 'not_authenticated' }, 401);
        const { project_id } = await req.json().catch(() => ({}));
        if (!isUuid(project_id)) return json(env, { error: 'invalid_project' }, 400);
        const queued = await sb(env,
          `/jobs?project_id=eq.${project_id}&user_id=eq.${user.id}` +
          `&status=eq.queued&select=id&limit=1`);
        if (!queued.length) {
          return json(env, { triggered: false, reason: 'no_queued_job' }, 409);
        }
        if (!env.GITHUB_TOKEN) {
          // Belum dipasang pemilik: bukan error, cron 5 menit tetap jalan.
          return json(env, { triggered: false, reason: 'not_configured',
                             fallback: 'cron_5m' }, 202);
        }
        if (!rateLimitAllow(`user:${user.id}`, 12, 60 * 60 * 1000) ||
            !rateLimitAllow(`project:${project_id}`, 1, 5 * 60 * 1000) ||
            !rateLimitAllow('global', 60, 60 * 60 * 1000)) {
          return json(env, { triggered: false, reason: 'rate_limited',
                             fallback: 'cron_5m' }, 429);
        }
        const { url: ghUrl, init } = githubDispatch(env, queued[0].id);
        const r = await fetch(ghUrl, init);
        if (r.status === 204) return json(env, { triggered: true }, 202);
        // Jangan bocorkan detail/token; cron tetap pengaman.
        return json(env, { triggered: false, reason: 'github_' + r.status,
                           fallback: 'cron_5m' }, 502);
      }

      // Download langsung: resolve -> potong kredit -> token streaming.
      if (url.pathname === '/download/direct/start' && req.method === 'POST') {
        const user = await authUser(env, req);
        if (!user) return json(env, { error: 'not_authenticated' }, 401);
        const { url: sourceUrl, height } = await req.json().catch(() => ({}));
        const maxHeight = DIRECT_HEIGHTS.includes(Number(height))
          ? Number(height) : 720;
        if (!isPublicHttpUrl(sourceUrl)) {
          return json(env, { error: 'invalid_url' }, 400);
        }
        if (!rateLimitAllow(`dl:${user.id}`, 20, 60 * 60 * 1000)) {
          return json(env, { error: 'rate_limited' }, 429);
        }
        const media = await resolveDirectMedia(sourceUrl, maxHeight);
        if (!media) {
          // Jujur: platform ini tidak bisa streaming langsung dari Worker.
          // Dashboard jatuh ke antrean robot (Video Library); belum ada
          // kredit terpotong di jalur ini.
          return json(env, { error: 'direct_unsupported',
            fallback: 'queue' }, 422);
        }
        const cap = Number(env.DIRECT_DOWNLOAD_MAX_BYTES) ||
          DIRECT_DOWNLOAD_MAX_BYTES;
        if (media.size && media.size > cap) {
          return json(env, { error: 'direct_too_large', fallback: 'queue',
            max_bytes: cap }, 413);
        }
        // Potong kredit atomik via RPC (SQL direct-download.sql).
        let charge;
        try {
          charge = await sb(env, '/rpc/spend_credits_direct', {
            method: 'POST',
            body: JSON.stringify({ p_user_id: user.id,
              p_cost: DIRECT_DOWNLOAD_COST }),
          });
        } catch (e) {
          if (/insufficient_credits/.test(e.message)) {
            return json(env, { error: 'insufficient_credits' }, 402);
          }
          // RPC belum dipasang: jangan potong apa pun, dashboard antre biasa.
          return json(env, { error: 'direct_not_configured',
            fallback: 'queue' }, 501);
        }
        const ext = /\.webm(\?|#|$)/i.test(media.url) ? 'webm' : 'mp4';
        const filename = safeFilename(media.title, ext);
        const token = await signDownloadToken(env.SUPABASE_SERVICE_KEY, {
          u: user.id, url: media.url, name: filename,
          exp: Date.now() + 10 * 60 * 1000,
        });
        return json(env, {
          download_url: url.origin + '/download/direct/file?t=' +
            encodeURIComponent(token),
          filename,
          cost: charge && charge.cost,
          balance: charge && charge.balance,
        });
      }

      // Streaming file ke folder unduhan browser; tidak disimpan di mana pun.
      if (url.pathname === '/download/direct/file' && req.method === 'GET') {
        const payload = await verifyDownloadToken(
          env.SUPABASE_SERVICE_KEY, url.searchParams.get('t'));
        if (!payload) return json(env, { error: 'invalid_or_expired' }, 403);
        const headers = { 'User-Agent': 'Mozilla/5.0' };
        const range = req.headers.get('range');
        if (range) headers.Range = range;
        const upstream = await fetchPublic(payload.url, { headers });
        if (!upstream.ok && upstream.status !== 206) {
          return json(env, { error: 'upstream_' + upstream.status }, 502);
        }
        const cap = Number(env.DIRECT_DOWNLOAD_MAX_BYTES) ||
          DIRECT_DOWNLOAD_MAX_BYTES;
        const declared = Number(upstream.headers.get('content-length')) || 0;
        if (!range && declared > cap) {
          return json(env, { error: 'direct_too_large', max_bytes: cap }, 413);
        }
        let seen = 0;
        const counter = new TransformStream({
          transform(chunk, controller) {
            seen += chunk.byteLength;
            if (seen > cap) { controller.error(new Error('too_large')); return; }
            controller.enqueue(chunk);
          },
        });
        const out = {
          'Content-Type': upstream.headers.get('content-type') || 'video/mp4',
          'Content-Disposition': 'attachment; filename="' +
            payload.name.replace(/"/g, '') + '"',
          'Cache-Control': 'private, no-store',
          'Accept-Ranges': 'bytes',
        };
        for (const h of ['content-length', 'content-range']) {
          const v = upstream.headers.get(h);
          if (v) out[h] = v;
        }
        return new Response(upstream.body.pipeThrough(counter), {
          status: upstream.status, headers: out,
        });
      }

      return json(env, { error: 'not_found' }, 404);
    } catch (e) {
      return json(env, { error: String(e.message || e) }, 500);
    }
  },
};
