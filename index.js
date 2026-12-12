// CLIPGEN AI payments Worker — aktivasi plan OTOMATIS setelah bayar.
// PayPal Orders API + webhook PAYMENT.CAPTURE.COMPLETED (verifikasi signature)
// Midtrans QRIS (Core API charge) + notifikasi webhook (verifikasi SHA512)
// Aktivasi: update profiles.plan+credits via Supabase service key,
// payment_requests -> approved. Idempotent (cek status approved + provider_ref).
// Secrets (wrangler secret put, JANGAN tulis nilai di kode):
//   PAYPAL_CLIENT_ID, PAYPAL_SECRET, PAYPAL_WEBHOOK_ID, PAYPAL_ENV (sandbox|live)
//   MIDTRANS_SERVER_KEY, MIDTRANS_ENV (sandbox|production)
//   SUPABASE_URL, SUPABASE_SERVICE_KEY
// Vars: IDR_RATE (default 16000), ALLOWED_ORIGIN (https://clipgen-ai.fun)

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

function cors(env) {
  return {
    'Access-Control-Allow-Origin': env.ALLOWED_ORIGIN || 'https://clipgen-ai.fun',
    'Access-Control-Allow-Methods': 'POST,OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type,Authorization',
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

      return json(env, { error: 'not_found' }, 404);
    } catch (e) {
      return json(env, { error: String(e.message || e) }, 500);
    }
  },
};
