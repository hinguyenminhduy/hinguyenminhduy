// Hộp thư "Gửi lời nhắn" ở trang Liên hệ, web Nguyễn Minh Duy.
// POST /api/thu {p,n,c,k,m}          -> lưu một lời nhắn mới (ai cũng gửi được), trả { ok }
// GET  /api/thu?dem=1                -> { n, t }: chỉ số lời nhắn và lúc có lời nhắn mới nhất, không lộ nội dung
// GET  /api/thu  (header x-hop-thu)  -> { list:[{i,n,c,k,m,t}], n }: đọc hộp thư, chỉ chủ trang
// POST /api/thu {a:'xoa',i}  (header x-hop-thu) -> xoá một lời nhắn, chỉ chủ trang
// Đọc và xoá cần mã hộp thư: biến môi trường HOP_THU_KEY trong Vercel (Settings > Environment Variables).
// Chưa đặt mã thì hộp thư khoá hẳn (trả 503), lời nhắn vẫn được lưu, xem được trong Upstash Data Browser.
// Dữ liệu nằm chung Upstash Redis với Bảng vàng và Cây mai, gọi qua REST bằng fetch.
//   thu:m:<id>  JSON {i,n,c,k,m,t}   thu:z  zset id theo thời gian   thu:n  tổng số lời nhắn
import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';

const RURL = (process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, '');
const RTOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || '';
const KEY = process.env.HOP_THU_KEY || '';

const KEEP = 1000, RATE = 5, PER_DAY = 10, TTL = 730 * 86400;
const TOPICS = 6;

const out = (body, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' } });

async function redis(cmds) {
  const r = await fetch(RURL + '/pipeline', {
    method: 'POST',
    headers: { authorization: 'Bearer ' + RTOKEN, 'content-type': 'application/json' },
    body: JSON.stringify(cmds)
  });
  if (!r.ok) throw new Error('redis ' + r.status);
  const j = await r.json();
  return j.map(x => { if (x.error) throw new Error(x.error); return x.result; });
}

const clean = (v, max) => {
  let s = String(v ?? '').normalize('NFC').replace(/[\p{Cc}\p{Cf}<>]/gu, c => (c === '\n' ? '\n' : ' ')).replace(/[ \t]+/g, ' ').replace(/\n{3,}/g, '\n\n').trim();
  const cp = [...s];
  if (cp.length > max) s = cp.slice(0, max).join('').trim();
  return s;
};
const okPid = p => typeof p === 'string' && /^[a-z0-9]{12,32}$/.test(p);
const okId = i => typeof i === 'string' && /^[a-z0-9]{6,20}$/.test(i);

function ipKey(req) {
  const ip = (req.headers.get('x-real-ip') || req.headers.get('x-forwarded-for') || '').split(',')[0].trim() || 'x';
  return 'rlt:' + createHash('sha256').update('nmd-thu:' + ip).digest('hex').slice(0, 20);
}
function isOwner(req) {
  if (!KEY) return false;
  const a = createHash('sha256').update(String(req.headers.get('x-hop-thu') || '')).digest();
  const b = createHash('sha256').update(KEY).digest();
  return timingSafeEqual(a, b);
}

async function list() {
  const [ids, n] = await redis([['ZREVRANGE', 'thu:z', '0', '199'], ['GET', 'thu:n']]);
  if (!ids || !ids.length) return { list: [], n: +n || 0 };
  const raws = await redis([['MGET', ...ids.map(i => 'thu:m:' + i)]]);
  const list = [];
  (raws[0] || []).forEach(r => { try { if (r) list.push(JSON.parse(r)); } catch {} });
  return { list, n: +n || list.length };
}

export async function GET(req) {
  if (!RURL || !RTOKEN) return out({ error: 'chua-ket-noi' }, 503);
  const u = new URL(req.url);
  try {
    if (u.searchParams.get('dem')) {
      const [n, last] = await redis([['GET', 'thu:n'], ['ZREVRANGE', 'thu:z', '0', '0', 'WITHSCORES']]);
      return out({ n: +n || 0, t: last && last[1] ? +last[1] : 0 });
    }
    if (!KEY) return out({ error: 'chua-mo' }, 503);
    if (!isOwner(req)) return out({ error: 'sai-ma' }, 401);
    return out(await list());
  } catch (e) {
    console.error('thu GET', e);
    return out({ error: 'loi' }, 502);
  }
}

export async function POST(req) {
  if (!RURL || !RTOKEN) return out({ error: 'chua-ket-noi' }, 503);
  let b;
  try { b = await req.json(); } catch { return out({ error: 'du-lieu' }, 400); }
  if (!b || typeof b !== 'object') return out({ error: 'du-lieu' }, 400);

  if (b.a === 'xoa') {
    if (!KEY) return out({ error: 'chua-mo' }, 503);
    if (!isOwner(req)) return out({ error: 'sai-ma' }, 401);
    if (!okId(b.i)) return out({ error: 'du-lieu' }, 400);
    try {
      const [removed] = await redis([['ZREM', 'thu:z', b.i], ['DEL', 'thu:m:' + b.i]]);
      if (+removed) await redis([['DECR', 'thu:n']]);
      return out({ ok: true, ...(await list()) });
    } catch (e) {
      console.error('thu xoa', e);
      return out({ error: 'loi' }, 502);
    }
  }

  if (b.web) return out({ ok: true }); // ô bẫy bot: người thật không thấy ô này
  if (!okPid(b.p)) return out({ error: 'du-lieu' }, 400);
  const n = clean(b.n, 40), c = clean(b.c, 80), m = clean(b.m, 1500);
  const k = Number(b.k);
  if (!n || !c || (m.match(/\p{L}/gu) || []).length < 2) return out({ error: 'thieu' }, 400);
  if (!Number.isInteger(k) || k < 0 || k >= TOPICS) return out({ error: 'du-lieu' }, 400);
  try {
    const rk = ipKey(req), dk = 'thud:' + createHash('sha256').update('thu:' + b.p).digest('hex').slice(0, 20);
    const [, used, , day] = await redis([
      ['SET', rk, '0', 'EX', '600', 'NX'], ['INCR', rk],
      ['SET', dk, '0', 'EX', '86400', 'NX'], ['INCR', dk]
    ]);
    if (+used > RATE) return out({ error: 'nhanh-qua' }, 429);
    if (+day > PER_DAY) return out({ error: 'nhieu-qua' }, 429);
    const t = Date.now();
    const i = t.toString(36) + randomBytes(3).toString('hex').slice(0, 4);
    await redis([
      ['SET', 'thu:m:' + i, JSON.stringify({ i, n, c, k, m, t }), 'EX', String(TTL)],
      ['ZADD', 'thu:z', String(t), i],
      ['INCR', 'thu:n'],
      ['ZREMRANGEBYRANK', 'thu:z', '0', String(-(KEEP + 1))]
    ]);
    return out({ ok: true });
  } catch (e) {
    console.error('thu POST', e);
    return out({ error: 'loi' }, 502);
  }
}
