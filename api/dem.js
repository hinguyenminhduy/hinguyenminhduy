// Bộ đếm lượt chơi game và lượt xem tài nguyên, web Nguyễn Minh Duy.
// GET  /api/dem      -> { bm: 12, photo: 3, ... }   (chỉ trả các mục có trong MUC, mục chưa ai mở là 0)
// POST /api/dem {k}  -> cộng 1 cho mục k, trả { ok, k, n }
// Dữ liệu nằm chung Upstash Redis với Bảng vàng (api/bxh.js), trong một hash:
//   dem      số thật của web chính
//   dem:thu  số của các bản xem trước trên Vercel, để thử mà không làm sai số thật
// Muốn đặt lại một mục: vào Upstash Data Browser, sửa trường tương ứng trong hash "dem".
import { createHash } from 'node:crypto';

const RURL = (process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, '');
const RTOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || '';
const KEY = process.env.VERCEL_ENV === 'production' ? 'dem' : 'dem:thu';

// bm: game Tỉ Thí Cầu Lông. Còn lại: mã data-res của từng ô ở Tài nguyên chia sẻ.
const MUC = ['bm', 'photo', 'music', 'meme', 'led', 'vfx', 'text', 'film', 'design', 'ai', 'write'];
const KIEM = 'kiem-tra'; // trường riêng để kiểm tra đường ghi, không hiện trên web
const RATE = 150;        // 150 lượt / 10 phút / mạng (nhiều người có thể chung một mạng 4G)

const out = (body, status = 200, cache = 'no-store') =>
  new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json; charset=utf-8', 'cache-control': cache } });

async function redis(cmds) {
  const r = await fetch(RURL + '/pipeline', {
    method: 'POST',
    headers: { authorization: 'Bearer ' + RTOKEN, 'content-type': 'application/json' },
    body: JSON.stringify(cmds)
  });
  if (!r.ok) throw new Error('redis http ' + r.status);
  const res = await r.json();
  return res.map(x => { if (x && x.error) throw new Error(x.error); return x ? x.result : null; });
}

function ipKey(req) {
  const ip = (req.headers.get('x-real-ip') || req.headers.get('x-forwarded-for') || '').split(',')[0].trim() || 'x';
  return 'rld:' + createHash('sha256').update('nmd:' + ip).digest('hex').slice(0, 20);
}

export async function GET() {
  if (!RURL || !RTOKEN) return out({ error: 'chua-ket-noi' }, 503);
  try {
    const [v] = await redis([['HMGET', KEY, ...MUC]]);
    const o = {};
    MUC.forEach((k, i) => { o[k] = Math.max(0, Math.floor(+(v && v[i]) || 0)); });
    return out(o, 200, 'public, s-maxage=5, stale-while-revalidate=20');
  } catch (e) {
    console.error('dem GET', e);
    return out({ error: 'loi' }, 502);
  }
}

export async function POST(req) {
  if (!RURL || !RTOKEN) return out({ error: 'chua-ket-noi' }, 503);
  let b;
  try { b = await req.json(); } catch { return out({ error: 'du-lieu' }, 400); }
  const k = b && b.k;
  if (!MUC.includes(k) && k !== KIEM) return out({ error: 'du-lieu' }, 400);
  try {
    const rk = ipKey(req);
    const [, used] = await redis([['SET', rk, '0', 'EX', '600', 'NX'], ['INCR', rk]]);
    if (+used > RATE) return out({ error: 'nhanh-qua' }, 429);
    const [n] = await redis([['HINCRBY', KEY, k, '1']]);
    return out({ ok: true, k, n: +n || 0 });
  } catch (e) {
    console.error('dem POST', e);
    return out({ error: 'loi' }, 502);
  }
}
