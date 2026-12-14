// Bảng vàng (Top 10) cho các game ở Góc giải trí, web Nguyễn Minh Duy.
// GET  /api/bxh?g=bm|quiz[&p=<mã máy>]  -> { top:[{n,s,me}], me:{r,s,n}|null, total }
// POST /api/bxh {g,p,n,s,h,d}           -> ghi điểm (chỉ giữ điểm cao nhất của mỗi người), trả lại bảng mới
// POST /api/bxh {g,p,n}                 -> chỉ đổi tên hiển thị
// Dữ liệu nằm trong Upstash Redis (cài từ Vercel Marketplace, gói miễn phí).
// Không cần thư viện ngoài: gọi Upstash qua REST bằng fetch.
import { createHash } from 'node:crypto';

const RURL = (process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, '');
const RTOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || '';

// Giới hạn điểm hợp lý của từng game, để chặn điểm ảo gửi bằng tay.
const GAMES = {
  bm: { // Đỡ cầu cùng Duy: mỗi quả tối đa 2 điểm x hệ số combo, cộng tối đa 25 cho tuyệt chiêu (20) + phá chiêu (3), hoặc Duy đỡ hụt (5)
    ok(s, h, d) {
      if (!Number.isInteger(h) || h < 1 || h > 4000) return false;
      let max = 0;
      for (let c = 1; c <= h; c++) max += 2 * (1 + Math.floor(c / 10)) + 25;
      return s <= max && d >= h * 450;
    }
  },
  quiz: { // Đố vui: 10 câu, mỗi câu tối đa 20 điểm + 5 điểm chuỗi, tức tối đa 240
    ok(s, h, d) {
      if (!Number.isInteger(h) || h < 1 || h > 10) return false;
      return s <= 240 && s <= h * 25 && d >= 8000;
    }
  }
};
const TOP = 10, KEEP = 500, RATE = 30; // giữ 500 người cao nhất mỗi game; 30 lần gửi / 10 phút / mạng

const BAD_SUB = ['địt', 'đụ', 'lồn', 'cặc', 'buồi', 'đéo', 'đĩ ', 'fuck', 'shit', 'bitch', 'pussy', 'porn'];
const BAD_JOIN = ['dmm', 'dcm', 'dkm', 'vcl', 'vkl', 'clmm', 'occho', 'cailon', 'concac', 'dume', 'fuck', 'shit', 'bitch', 'porn', 'sex'];
const BAD_WORD = new Set(['dit', 'djt', 'lon', 'loz', 'cac', 'buoi', 'deo', 'dm', 'dcmm', 'dmcs', 'vl', 'cl', 'clm', 'cmm', 'cc', 'dis', 'admin']);

export function cleanName(v) {
  let s = String(v ?? '').normalize('NFC').replace(/[\p{C}<>]/gu, '').replace(/\s+/g, ' ').trim();
  const cp = [...s];
  if (cp.length > 16) s = cp.slice(0, 16).join('').trim();
  return s;
}
export function badName(s) {
  if ((s.match(/[\p{L}\p{N}]/gu) || []).length < 2) return 'short';
  const low = s.toLowerCase();
  const plain = low.normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/đ/g, 'd');
  const leet = plain.replace(/[0134@$]/g, c => ({ 0: 'o', 1: 'i', 3: 'e', 4: 'a', '@': 'a', $: 's' })[c]);
  const joined = leet.replace(/[^a-z0-9]/g, '');
  const words = plain.split(/[^a-z0-9]+/).concat(leet.split(/[^a-z0-9]+/)).filter(Boolean);
  if (/https?:|www\.|\.(com|vn|net|org|xyz|me)\b/.test(plain)) return 'link';
  if (BAD_SUB.some(w => (low + ' ').includes(w)) || BAD_JOIN.some(w => joined.includes(w)) || words.some(w => BAD_WORD.has(w))) return 'bad';
  return '';
}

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

const okPid = p => typeof p === 'string' && /^[a-z0-9]{12,32}$/.test(p);
// Điểm lưu = điểm thật + phần lẻ theo thời gian: ai đạt trước thì đứng trên khi bằng điểm.
const packed = s => s + (4e9 - Math.floor(Date.now() / 1000)) / 1e10;

async function board(g, pid) {
  const k = 'bxh:' + g;
  const [flat, rank, sc, total] = await redis([
    ['ZRANGE', k, '0', String(TOP - 1), 'REV', 'WITHSCORES'],
    ['ZREVRANK', k, pid || '-'],
    ['ZSCORE', k, pid || '-'],
    ['ZCARD', k]
  ]);
  const ids = [], scores = [];
  for (let i = 0; i < (flat || []).length; i += 2) { ids.push(flat[i]); scores.push(Math.floor(+flat[i + 1])); }
  const want = ids.slice();
  if (pid && sc != null && !want.includes(pid)) want.push(pid);
  const names = want.length ? (await redis([['HMGET', 'bxh:n', ...want]]))[0] : [];
  const top = ids.map((id, i) => ({ n: names[i] || 'Ẩn danh', s: scores[i], me: !!pid && id === pid }));
  const me = pid && sc != null ? { r: +rank + 1, s: Math.floor(+sc), n: names[want.indexOf(pid)] || '' } : null;
  return { top, me, total: +total || 0 };
}

function ipKey(req) {
  const ip = (req.headers.get('x-real-ip') || req.headers.get('x-forwarded-for') || '').split(',')[0].trim() || 'x';
  return 'rl:' + createHash('sha256').update('nmd:' + ip).digest('hex').slice(0, 20);
}

export async function GET(req) {
  if (!RURL || !RTOKEN) return out({ error: 'chua-ket-noi' }, 503);
  const u = new URL(req.url), g = u.searchParams.get('g'), p = u.searchParams.get('p');
  if (!GAMES[g]) return out({ error: 'game' }, 400);
  try {
    if (okPid(p)) return out(await board(g, p));
    return out(await board(g, null), 200, 'public, s-maxage=10, stale-while-revalidate=30');
  } catch (e) {
    console.error('bxh GET', e);
    return out({ error: 'loi' }, 502);
  }
}

export async function POST(req) {
  if (!RURL || !RTOKEN) return out({ error: 'chua-ket-noi' }, 503);
  let b;
  try { b = await req.json(); } catch { return out({ error: 'du-lieu' }, 400); }
  const g = b && b.g, p = b && b.p;
  if (!GAMES[g] || !okPid(p)) return out({ error: 'du-lieu' }, 400);
  const n = cleanName(b.n), why = badName(n);
  if (why) return out({ error: 'ten', why }, 400);
  const hasScore = b.s !== undefined && b.s !== null;
  const s = Number(b.s), h = Number(b.h), d = Number(b.d);
  if (hasScore && (!Number.isInteger(s) || s < 1 || !Number.isFinite(d) || !GAMES[g].ok(s, h, d))) return out({ error: 'diem' }, 400);
  try {
    const rk = ipKey(req);
    const [, used] = await redis([['SET', rk, '0', 'EX', '600', 'NX'], ['INCR', rk]]);
    if (+used > RATE) return out({ error: 'nhanh-qua' }, 429);
    const k = 'bxh:' + g;
    if (hasScore) {
      await redis([
        ['ZADD', k, 'GT', String(packed(s)), p],
        ['HSET', 'bxh:n', p, n],
        ['ZREMRANGEBYRANK', k, '0', String(-(KEEP + 1))]
      ]);
    } else {
      const [cur] = await redis([['ZSCORE', k, p]]);
      if (cur == null) return out({ error: 'chua-co-diem' }, 404);
      await redis([['HSET', 'bxh:n', p, n]]);
    }
    return out({ ok: true, ...(await board(g, p)) });
  } catch (e) {
    console.error('bxh POST', e);
    return out({ error: 'loi' }, 502);
  }
}
