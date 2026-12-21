// Cây mai điều ước ngày Tết (trước là Cây thông điều ước Giáng sinh), web Nguyễn Minh Duy.
// GET  /api/uoc[?o=0]            -> { list:[{i,n,m,k,t}], total, more }   (mới nhất trước, mỗi trang 48)
// POST /api/uoc {p,n,m,k}        -> treo bao lì xì điều ước mới, trả { ok, w, list, total, more }
// POST /api/uoc {a:'xoa',p,i}    -> gỡ điều ước của chính mình (đúng máy đã treo)
// Dữ liệu nằm chung Upstash Redis với Bảng vàng. Không cần thư viện ngoài: gọi Upstash qua REST bằng fetch.
//   mai:w:<id>  JSON {i,n,m,k,t,h}  (h = dấu mã máy, không bao giờ trả ra ngoài), tự hết hạn sau 400 ngày
//   mai:z       zset id theo thời gian treo
//   mai:n       tổng số điều ước đang treo
// Cây mai (21/12/2026) bắt đầu trống: điều ước cũ của cây thông nằm ở khoá uoc:*, không còn hiện, tự hết hạn.
// Muốn gỡ một điều ước không phù hợp: vào Upstash Data Browser, xoá khoá mai:w:<id> (trang sẽ tự dọn phần còn lại).
import { createHash, randomBytes } from 'node:crypto';

const RURL = (process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, '');
const RTOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || '';

const PAGE = 48, KEEP = 3000, MAXLEN = 140, KINDS = 6;
const RATE = 8;       // 8 lần gửi hoặc gỡ / 10 phút / mạng
const PER_DAY = 15;   // 15 điều ước / ngày / máy
const TTL = 400 * 86400;

// Tên: giống hệt bộ lọc của Bảng vàng (api/bxh.js) để người chơi dùng chung một tên.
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

// Lời ước: câu dài nên lọc theo từng từ, để "các bạn", "lớn lên", "buổi tối" không bị chặn nhầm.
const BAD_VI = new Set(['địt', 'đụ', 'lồn', 'cặc', 'buồi', 'đéo', 'đĩ', 'đm', 'đmm', 'đcm', 'đkm', 'đjt', 'đcmm']);
const BAD_ASCII = new Set(['dm', 'dmm', 'dcm', 'dkm', 'dcmm', 'dmcs', 'vcl', 'vkl', 'vl', 'cl', 'clm', 'cmm', 'cc', 'djt', 'dis', 'loz', 'fuck', 'fck', 'fuk', 'shit', 'bitch', 'pussy', 'porn', 'sex', 'cunt', 'dick']);
const BAD_PAIR = new Set(['dit me', 'dit cu', 'dit con', 'du ma', 'du me', 'con cac', 'cai lon', 'lon me', 'cac me', 'deo me']);
const BAD_IN = ['fuck', 'shit', 'bitch', 'porn'];

export function cleanText(v) {
  let s = String(v ?? '').normalize('NFC').replace(/[\p{C}<>]/gu, ' ').replace(/\s+/g, ' ').trim();
  const cp = [...s];
  if (cp.length > MAXLEN) s = cp.slice(0, MAXLEN).join('').trim();
  return s;
}
export function badText(s) {
  if ((s.match(/\p{L}/gu) || []).length < 3) return 'short';
  const low = s.toLowerCase();
  const plain = low.normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/đ/g, 'd');
  if (/https?:|www\.|\.(com|vn|net|org|xyz|me|io|link|ly)\b|@[a-z0-9_.]{3,}/.test(plain)) return 'link';
  if (/\d{8,}/.test(plain.replace(/[\s.\-]/g, ''))) return 'so';
  const toks = low.split(/[^\p{L}\p{N}@$]+/u).filter(Boolean);
  const ascii = t => /^[a-z0-9@$]+$/.test(t);
  const leet = t => t.replace(/[0134@$]/g, c => ({ 0: 'o', 1: 'i', 3: 'e', 4: 'a', '@': 'a', $: 's' })[c]);
  for (let i = 0; i < toks.length; i++) {
    const t = toks[i];
    if (BAD_VI.has(t)) return 'bad';
    if (ascii(t)) {
      const l = leet(t);
      if (BAD_ASCII.has(t) || BAD_ASCII.has(l) || BAD_IN.some(w => l.includes(w))) return 'bad';
      const nx = toks[i + 1];
      if (nx && ascii(nx) && BAD_PAIR.has(l + ' ' + leet(nx))) return 'bad';
    }
  }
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
const okId = i => typeof i === 'string' && /^[a-z0-9]{8,20}$/.test(i);
const sig = p => createHash('sha256').update('uoc:' + p).digest('hex').slice(0, 20);
const pub = w => ({ i: w.i, n: w.n || '', m: w.m, k: w.k, t: w.t });

async function page(o) {
  const [ids, total] = await redis([
    ['ZRANGE', 'mai:z', String(o), String(o + PAGE - 1), 'REV'],
    ['GET', 'mai:n']
  ]);
  const list = [], gone = [];
  if (ids && ids.length) {
    const [vals, card] = await redis([['MGET', ...ids.map(i => 'mai:w:' + i)], ['ZCARD', 'mai:z']]);
    ids.forEach((id, j) => {
      let w = null;
      try { w = vals[j] ? JSON.parse(vals[j]) : null; } catch { w = null; }
      if (w && w.m) list.push(pub(w)); else gone.push(id);
    });
    // Điều ước đã bị xoá tay (Upstash) hoặc hết hạn: dọn khỏi danh sách và trừ vào tổng.
    if (gone.length) {
      const [rem] = await redis([['ZREM', 'mai:z', ...gone]]);
      if (+rem) await redis([['DECRBY', 'mai:n', String(+rem)]]);
    }
    return { list, total: Math.max(+total - gone.length || 0, list.length, 0), more: +card - gone.length > o + PAGE };
  }
  return { list, total: Math.max(+total || 0, 0), more: false };
}

function ipKey(req) {
  const ip = (req.headers.get('x-real-ip') || req.headers.get('x-forwarded-for') || '').split(',')[0].trim() || 'x';
  return 'rlu:' + createHash('sha256').update('nmd:' + ip).digest('hex').slice(0, 20);
}

export async function GET(req) {
  if (!RURL || !RTOKEN) return out({ error: 'chua-ket-noi' }, 503);
  const o = Math.max(0, Math.min(KEEP, Math.floor(+new URL(req.url).searchParams.get('o') || 0)));
  try {
    return out(await page(o), 200, o ? 'public, s-maxage=30, stale-while-revalidate=60' : 'public, s-maxage=5, stale-while-revalidate=20');
  } catch (e) {
    console.error('uoc GET', e);
    return out({ error: 'loi' }, 502);
  }
}

export async function POST(req) {
  if (!RURL || !RTOKEN) return out({ error: 'chua-ket-noi' }, 503);
  let b;
  try { b = await req.json(); } catch { return out({ error: 'du-lieu' }, 400); }
  const p = b && b.p;
  if (!okPid(p)) return out({ error: 'du-lieu' }, 400);
  const h = sig(p);

  if (b.a === 'xoa') {
    if (!okId(b.i)) return out({ error: 'du-lieu' }, 400);
    try {
      const rk = ipKey(req);
      const [, used, raw] = await redis([['SET', rk, '0', 'EX', '600', 'NX'], ['INCR', rk], ['GET', 'mai:w:' + b.i]]);
      if (+used > RATE * 3) return out({ error: 'nhanh-qua' }, 429);
      let w = null;
      try { w = raw ? JSON.parse(raw) : null; } catch { w = null; }
      if (!w) return out({ ok: true, ...(await page(0)) });
      if (w.h !== h) return out({ error: 'khong-phai' }, 403);
      const [removed] = await redis([['ZREM', 'mai:z', b.i], ['DEL', 'mai:w:' + b.i]]);
      if (+removed) await redis([['DECR', 'mai:n']]);
      return out({ ok: true, ...(await page(0)) });
    } catch (e) {
      console.error('uoc xoa', e);
      return out({ error: 'loi' }, 502);
    }
  }

  const m = cleanText(b.m), whyM = badText(m);
  if (whyM) return out({ error: 'loi-uoc', why: whyM }, 400);
  const n = cleanName(b.n);
  if (n) { const whyN = badName(n); if (whyN) return out({ error: 'ten', why: whyN }, 400); }
  const k = Number(b.k);
  if (!Number.isInteger(k) || k < 0 || k >= KINDS) return out({ error: 'du-lieu' }, 400);
  try {
    const rk = ipKey(req), dk = 'uocd:' + h, lk = 'uocl:' + h;
    const mh = createHash('sha256').update(m.toLowerCase()).digest('hex').slice(0, 16);
    const [, used, , day, last] = await redis([
      ['SET', rk, '0', 'EX', '600', 'NX'], ['INCR', rk],
      ['SET', dk, '0', 'EX', '86400', 'NX'], ['INCR', dk],
      ['GET', lk]
    ]);
    if (+used > RATE) return out({ error: 'nhanh-qua' }, 429);
    if (+day > PER_DAY) return out({ error: 'nhieu-qua' }, 429);
    if (last === mh) return out({ error: 'trung' }, 409);
    const t = Date.now();
    const i = t.toString(36) + randomBytes(3).toString('hex').slice(0, 4);
    const w = { i, n, m, k, t, h };
    await redis([
      ['SET', 'mai:w:' + i, JSON.stringify(w), 'EX', String(TTL)],
      ['ZADD', 'mai:z', String(t), i],
      ['INCR', 'mai:n'],
      ['SET', lk, mh, 'EX', '3600'],
      ['ZREMRANGEBYRANK', 'mai:z', '0', String(-(KEEP + 1))]
    ]);
    return out({ ok: true, w: pub(w), ...(await page(0)) });
  } catch (e) {
    console.error('uoc POST', e);
    return out({ error: 'loi' }, 502);
  }
}
