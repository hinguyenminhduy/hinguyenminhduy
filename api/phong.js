// Phòng chơi online cho game Tỉ Thí Cầu Lông (Góc giải trí, web Nguyễn Minh Duy).
// Máy chủ chỉ giữ danh sách người trong phòng và chuyển tin bắt tay để hai máy nối thẳng với nhau (WebRTC).
// Khi hai máy không nối thẳng được (một số mạng 4G), tin trong trận cũng đi qua đây, chậm hơn chút.
// Tất cả là POST /api/phong, trường a cho biết việc cần làm:
//   tao  {m, n, lk, b}                 -> {c, i, k, r}   tạo phòng (m: 1v1 | coop | 2v2, b: độ khó bot)
//   vao  {c, n, lk}                    -> {i, k, r}      vào phòng bằng mã
//   nhan {c, i, k, v, x}               -> {v, m, r?}     lấy tin gửi cho mình (r: phòng, khi có thay đổi)
//   gui  {c, i, k, to, m:[...]}        -> {ok}           gửi tin cho một người trong phòng
//   doi  {c, i, k, sd?, lk?, b?, st?, kick?} -> {r}      đổi phe, đồ đang dùng, độ khó, trạng thái phòng, mời ra
//   roi  {c, i, k}                     -> {ok}           rời phòng (chủ phòng rời thì đóng phòng)
// Dữ liệu nằm trong Upstash Redis (cùng kho với Bảng vàng), tự xoá sau vài giờ.
import { createHash, randomBytes } from 'node:crypto';

const RURL = (process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, '');
const RTOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || '';

const CAP = { '1v1': 2, coop: 2, '2v2': 4 };
const DIFF = ['de', 'vua', 'kho', 'trum'];
const AB = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // không có I, O, 0, 1 cho dễ đọc
const A36 = 'abcdefghijklmnopqrstuvwxyz0123456789';
const TTL = 3 * 3600, LIVE = 30000, QMAX = 200, QTTL = 900, MSG_MAX = 10000, BODY_MAX = 24000;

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

const out = (body, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' } });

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

const rnd = (n, abc) => { const b = randomBytes(n); let s = ''; for (let i = 0; i < n; i++) s += abc[b[i] % abc.length]; return s; };
const okC = c => typeof c === 'string' && /^[A-HJ-NP-Z2-9]{4}$/.test(c);
const okI = i => typeof i === 'string' && /^[a-z0-9]{10}$/.test(i);
const okK = k => typeof k === 'string' && /^[a-z0-9]{16}$/.test(k);
const K = c => ({ r: 'ph:' + c, p: 'ph:' + c + ':p', k: 'ph:' + c + ':k', s: 'ph:' + c + ':s', q: i => 'ph:' + c + ':q:' + i });
const pairs = a => { const o = {}; for (let i = 0; Array.isArray(a) && i < a.length; i += 2) o[a[i]] = a[i + 1]; return o; };

function cleanLook(lk) {
  const o = {};
  for (const f of ['rk', 'ao', 'br']) { const v = lk && lk[f]; o[f] = typeof v === 'string' && /^[a-z0-9-]{1,8}$/.test(v) ? v : ''; }
  const lv = Math.floor(Number(lk && lk.lv));
  o.lv = lv >= 1 && lv <= 99 ? lv : 1;
  return o;
}

function ipKey(req, what) {
  const ip = (req.headers.get('x-real-ip') || req.headers.get('x-forwarded-for') || '').split(',')[0].trim() || 'x';
  return 'rl:ph' + what + ':' + createHash('sha256').update('nmd:' + ip).digest('hex').slice(0, 20);
}
async function limited(req, what, max) {
  const rk = ipKey(req, what);
  const [, used] = await redis([['SET', rk, '0', 'EX', '600', 'NX'], ['INCR', rk]]);
  return +used > max;
}

// Phòng nhìn từ phía người chơi: không bao giờ trả khoá bí mật.
async function view(c) {
  const k = K(c);
  const [r, p, s] = await redis([['HGETALL', k.r], ['HGETALL', k.p], ['HGETALL', k.s]]);
  const R = pairs(r);
  if (!R.h) return null;
  const P = pairs(p), S = pairs(s), now = Date.now();
  const pl = Object.entries(P).map(([i, j]) => {
    let o = {}; try { o = JSON.parse(j); } catch { }
    return { i, n: o.n || '?', lk: o.lk || {}, sd: o.sd ? 1 : 0, j: +o.j || 0, on: now - (+S[i] || 0) < LIVE };
  }).sort((a, b) => a.j - b.j);
  return { c, m: R.m, h: R.h, b: R.b || 'vua', st: R.st || 'lobby', v: +R.v || 0, p: pl };
}

// Lấy tin + đánh dấu còn online, trong một lần gọi Redis (kiểm khoá trước rồi mới lấy tin).
const PULL = `local k=redis.call('HGET',KEYS[1],ARGV[1])
if not k then return {0} end
if k~=ARGV[2] then return {1} end
redis.call('HSET',KEYS[2],ARGV[1],ARGV[3])
local m=redis.call('LPOP',KEYS[3],100)
local v=redis.call('HGET',KEYS[4],'v')
if ARGV[4]=='1' then for i=4,7 do redis.call('EXPIRE',KEYS[i],tonumber(ARGV[5])) end end
if not m then m={} end
return {2,v or '0',m}`;
const PUSH = `local k=redis.call('HGET',KEYS[1],ARGV[1])
if not k then return 0 end
if k~=ARGV[2] then return 1 end
if redis.call('HEXISTS',KEYS[1],ARGV[3])==0 then return 3 end
for i=5,#ARGV do redis.call('RPUSH',KEYS[2],ARGV[i]) end
redis.call('LTRIM',KEYS[2],-tonumber(ARGV[4]),-1)
redis.call('EXPIRE',KEYS[2],${QTTL})
return 2`;

async function who(c, i, key) {
  if (!okC(c) || !okI(i) || !okK(key)) return 'du-lieu';
  const [kk] = await redis([['HGET', K(c).k, i]]);
  if (kk == null) return 'het';
  return kk === key ? '' : 'du-lieu';
}
const keysOf = c => { const k = K(c); return [k.r, k.p, k.k, k.s]; };
const expireAll = c => keysOf(c).map(x => ['EXPIRE', x, String(TTL)]);

async function create(req, b) {
  const m = b.m;
  if (!CAP[m]) return out({ error: 'du-lieu' }, 400);
  const n = cleanName(b.n), why = badName(n);
  if (why) return out({ error: 'ten', why }, 400);
  if (await limited(req, 'tao', 15)) return out({ error: 'nhanh-qua' }, 429);
  const lk = cleanLook(b.lk), diff = DIFF.includes(b.b) ? b.b : 'vua', i = rnd(10, A36), key = rnd(16, A36), now = Date.now();
  let c = '';
  for (let t = 0; t < 8 && !c; t++) {
    const cc = rnd(4, AB);
    const [ok] = await redis([['HSETNX', K(cc).r, 'h', i]]);
    if (+ok === 1) c = cc;
  }
  if (!c) return out({ error: 'loi' }, 503);
  const k = K(c);
  await redis([
    ['HSET', k.r, 'm', m, 'b', diff, 'st', 'lobby', 'v', '1', 't', String(now)],
    ['HSET', k.p, i, JSON.stringify({ n, lk, sd: 0, j: now })],
    ['HSET', k.k, i, key],
    ['HSET', k.s, i, String(now)],
    ...expireAll(c)
  ]);
  return out({ c, i, k: key, r: await view(c) });
}

async function join(req, b) {
  const c = String(b.c || '').toUpperCase();
  if (!okC(c)) return out({ error: 'khong-co' }, 404);
  const n = cleanName(b.n), why = badName(n);
  if (why) return out({ error: 'ten', why }, 400);
  if (await limited(req, 'vao', 40)) return out({ error: 'nhanh-qua' }, 429);
  const R = await view(c);
  if (!R) return out({ error: 'khong-co' }, 404);
  const k = K(c), host = R.p.find(p => p.i === R.h);
  if (!host || !host.on) return out({ error: 'khong-co' }, 404);
  if (R.st !== 'lobby') return out({ error: 'dang-choi' }, 409);
  // dọn người đã tắt máy mà chưa kịp rời phòng
  const stale = R.p.filter(p => !p.on && p.i !== R.h);
  if (stale.length) await redis(stale.flatMap(p => [['HDEL', k.p, p.i], ['HDEL', k.k, p.i], ['HDEL', k.s, p.i], ['DEL', k.q(p.i)]]));
  const pl = R.p.filter(p => !stale.includes(p));
  if (pl.length >= CAP[R.m]) return out({ error: 'day' }, 409);
  const n0 = pl.filter(p => p.sd === 0).length, n1 = pl.length - n0;
  const sd = R.m === '1v1' ? 1 : R.m === 'coop' ? 0 : (n0 <= n1 ? 0 : 1);
  const i = rnd(10, A36), key = rnd(16, A36), now = Date.now();
  const res = await redis([
    ['HSET', k.p, i, JSON.stringify({ n, lk: cleanLook(b.lk), sd, j: now })],
    ['HSET', k.k, i, key],
    ['HSET', k.s, i, String(now)],
    ['HINCRBY', k.r, 'v', '1'],
    ['HLEN', k.p],
    ...expireAll(c)
  ]);
  if (+res[4] > CAP[R.m]) {
    await redis([['HDEL', k.p, i], ['HDEL', k.k, i], ['HDEL', k.s, i], ['HINCRBY', k.r, 'v', '1']]);
    return out({ error: 'day' }, 409);
  }
  return out({ i, k: key, r: await view(c) });
}

async function pull(b) {
  const c = b.c, i = b.i, key = b.k;
  if (!okC(c) || !okI(i) || !okK(key)) return out({ error: 'du-lieu' }, 400);
  const k = K(c);
  const [res] = await redis([['EVAL', PULL, '7', k.k, k.s, k.q(i), k.r, k.p, k.k, k.s, i, key, String(Date.now()), b.x ? '1' : '0', String(TTL)]]);
  const st = +res[0];
  if (st === 0) return out({ error: 'het' }, 410);
  if (st === 1) return out({ error: 'du-lieu' }, 403);
  const v = +res[1] || 0, m = [];
  for (const s of res[2] || []) { try { m.push(JSON.parse(s)); } catch { } }
  const body = { v, m };
  if (v !== +b.v) { const r = await view(c); if (!r) return out({ error: 'het' }, 410); body.r = r; }
  return out(body);
}

async function push(b, size) {
  const c = b.c, i = b.i, key = b.k, to = b.to;
  if (!okC(c) || !okI(i) || !okK(key) || !okI(to) || to === i) return out({ error: 'du-lieu' }, 400);
  if (size > BODY_MAX || !Array.isArray(b.m) || !b.m.length || b.m.length > 20) return out({ error: 'du-lieu' }, 400);
  const msgs = [];
  for (const d of b.m) {
    if (!d || typeof d !== 'object' || Array.isArray(d)) return out({ error: 'du-lieu' }, 400);
    const s = JSON.stringify({ f: i, d });
    if (s.length > MSG_MAX) return out({ error: 'du-lieu' }, 400);
    msgs.push(s);
  }
  const k = K(c);
  const [res] = await redis([['EVAL', PUSH, '2', k.k, k.q(to), i, key, to, String(QMAX), ...msgs]]);
  const st = +res;
  if (st === 0) return out({ error: 'het' }, 410);
  if (st === 1) return out({ error: 'du-lieu' }, 403);
  if (st === 3) return out({ error: 'khong-thay' }, 404);
  return out({ ok: true });
}

async function change(b) {
  const why = await who(b.c, b.i, b.k);
  if (why) return out({ error: why }, why === 'het' ? 410 : 403);
  const c = b.c, k = K(c), R = await view(c);
  if (!R) return out({ error: 'het' }, 410);
  const host = R.h === b.i, cmds = [];
  if (host && okI(b.kick) && b.kick !== R.h && R.p.some(p => p.i === b.kick))
    cmds.push(['HDEL', k.p, b.kick], ['HDEL', k.k, b.kick], ['HDEL', k.s, b.kick], ['DEL', k.q(b.kick)]);
  if (host && DIFF.includes(b.b)) cmds.push(['HSET', k.r, 'b', b.b]);
  if (host && (b.st === 'play' || b.st === 'lobby')) cmds.push(['HSET', k.r, 'st', b.st]);
  const me = R.p.find(p => p.i === b.i);
  if (me) {
    let sd = me.sd, lk = me.lk, ch = false;
    if ((b.sd === 0 || b.sd === 1) && R.m === '2v2' && me.sd !== b.sd && R.p.filter(p => p.sd === b.sd).length < 2) { sd = b.sd; ch = true; }
    if (b.lk && typeof b.lk === 'object') { lk = cleanLook(b.lk); ch = true; }
    if (ch) cmds.push(['HSET', k.p, b.i, JSON.stringify({ n: me.n, lk, sd, j: me.j })]);
  }
  if (cmds.length) await redis([...cmds, ['HINCRBY', k.r, 'v', '1'], ...expireAll(c)]);
  return out({ r: await view(c) });
}

async function leave(b) {
  const why = await who(b.c, b.i, b.k);
  if (why) return out({ ok: true });
  const c = b.c, k = K(c), R = await view(c);
  if (!R) return out({ ok: true });
  if (R.h === b.i) await redis([...keysOf(c).map(x => ['DEL', x]), ...R.p.map(p => ['DEL', k.q(p.i)])]);
  else await redis([['HDEL', k.p, b.i], ['HDEL', k.k, b.i], ['HDEL', k.s, b.i], ['DEL', k.q(b.i)], ['HINCRBY', k.r, 'v', '1']]);
  return out({ ok: true });
}

export async function POST(req) {
  if (!RURL || !RTOKEN) return out({ error: 'chua-ket-noi' }, 503);
  let txt = '', b;
  try { txt = await req.text(); b = JSON.parse(txt); } catch { return out({ error: 'du-lieu' }, 400); }
  if (!b || typeof b !== 'object') return out({ error: 'du-lieu' }, 400);
  try {
    switch (b.a) {
      case 'tao': return await create(req, b);
      case 'vao': return await join(req, b);
      case 'nhan': return await pull(b);
      case 'gui': return await push(b, txt.length);
      case 'doi': return await change(b);
      case 'roi': return await leave(b);
      default: return out({ error: 'du-lieu' }, 400);
    }
  } catch (e) {
    console.error('phong', b.a, e);
    return out({ error: 'loi' }, 502);
  }
}

export function GET() { return out({ error: 'dung-post' }, 405); }
