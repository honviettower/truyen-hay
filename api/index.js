// Máy chủ "Thế Giới Truyện Hay" - Vercel Serverless Function + Upstash Redis (REST)
const crypto = require('crypto');
// Nhận biến môi trường với bất kỳ tiền tố nào (KV_, STORAGE_, UPSTASH_REDIS_...)
const envKeys = Object.keys(process.env);
const kUrl = envKeys.find(k => /(_REST_API_URL|_REST_URL)$/.test(k) && process.env[k].startsWith('http'));
const kTok = envKeys.find(k => /(_REST_API_TOKEN|_REST_TOKEN)$/.test(k) && !/READ_ONLY/.test(k));
const URL_ = kUrl && process.env[kUrl];
const TOK_ = kTok && process.env[kTok];
const HD = { Authorization: 'Bearer ' + TOK_, 'Content-Type': 'application/json' };
async function R(c) { const r = await fetch(URL_, { method: 'POST', headers: HD, body: JSON.stringify(c) }); const j = await r.json(); if (j.error) throw new Error(j.error); return j.result; }
async function P(cs) { if (!cs.length) return []; const r = await fetch(URL_ + '/pipeline', { method: 'POST', headers: HD, body: JSON.stringify(cs) }); const j = await r.json(); return j.map(x => { if (x.error) throw new Error(x.error); return x.result; }); }
const J = s => (s ? JSON.parse(s) : null);
const fold = s => s.normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/gi, 'd').toLowerCase().replace(/\s+/g, ' ').trim();
const GENRES = ['Tiên hiệp', 'Tình cảm', 'Phiêu lưu', 'Trinh thám', 'Kinh dị', 'Hài hước', 'Học đường', 'Truyện tranh', 'Khác'];
class E extends Error { constructor(m, c = 400) { super(m); this.c = c; } }
const rid = () => crypto.randomBytes(5).toString('hex');
const hashPw = (p, salt = crypto.randomBytes(16).toString('hex')) => salt + ':' + crypto.scryptSync(p, salt, 32).toString('hex');
const okPw = (p, h) => { const [s, x] = h.split(':'); return crypto.timingSafeEqual(Buffer.from(hashPw(p, s).split(':')[1], 'hex'), Buffer.from(x, 'hex')); };
const isImg = (d, max) => typeof d === 'string' && /^data:image\/(jpeg|png|webp|gif);base64,/.test(d) && d.length <= max;
const clean = n => String(n || '').trim().replace(/\s+/g, ' ');
const need = u => { if (!u) throw new E('Hãy đăng nhập.', 401); return u; };
const mkTok = async uid => { const t = crypto.randomBytes(24).toString('hex'); await R(['SET', 't:' + t, uid, 'EX', 2592000]); return t; };
const avUrl = u => (u.avatar ? `/api?img=a.${u.id}.${u.av || 0}` : '');
const pubUser = (u, f) => ({ id: u.id, name: u.name, bio: u.bio || '', avatar: avUrl(u), followers: f || 0 });
async function usersOf(ids, me) {
  ids = [...new Set(ids)]; if (!ids.length) return [];
  const raw = await R(['MGET', ...ids.map(i => 'u:' + i)]); const fl = await P(ids.map(i => ['SCARD', 'fl:' + i]));
  return raw.map((r, k) => { const u = J(r); if (!u) return null; const o = pubUser(u, fl[k]); if (me && me.id === u.id) o.following = u.following || []; return o; }).filter(Boolean);
}
async function stats(ss) {
  const r = await P(ss.flatMap(s => [['SMEMBERS', 'lk:' + s.id], ['GET', 'v:' + s.id], ['LLEN', 'cm:' + s.id]]));
  return ss.map((s, i) => ({ likes: r[i * 3] || [], views: +r[i * 3 + 1] || 0, cc: r[i * 3 + 2] || 0 }));
}
const light = (s, x) => ({ id: s.id, ownerId: s.ownerId, title: s.title, intro: s.intro, genre: s.genre, cover: s.cover ? `/api?img=c.${s.id}.${s.cv || 0}` : '', published: s.published, updated: s.updated, chapters: s.chapters.map(c => ({ id: c.id, title: c.title })), likes: x.likes, views: x.views, cc: x.cc, comments: [] });
async function getS(id) { return J(await R(['GET', 's:' + id])); }
async function own(u, id) { need(u); const s = await getS(id); if (!s) throw new E('Không tìm thấy truyện.', 404); if (s.ownerId !== u.id) throw new E('Chỉ tác giả mới được chỉnh sửa truyện này.', 403); return s; }
async function saveS(s) { s.updated = Date.now(); const j = JSON.stringify(s); if (j.length > 950000) throw new E('Truyện quá nặng (nhiều ảnh). Hãy giảm bớt ảnh.'); await R(['SET', 's:' + s.id, j]); }
const vis = (s, u) => s && (s.published || (u && u.id === s.ownerId));

const A = {
  async state(b, u) {
    const ids = await R(['SMEMBERS', 'stories']); const raw = ids.length ? await R(['MGET', ...ids.map(i => 's:' + i)]) : [];
    const ss = raw.map(J).filter(s => s && vis(s, u)); const st = await stats(ss);
    const us = await usersOf([...ss.map(s => s.ownerId), ...(u ? [u.id] : [])], u);
    return { me: u ? u.id : null, users: us, stories: ss.map((s, i) => light(s, st[i])) };
  },
  async story(b, u) {
    const s = await getS(b.id); if (!vis(s, u)) throw new E('Không tìm thấy truyện.', 404);
    const [x] = await stats([s]); const cm = (await R(['LRANGE', 'cm:' + s.id, 0, -1])).map(J);
    const us = await usersOf([s.ownerId, ...cm.map(c => c.userId), ...(u ? [u.id] : [])], u);
    return { story: { ...light(s, x), chapters: s.chapters, comments: cm }, users: us };
  },
  async user(b, u) { const us = await usersOf([String(b.id)], u); if (!us[0]) throw new E('Không tìm thấy tác giả.', 404); return { user: us[0] }; },
  async check(b, u) { const o = await R(['GET', 'n:' + fold(clean(b.name))]); return { ok: !o || (u && o === u.id) }; },
  async register(b) {
    const n = clean(b.name), p = String(b.pw || '');
    if (n.length < 3 || n.length > 40) throw new E('Tên dài 3–40 ký tự.');
    if (p.length < 6) throw new E('Mật khẩu cần ít nhất 6 ký tự.');
    const uid = rid();
    // SET NX là thao tác nguyên tử: hai người đăng ký cùng lúc thì chỉ một người thành công
    if (!(await R(['SET', 'n:' + fold(n), uid, 'NX']))) throw new E('Tên tác giả này đã có người dùng.', 409);
    const u = { id: uid, name: n, pw: hashPw(p), avatar: isImg(b.avatar, 200000) ? b.avatar : '', av: Date.now(), bio: '', following: [], nameAt: 0 };
    await P([['SET', 'u:' + uid, JSON.stringify(u)], ['SADD', 'users', uid]]);
    return { token: await mkTok(uid) };
  },
  async login(b) {
    const n = clean(b.name), k = 'rl:' + fold(n); const c = await R(['INCR', k]); if (c === 1) await R(['EXPIRE', k, 900]);
    if (c > 10) throw new E('Thử quá nhiều lần. Hãy đợi 15 phút.', 429);
    const uid = await R(['GET', 'n:' + fold(n)]); const u = uid && J(await R(['GET', 'u:' + uid]));
    if (!u || !okPw(String(b.pw || ''), u.pw)) throw new E('Sai tên tác giả hoặc mật khẩu.', 401);
    await R(['DEL', k]); return { token: await mkTok(u.id) };
  },
  async logout(b, u, t) { if (t) await R(['DEL', 't:' + t]); return {}; },
  async profile(b, u) {
    need(u); const n = clean(b.name); if (n.length < 3 || n.length > 40) throw new E('Tên dài 3–40 ký tự.');
    if (n !== u.name) {
      if (u.nameAt && Date.now() - u.nameAt < 2592e6) throw new E('Bạn chỉ được đổi tên tác giả mỗi 30 ngày.');
      const nk = fold(n), ok = fold(u.name);
      if (nk !== ok) { if (!(await R(['SET', 'n:' + nk, u.id, 'NX']))) throw new E('Tên tác giả này đã có người dùng.', 409); await R(['DEL', 'n:' + ok]); }
      u.name = n; u.nameAt = Date.now();
    }
    u.bio = String(b.bio || '').trim().slice(0, 300);
    if (isImg(b.avatar, 200000)) { u.avatar = b.avatar; u.av = Date.now(); }
    await R(['SET', 'u:' + u.id, JSON.stringify(u)]); return {};
  },
  async newStory(b, u) {
    need(u); const s = { id: rid(), ownerId: u.id, title: '', intro: '', genre: GENRES[0], cover: '', cv: 0, chapters: [], published: false, updated: Date.now() };
    await P([['SET', 's:' + s.id, JSON.stringify(s)], ['SADD', 'stories', s.id]]); return { id: s.id };
  },
  async saveStory(b, u) {
    const s = await own(u, b.id);
    if (b.title !== undefined) s.title = String(b.title).trim().slice(0, 120);
    if (b.intro !== undefined) s.intro = String(b.intro).slice(0, 2000);
    if (b.genre !== undefined && GENRES.includes(b.genre)) s.genre = b.genre;
    if (b.cover !== undefined) { if (!isImg(b.cover, 250000)) throw new E('Ảnh bìa không hợp lệ hoặc quá lớn.'); s.cover = b.cover; s.cv = Date.now(); }
    await saveS(s); return {};
  },
  async publish(b, u) {
    const s = await own(u, b.id);
    if (!s.published && (!s.title || !s.chapters.length)) throw new E('Cần có tên truyện và ít nhất một chương trước khi xuất bản.');
    s.published = !s.published; await saveS(s); return { published: s.published };
  },
  async delStory(b, u) { const s = await own(u, b.id); await P([['DEL', 's:' + s.id], ['SREM', 'stories', s.id], ['DEL', 'lk:' + s.id], ['DEL', 'cm:' + s.id], ['DEL', 'v:' + s.id]]); return {}; },
  async addChapter(b, u) { const s = await own(u, b.id); if (s.chapters.length >= 300) throw new E('Tối đa 300 chương.'); s.chapters.push({ id: rid(), title: '', text: '', images: [] }); await saveS(s); return { index: s.chapters.length - 1 }; },
  async saveChapter(b, u) { const s = await own(u, b.id); const c = s.chapters[b.i]; if (!c) throw new E('Không tìm thấy chương.', 404); c.title = String(b.title || '').trim().slice(0, 150); c.text = String(b.text || '').slice(0, 200000); await saveS(s); return {}; },
  async addImages(b, u) {
    const s = await own(u, b.id); const c = s.chapters[b.i]; if (!c) throw new E('Không tìm thấy chương.', 404);
    const im = Array.isArray(b.images) ? b.images : []; if (!im.every(d => isImg(d, 300000))) throw new E('Ảnh không hợp lệ hoặc quá lớn.');
    if (c.images.length + im.length > 12) throw new E('Mỗi chương tối đa 12 ảnh.'); c.images.push(...im); await saveS(s); return {};
  },
  async rmImage(b, u) { const s = await own(u, b.id); const c = s.chapters[b.i]; if (!c) throw new E('Không tìm thấy chương.', 404); c.images.splice(+b.k, 1); await saveS(s); return {}; },
  async like(b, u) { need(u); const s = await getS(b.id); if (!s || !s.published) throw new E('Không tìm thấy truyện.', 404); const has = await R(['SISMEMBER', 'lk:' + s.id, u.id]); await R([has ? 'SREM' : 'SADD', 'lk:' + s.id, u.id]); return { liked: !has }; },
  async follow(b, u) {
    need(u); const id = String(b.id); if (id === u.id) throw new E('Không thể tự theo dõi chính mình.');
    if (!(await R(['GET', 'u:' + id]))) throw new E('Không tìm thấy tác giả.', 404);
    u.following = u.following || []; const i = u.following.indexOf(id);
    if (i < 0) { u.following.push(id); await R(['SADD', 'fl:' + id, u.id]); } else { u.following.splice(i, 1); await R(['SREM', 'fl:' + id, u.id]); }
    await R(['SET', 'u:' + u.id, JSON.stringify(u)]); return { following: i < 0 };
  },
  async comment(b, u) {
    need(u); const s = await getS(b.id); if (!vis(s, u)) throw new E('Không tìm thấy truyện.', 404);
    const t = String(b.text || '').trim().slice(0, 500); if (!t) throw new E('Hãy nhập nội dung bình luận.');
    if ((await R(['LLEN', 'cm:' + s.id])) >= 1000) throw new E('Truyện đã đủ số bình luận.');
    await R(['RPUSH', 'cm:' + s.id, JSON.stringify({ id: rid(), userId: u.id, text: t, at: Date.now() })]); return {};
  },
  async delComment(b, u) {
    need(u); const s = await getS(b.id); if (!s) throw new E('Không tìm thấy truyện.', 404);
    const raws = await R(['LRANGE', 'cm:' + s.id, 0, -1]); const raw = raws.find(r => J(r).id === b.cid); if (!raw) throw new E('Không tìm thấy bình luận.', 404);
    const c = J(raw); if (c.userId !== u.id && s.ownerId !== u.id) throw new E('Bạn không có quyền xóa bình luận này.', 403);
    await R(['LREM', 'cm:' + s.id, 1, raw]); return {};
  },
  async view(b) { const s = await getS(b.id); if (s && s.published) await R(['INCR', 'v:' + s.id]); return {}; },
};

module.exports = async (req, res) => {
  try {
    if (req.method === 'GET' && !(req.query && req.query.img)) return res.status(200).json({ api: 'ok', database: !!(URL_ && TOK_) });
    if (!URL_ || !TOK_) throw new E('Máy chủ chưa kết nối cơ sở dữ liệu (thiếu biến môi trường Upstash/KV).', 500);
    if (req.method === 'GET') {
      const [t, i] = String((req.query && req.query.img) || '').split('.'); let d = '';
      if (t === 'c') { const s = await getS(i); d = s && s.cover; } else if (t === 'a') { const u = J(await R(['GET', 'u:' + i])); d = u && u.avatar; }
      const m = /^data:(image\/[a-z]+);base64,(.+)$/.exec(d || ''); if (!m) { res.statusCode = 404; return res.end(); }
      res.setHeader('Content-Type', m[1]); res.setHeader('Cache-Control', 'public, max-age=31536000, immutable'); return res.end(Buffer.from(m[2], 'base64'));
    }
    const b = req.body || {}; const f = Object.prototype.hasOwnProperty.call(A, b.act) ? A[b.act] : null; if (!f) throw new E('Yêu cầu không hợp lệ.', 404);
    const t = (req.headers.authorization || '').slice(7); let u = null;
    if (t) { const uid = await R(['GET', 't:' + t]); if (uid) u = J(await R(['GET', 'u:' + uid])); }
    const out = await f(b, u, t); res.setHeader('Cache-Control', 'no-store'); res.status(200).json(out);
  } catch (e) { res.status(e.c || 500).json({ error: e.c ? e.message : 'Lỗi máy chủ.' }); if (!e.c) console.error(e); }
};
