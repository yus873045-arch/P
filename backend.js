/* backend.js — ตัวเชื่อม Supabase + WebRTC
   แทนฟีเจอร์ห้อง/ฐานข้อมูล/ไฟล์ของ Claude Artifact ให้โค้ดเกมเดิมทำงานต่อได้โดยไม่ต้องแก้
   โหลดหลังสคริปต์หลักของ index.html */
(function () {
  'use strict';
  const CFG = window.RG_CONFIG || {};
  if (!window.supabase || !CFG.url || !CFG.key) {
    console.error('[backend] ยังไม่ได้ตั้งค่า config.js หรือโหลด supabase-js ไม่สำเร็จ');
    return;
  }
  const sb = window.supabase.createClient(CFG.url, CFG.key, { auth: { persistSession: true, autoRefreshToken: true } });
  const rid = () => Math.random().toString(36).slice(2, 12);

  // เข้าสู่ระบบแบบไม่ระบุตัวตน (ให้แต่ละเบราว์เซอร์มี uid ของตัวเอง ใช้ล็อกสิทธิ์แก้โปรไฟล์)
  let authP = null;
  const ensureAuth = () => authP || (authP = (async () => {
    try { const { data } = await sb.auth.getSession(); if (!data.session) await sb.auth.signInAnonymously(); }
    catch (e) { console.warn('[backend] เข้าสู่ระบบแบบไม่ระบุตัวตนไม่ได้ จะใช้ publishable key อย่างเดียว', e); }
  })());

  // ---------- ฐานข้อมูล (ตาราง kv) ----------
  const db = {
    doc(path) {
      return {
        async get() { await ensureAuth(); const { data, error } = await sb.from('kv').select('data').eq('path', path).maybeSingle(); if (error) throw error; return { exists: !!data, data: () => (data ? data.data : undefined) }; },
        async set(obj) { await ensureAuth(); const { error } = await sb.from('kv').upsert({ path, data: obj, updated_at: new Date().toISOString() }); if (error) throw error; },
        async delete() { await ensureAuth(); const { error } = await sb.from('kv').delete().eq('path', path); if (error) throw error; }
      };
    }
  };

  // ---------- ที่เก็บไฟล์ (Storage) ----------
  const BUCKET = 'songs';
  const toPath = x => { const m = String(x).match(/\/songs\/(.+)$/); return m ? decodeURIComponent(m[1]) : x; };
  const assets = {
    async upload(blob) {
      await ensureAuth();
      const t = blob.type || '', ext = t.includes('video') ? 'mp4' : t.includes('audio') ? 'mp3' : 'bin', path = 'u/' + rid() + rid() + '.' + ext;
      const { error } = await sb.storage.from(BUCKET).upload(path, blob, { contentType: t || 'application/octet-stream', upsert: false });
      if (error) throw error;
      return { url: sb.storage.from(BUCKET).getPublicUrl(path).data.publicUrl, path };
    },
    async remove(x) { await ensureAuth(); await sb.storage.from(BUCKET).remove([toPath(x)]); }
  };

  // ---------- ห้อง (Supabase Realtime Broadcast + heartbeat) ----------
  // ใช้ broadcast ส่งสถานะของตัวเองให้ทุกคนในห้อง + heartbeat ทุก 2.5 วินาที + หมดอายุใน 9 วินาที
  // (แก้ปัญหา "ผีในห้อง" และกรณีเห็นเพื่อนไม่เท่ากัน ที่เกิดจาก Presence ค้าง)
  const TTL = 9000;
  const room = {
    async join(name) {
      await ensureAuth();
      const key = rid();
      const ch = sb.channel('room:' + name, { config: { broadcast: { self: false, ack: false } } });
      const seen = {};
      let cb = null, state = {}, cbT = null, lastJson = '', lastSend = 0, tm = null, hb = null, closed = false;
      const fire = () => { if (cbT) return; cbT = setTimeout(() => { cbT = null; if (cb && !closed) cb(); }, 120); };
      const sendNow = () => {
        if (closed) return;
        lastSend = Date.now(); lastJson = JSON.stringify(state);
        try { ch.send({ type: 'broadcast', event: 'st', payload: { k: key, s: JSON.parse(lastJson) } }); } catch (e) { /* ignore */ }
      };
      ch.on('broadcast', { event: 'st' }, ({ payload: m }) => {
        if (!m || m.k === key) return;
        const isNew = !seen[m.k];
        seen[m.k] = { s: m.s, t: Date.now() };
        fire();
        if (isNew) sendNow();          // เจอคนใหม่ → ส่งสถานะของเราให้เขาทันที
      });
      ch.on('broadcast', { event: 'hi' }, ({ payload: m }) => { if (m && m.k !== key) sendNow(); });
      ch.on('broadcast', { event: 'bye' }, ({ payload: m }) => { if (m && seen[m.k]) { delete seen[m.k]; fire(); } });
      ch.on('broadcast', { event: 'rtc' }, ({ payload }) => { if (window.__rtcIn) window.__rtcIn(payload); });
      await new Promise((ok, no) => {
        const t = setTimeout(() => no(new Error('timeout')), 12000);
        ch.subscribe(s => {
          if (s === 'SUBSCRIBED') { clearTimeout(t); ok(); }
          else if (s === 'CHANNEL_ERROR' || s === 'TIMED_OUT') { clearTimeout(t); no(new Error('realtime ' + s)); }
        });
      });
      hb = setInterval(() => {
        sendNow();
        const now = Date.now(); let gone = false;
        for (const k in seen) if (now - seen[k].t > TTL) { delete seen[k]; gone = true; }
        if (gone) fire();
      }, 2500);
      try { ch.send({ type: 'broadcast', event: 'hi', payload: { k: key } }); } catch (e) { /* ignore */ }
      return {
        channel: ch, key,
        peers() {
          const out = [], now = Date.now();
          for (const k in seen) if (now - seen[k].t <= TTL) out.push({ peer: k, isMe: false, presence: seen[k].s });
          out.push({ peer: key, isMe: true, presence: state });
          return out;
        },
        presence(p) {
          state = p;
          const w = 400 - (Date.now() - lastSend);
          if (w <= 0) sendNow(); else if (!tm) tm = setTimeout(() => { tm = null; sendNow(); }, w);
          fire();
          return Promise.resolve();
        },
        onPeers(f) { cb = f; },
        async leave() {
          closed = true; clearInterval(hb); if (tm) clearTimeout(tm);
          try { await ch.send({ type: 'broadcast', event: 'bye', payload: { k: key } }); } catch (e) { /* ignore */ }
          setTimeout(() => sb.removeChannel(ch), 300);
        }
      };
    }
  };

  // ตัวสลับให้โค้ดเดิมที่เรียก claude.use('room'|'db'|'assets') ใช้ของเรา
  window.claude = { use: async n => ({ room, db, assets }[n] || null) };

  // ---------- WebRTC: ส่งไฟล์ตรงระหว่างผู้เล่นในห้องเดียวกัน (สัญญาณผ่าน Supabase Realtime) ----------
  const ICE = CFG.ice || [{ urls: 'stun:stun.l.google.com:19302' }];
  const sigH = {};
  const sig = m => { if (typeof R !== 'undefined' && R && R.channel) R.channel.send({ type: 'broadcast', event: 'rtc', payload: m }); };
  const SZ = 16384;

  window.__rtcIn = m => {
    if (!m || m.to !== myId) return;
    if (m.t === 'req') servePeer(m);
    else if (sigH[m.rid]) sigH[m.rid](m);
  };

  async function servePeer(m) {
    const s = songs.find(x => fpOf(x) === m.fp);
    if (!s || !s.blob) return;
    const pc = new RTCPeerConnection({ iceServers: ICE });
    const dc = pc.createDataChannel('f', { ordered: true });
    dc.bufferedAmountLowThreshold = 1 << 20;
    pc.onicecandidate = ev => { if (ev.candidate) sig({ t: 'ice', to: m.from, from: myId, rid: m.rid, c: ev.candidate }); };
    sigH[m.rid] = async x => {
      try {
        if (x.t === 'answer') await pc.setRemoteDescription(x.sdp);
        else if (x.t === 'ice') await pc.addIceCandidate(x.c);
      } catch (e) { /* ignore */ }
    };
    const wait = () => new Promise(r => { const h = () => { dc.removeEventListener('bufferedamountlow', h); r(); }; dc.addEventListener('bufferedamountlow', h); });
    dc.onopen = async () => {
      try {
        dc.send(JSON.stringify({ meta: { name: s.name, tp: s.blob.type, size: s.blob.size, fp: m.fp } }));
        const ly = (lyrMap[m.fp] || {}).L; if (ly) dc.send(JSON.stringify({ ly }));
        if (covMap[m.fp]) dc.send(JSON.stringify({ cov: covMap[m.fp] }));
        if (skipMap[m.fp]) dc.send(JSON.stringify({ sk: skipMap[m.fp] }));
        let off = 0;
        while (off < s.blob.size) {
          if (dc.bufferedAmount > (4 << 20)) await wait();
          const buf = await s.blob.slice(off, off + SZ).arrayBuffer();
          if (dc.readyState !== 'open') return;
          dc.send(buf); off += SZ;
        }
        dc.send(JSON.stringify({ done: 1 }));
      } catch (e) { console.warn('[p2p] ส่งไม่สำเร็จ', e); }
      setTimeout(() => { try { pc.close(); } catch (e) { /* ignore */ } delete sigH[m.rid]; }, 60000);
    };
    const offer = await pc.createOffer();
    await pc.setLocalDescription(offer);
    sig({ t: 'offer', to: m.from, from: myId, rid: m.rid, sdp: pc.localDescription });
  }

  function p2pFetch(e, prog) {
    return new Promise((ok, no) => {
      const id = rid(), pc = new RTCPeerConnection({ iceServers: ICE });
      let meta = null, parts = [], got = 0, finished = false;
      const extra = {};
      const fail = msg => { if (finished) return; finished = true; clearTimeout(timer); try { pc.close(); } catch (x) { /* ignore */ } delete sigH[id]; no(new Error(msg)); };
      const timer = setTimeout(() => fail('timeout'), 25000);
      sigH[id] = async x => {
        try {
          if (x.t === 'offer') {
            await pc.setRemoteDescription(x.sdp);
            const a = await pc.createAnswer(); await pc.setLocalDescription(a);
            sig({ t: 'answer', to: x.from, from: myId, rid: id, sdp: pc.localDescription });
          } else if (x.t === 'ice') await pc.addIceCandidate(x.c);
        } catch (err) { /* ignore */ }
      };
      pc.onicecandidate = ev => { if (ev.candidate) sig({ t: 'ice', to: e.o, from: myId, rid: id, c: ev.candidate }); };
      pc.onconnectionstatechange = () => { if (!finished && ['failed', 'closed'].includes(pc.connectionState)) fail('conn'); };
      pc.ondatachannel = ev => {
        const dc = ev.channel; dc.binaryType = 'arraybuffer';
        dc.onmessage = msg => {
          clearTimeout(timer);
          if (typeof msg.data === 'string') {
            const j = JSON.parse(msg.data);
            if (j.meta) meta = j.meta;
            else if (j.ly) extra.ly = j.ly;
            else if (j.cov) extra.cov = j.cov;
            else if (j.sk) extra.sk = j.sk;
            else if (j.done) {
              finished = true; try { pc.close(); } catch (x) { /* ignore */ } delete sigH[id];
              const tp = (meta && meta.tp) || e.tp || '';
              const f = new File(parts, ((meta && meta.name) || e.name) + (tp.startsWith('video') ? '.mp4' : '.mp3'), { type: tp });
              f.fp0 = e.fp;
              if (extra.ly && !lyrMap[e.fp]) { lyrMap[e.fp] = { L: extra.ly, rough: false }; saveLyr(); }
              if (extra.cov && !covMap[e.fp]) { covMap[e.fp] = extra.cov; saveCov(); }
              if (extra.sk && !skipMap[e.fp]) { skipMap[e.fp] = extra.sk; try { localStorage.setItem('rg2skip', JSON.stringify(skipMap)); } catch (x) { /* ignore */ } }
              ok(f);
            }
          } else {
            parts.push(msg.data); got += msg.data.byteLength;
            if (prog && meta) prog(Math.round(got / 1024), Math.round(meta.size / 1024));
          }
        };
      };
      sig({ t: 'req', to: e.o, from: myId, fp: e.fp, rid: id });
    });
  }

  const ownerHere = e => { try { return peersList().some(p => !p.isMe && p.presence && p.presence.id === e.o); } catch (x) { return false; } };

  // ---------- ทับฟังก์ชันเดิมของเกมให้ใช้ P2P / Storage ----------
  const _gs = window.getShared;
  window.getShared = async function (e, prog) {
    if (e.p2p && e.o && ownerHere(e)) { try { return await p2pFetch(e, prog); } catch (err) { console.warn('[p2p] ใช้ไม่ได้ ลองทางสำรอง', err); } }
    if (e.au === 'p2p') throw new Error('nop2p');
    return _gs(e, prog);
  };

  const _ap = window.addPool;
  window.addPool = async function (fp) {
    if (trial) return _ap(fp);
    const c = cands().find(x => sf(x.fp) === fp && x.mine); if (!c) return;
    const s = c.mine, e = { fp: c.fp, name: s.name.slice(0, 40), dur: Math.round(s.dur || 0), o: myId, p2p: 1, au: 'p2p', tp: s.blob.type };
    const ly = lyrMap[c.fp];
    if (ly) { try { await db.doc('rm/' + code + '/l/' + myId + '_' + c.fp).set({ j: JSON.stringify(ly.L) }); e.ly = 1; } catch (x) { /* ignore */ } }
    pres({ pool: [...pr.pool.filter(x => x.fp !== c.fp), e].slice(0, 8) }); renderRoom();
    if (CFG.backupUpload !== false && s.blob.size < 45e6) {
      try {
        const u = await assets.upload(s.blob); e.au = u.url; e.path = u.path; e.tp = s.blob.type;
        pres({ pool: [...pr.pool.filter(x => x.fp !== c.fp), e].slice(0, 8) }); renderRoom();
      } catch (x) { console.warn('[backend] อัปโหลดสำรองไม่สำเร็จ', x); }
    }
  };

  const _cr = window.cleanRoom;
  window.cleanRoom = function () {
    try { for (const e of pr.pool) if (e.path) assets.remove(e.path).catch(() => {}); } catch (x) { /* ignore */ }
    return _cr();
  };

  const _fs = window.frShare;
  window.frShare = async function (fp) {
    const s = songs.find(x => fpOf(x) === fp);
    if (!s || !(await ensureCode())) return;
    if (s.blob.size > 45e6) return _fs(fp);
    if (P.shared.length >= 6 && !P.shared.some(x => x.fp === fp)) { frMsg = 'แชร์ได้สูงสุด 6 เพลง'; return renderFr(); }
    try {
      frMsg = 'กำลังอัปโหลด ' + s.name + '…'; renderFr();
      const u = await assets.upload(s.blob);
      const e = { fp, name: s.name.slice(0, 40), dur: Math.round(s.dur || 0), au: u.url, path: u.path, tp: s.blob.type }, ly = lyrMap[fp];
      if (ly) { try { await db.doc('fr/' + P.code + '/l/' + fp).set({ j: JSON.stringify(ly.L) }); e.ly = 1; } catch (x) { /* ignore */ } }
      P.shared = [...P.shared.filter(x => x.fp !== fp), e]; saveP(); await pubProf();
      frMsg = 'แชร์ ' + s.name + ' ให้เพื่อนแล้ว';
    } catch (x) { console.warn(x); frMsg = 'แชร์ไม่ได้ (ตรวจสอบการตั้งค่า Storage ใน Supabase)'; }
    renderFr();
  };

  const _fd = window.frDownload;
  window.frDownload = async function (c, fp) {
    const f = frCache[c], e = f && (f.songs || []).find(x => x.fp === fp);
    if (!e || !e.au) return _fd(c, fp);
    const k = c + fp; if (frDl[k] && frDl[k] !== 'fail') return;
    frDl[k] = '0'; frMsg = 'กำลังโหลด ' + e.name + '…'; renderFr();
    try {
      const r = await fetch(e.au); if (!r.ok) throw new Error('http ' + r.status);
      const b = await r.blob();
      const file = new File([b], e.name + ((e.tp || '').startsWith('video') ? '.mp4' : '.mp3'), { type: e.tp || b.type });
      file.fp0 = fp; await ingest(file, true);
      if (e.ly && !lyrMap[fp]) { try { const s = await db.doc('fr/' + c + '/l/' + fp).get(); if (s.exists) { lyrMap[fp] = { L: JSON.parse(s.data().j), rough: false }; saveLyr(); } } catch (x) { /* ignore */ } }
      frDl[k] = 'ok'; frMsg = 'โหลดเพลง ' + e.name + ' เข้าคลังของคุณแล้ว เล่นได้ที่แท็บ เพลง';
    } catch (x) { console.warn(x); frDl[k] = 'fail'; frMsg = 'โหลดไม่สำเร็จ ลองอีกครั้ง'; }
    renderApp();
  };

  const _fu = window.frUnshare;
  window.frUnshare = async function (fp) {
    const e = P.shared.find(x => x.fp === fp);
    if (e && e.path) { try { await assets.remove(e.path); } catch (x) { /* ignore */ } }
    return _fu(fp);
  };


  // ====================================================================
  //  ส่วนเสริมรุ่น 2: คำขอเป็นเพื่อน / แฟ้มโปรไฟล์ / กล่องจดหมายเรียลไทม์ /
  //  ฟังตัวอย่างเพลงในห้อง / เริ่มเกมพร้อมกัน
  // ====================================================================
  if (!P.pend) P.pend = [];
  if (!P.sent) P.sent = [];
  const el$ = id => document.getElementById(id);
  const css = document.createElement('style');
  css.textContent = '#frb{position:fixed;top:64px;right:12px;z-index:56;display:flex;flex-direction:column;gap:8px;max-width:min(92vw,360px)}#frb>div{background:var(--panel);border:1px solid var(--ac);border-radius:12px;padding:10px 12px;font-size:14px}#frb button{margin:6px 6px 0 0;padding:4px 12px;font-size:13px}#fprof{display:none;position:fixed;inset:0;z-index:50;background:rgba(8,6,16,.88);align-items:center;justify-content:center}#note{position:fixed;bottom:16px;left:50%;transform:translateX(-50%);z-index:70;background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:8px 14px;font-size:14px;display:none}';
  document.head.appendChild(css);
  const noteEl = document.createElement('div'); noteEl.id = 'note'; document.body.appendChild(noteEl);
  let noteT = null;
  const note = m => { noteEl.textContent = m; noteEl.style.display = 'block'; clearTimeout(noteT); noteT = setTimeout(() => { noteEl.style.display = 'none'; }, 4000); };
  const frbEl = document.createElement('div'); frbEl.id = 'frb'; document.body.appendChild(frbEl);
  const profEl = document.createElement('div'); profEl.id = 'fprof'; document.body.appendChild(profEl);
  const ago = ts => { if (!ts) return 'ไม่ทราบ'; const m = Math.floor((Date.now() - ts) / 60000); return m < 1 ? 'เมื่อสักครู่' : m < 60 ? m + ' นาทีที่แล้ว' : m < 1440 ? Math.floor(m / 60) + ' ชั่วโมงที่แล้ว' : Math.floor(m / 1440) + ' วันที่แล้ว'; };

  // ---------- กล่องจดหมายเรียลไทม์ (ส่งคำเชิญ/คำขอเป็นเพื่อนถึงกันทันที) ----------
  async function sendTo(c, payload) {
    try {
      const ch = sb.channel('u:' + c, { config: { broadcast: { ack: true } } });
      await new Promise((ok, no) => {
        const t = setTimeout(() => no(new Error('timeout')), 6000);
        ch.subscribe(s => { if (s === 'SUBSCRIBED') { clearTimeout(t); ok(); } else if (s === 'CHANNEL_ERROR' || s === 'TIMED_OUT') { clearTimeout(t); no(new Error(s)); } });
      });
      await ch.send({ type: 'broadcast', event: 'm', payload });
      sb.removeChannel(ch);
    } catch (e) { console.warn('[inbox] ส่งไม่สำเร็จ', e); }
  }
  let inboxOn = false;
  function initInbox() {
    if (inboxOn || !P.code) return;
    inboxOn = true;
    ensureAuth().then(() => { sb.channel('u:' + P.code).on('broadcast', { event: 'm' }, ({ payload }) => onInbox(payload)).subscribe(); });
  }
  setInterval(initInbox, 3000);

  function onInbox(m) {
    if (!m) return;
    if (m.t === 'room') showInv({ from: m.from, room: m.room, ts: m.ts });
    else if (m.t === 'fq') addPending(m.from, m.name);
    else if (m.t === 'fa') onAccepted(m.from, m.name);
  }

  function addPending(c, n) {
    if (!c || c === P.code || P.friends.includes(c) || P.pend.some(x => x.c === c)) return;
    if (P.sent.includes(c)) { acceptFrom(c, n); return; }       // ต่างฝ่ายต่างส่งหากัน → เป็นเพื่อนกันเลย
    P.pend.push({ c, n: n || c, ts: Date.now() }); saveP();
    note((n || c) + ' ขอเป็นเพื่อนกับคุณ'); paintFrb(); if (tab === 'friends') renderFr();
  }
  async function acceptFrom(c, n) {
    if (!P.friends.includes(c)) P.friends.push(c);
    P.pend = P.pend.filter(x => x.c !== c); P.sent = P.sent.filter(x => x !== c); saveP();
    try { await db.doc('inv/' + P.code + '/q_' + c).delete(); } catch (e) { /* ignore */ }
    try { await db.doc('inv/' + c + '/a_' + P.code).set({ ts: Date.now(), name: P.name }); } catch (e) { /* ignore */ }
    sendTo(c, { t: 'fa', from: P.code, name: P.name });
    note('เป็นเพื่อนกับ ' + (n || c) + ' แล้ว'); paintFrb(); refFr();
  }
  async function declineFrom(c) {
    P.pend = P.pend.filter(x => x.c !== c); saveP();
    try { await db.doc('inv/' + P.code + '/q_' + c).delete(); } catch (e) { /* ignore */ }
    paintFrb(); if (tab === 'friends') renderFr();
  }
  function onAccepted(c, n) {
    if (!P.sent.includes(c)) return;                             // รับเฉพาะคนที่เราส่งคำขอไป
    if (!P.friends.includes(c)) P.friends.push(c);
    P.sent = P.sent.filter(x => x !== c); saveP();
    db.doc('inv/' + P.code + '/a_' + c).delete().catch(() => {});
    note((n || c) + ' ยอมรับคำขอเป็นเพื่อนแล้ว'); refFr();
  }
  function paintFrb() {
    frbEl.innerHTML = P.pend.slice(0, 3).map(x => `<div><b>${esc(x.n)}</b>#${esc(x.c)} ขอเป็นเพื่อน<br><button class='on' data-fb='acc:${esc(x.c)}'>ยอมรับ</button><button data-fb='dec:${esc(x.c)}'>ปฏิเสธ</button></div>`).join('');
  }
  frbEl.onclick = e => {
    const d = e.target.dataset.fb; if (!d) return;
    const [a, c] = d.split(':'), p = P.pend.find(x => x.c === c);
    if (a === 'acc') acceptFrom(c, p && p.n); else declineFrom(c);
  };
  paintFrb();

  // สำรอง: ดึงจากฐานข้อมูลทุก 15 วินาที (กรณีผู้รับออฟไลน์ตอนที่ส่งมา)
  async function pollInbox() {
    if (!P.code || document.hidden) return;
    try {
      await ensureAuth();
      const { data, error } = await sb.from('kv').select('path,data').like('path', 'inv/' + P.code + '%');
      if (error || !data) return;
      for (const r of data) {
        const rest = r.path.slice(('inv/' + P.code).length);
        if (rest === '') { const d = r.data; if (d && d.ts > lastInv) { lastInv = d.ts; if (Date.now() - d.ts < 6e5) showInv(d); db.doc('inv/' + P.code).delete().catch(() => {}); } }
        else if (rest.startsWith('/q_')) addPending(rest.slice(3), r.data && r.data.name);
        else if (rest.startsWith('/a_')) onAccepted(rest.slice(3), r.data && r.data.name);
      }
    } catch (e) { /* ignore */ }
  }
  setInterval(pollInbox, 15000); setTimeout(pollInbox, 4000);

  // ---------- ส่งคำขอเป็นเพื่อน (ต้องรอให้อีกฝ่ายกดยอมรับ) ----------
  window.addFriend = async function (raw) {
    const c = String(raw || '').trim().split('#').pop().toUpperCase().replace(/[^A-Z0-9]/g, '');
    const done = () => { if (tab === 'room') { rmsg = frMsg; renderRoom(); } else renderFr(); };
    if (c.length < 4) { frMsg = 'ใส่รหัสเพื่อนก่อน'; return done(); }
    if (!P.code) { frMsg = 'ยังไม่มีรหัสของคุณ รอสักครู่แล้วลองใหม่'; return done(); }
    if (c === P.code) { frMsg = 'นั่นคือรหัสของคุณเอง'; return done(); }
    if (P.friends.includes(c)) { frMsg = 'เป็นเพื่อนกันอยู่แล้ว'; return done(); }
    const pend = P.pend.find(x => x.c === c);
    if (pend) { await acceptFrom(c, pend.n); frMsg = 'ยอมรับเป็นเพื่อนกับ ' + pend.n + ' แล้ว'; return done(); }
    try {
      const s = await db.doc('fr/' + c).get();
      if (!s.exists) { frMsg = 'ไม่พบรหัส ' + c; return done(); }
      frCache[c] = s.data();
      await db.doc('inv/' + c + '/q_' + P.code).set({ from: P.code, name: P.name, ts: Date.now() });
      if (!P.sent.includes(c)) P.sent.push(c); saveP();
      sendTo(c, { t: 'fq', from: P.code, name: P.name, ts: Date.now() });
      frMsg = 'ส่งคำขอเป็นเพื่อนถึง ' + (frCache[c].n || c) + ' แล้ว รอเขากดยอมรับ';
    } catch (e) { console.warn(e); frMsg = 'ส่งคำขอไม่ได้ ลองใหม่'; }
    done();
  };

  // ---------- คำเชิญเข้าห้อง (เรียลไทม์) ----------
  window.frInvite = async function (c) {
    if (!R || trial || !code) { frMsg = 'ต้องอยู่ในห้องจริงก่อนจึงเชิญได้ (สร้างห้องที่แท็บ ห้อง)'; return renderFr(); }
    const d = { t: 'room', from: P.name + '#' + P.code, room: code.toLowerCase(), ts: Date.now() };
    sendTo(c, d);
    try { await db.doc('inv/' + c).set({ from: d.from, room: d.room, ts: d.ts }); } catch (e) { /* ignore */ }
    frMsg = 'ส่งคำเชิญแล้ว'; renderFr();
  };

  // ---------- แฟ้มโปรไฟล์ที่ละเอียดขึ้น ----------
  const _pp = window.pubProf;
  window.pubProf = async function () {
    if (!gS('fpub', true)) return;
    if (!(await ensureCode())) return;
    const L = lvl();
    const rc = (P.recent || []).slice(0, 5).map(r => ({ n: String(r.n).slice(0, 30), d: r.d, k: r.k, s: r.s, a: +(+r.a).toFixed(1), g: r.g }));
    try {
      await db.doc('fr/' + P.code).set({ fid: P.fid, n: P.name, av: avIdx(), lv: L.l, lp: Math.round(L.p * 100), pl: P.plays, tt: P.total, bc: P.best, ac: P.plays ? +(P.sacc / P.plays).toFixed(2) : 0, rc, songs: P.shared.slice(0, 6), ts: Date.now() });
    } catch (e) { console.warn('[backend] อัปเดตโปรไฟล์ไม่ได้', e); }
    if (tab === 'friends') renderFr();
  };

  let profC = null;
  function bigAv(f) { return AVS[f.av] ? `<div class='av' style='width:84px;height:84px;background-image:url("${AVS[f.av]}")'></div>` : `<div class='av' style='width:84px;height:84px;font-size:34px'>${esc(f.n || '?').slice(0, 1)}</div>`; }
  function renderProfile() {
    if (!profC) { profEl.style.display = 'none'; profEl.innerHTML = ''; return; }
    const c = profC, f = frCache[c] || {}, ss = f.songs || [], rc = f.rc || [];
    const songsH = ss.length ? ss.map(e => { const have = songs.some(s => fpOf(s) === e.fp), dl = frDl[c + e.fp], busy = dl && dl !== 'fail' && dl !== 'ok'; return `<div class='st' style='margin:4px 0'>♪ ${esc(e.name)} · ${fmt(e.dur || 0)} <button class='x' data-fo='dl:${c}:${e.fp}' ${have || busy ? 'disabled' : ''}>${have ? 'มีในคลังแล้ว' : busy ? 'กำลังโหลด ' + dl : 'โหลดเพลงจากเพื่อน'}</button></div>`; }).join('') : `<div class='st'>เพื่อนยังไม่ได้แชร์เพลง</div>`;
    const rcH = rc.length ? `<table class='ht'><tr><th>เพลง</th><th>โหมด</th><th>คะแนน</th><th>แม่นยำ</th><th>เกรด</th></tr>` + rc.map(r => `<tr><td>${esc(r.n)}</td><td>${DIFF[r.d] ? DIFF[r.d].n : r.d} ${r.k} ปุ่ม</td><td>${String(r.s).padStart(7, '0')}</td><td>${r.a}%</td><td>${r.g}</td></tr>`).join('') + `</table>` : `<div class='st'>ยังไม่มีประวัติการเล่น</div>`;
    profEl.style.display = 'flex';
    profEl.innerHTML = `<div class='wbox' style='text-align:left;max-height:92vh;overflow:auto;width:min(94vw,520px)'><div style='display:flex;gap:14px;align-items:center'>${bigAv(f)}<div><h2 style='margin:0;font-size:22px'>${esc(f.n || c)}</h2><div class='st'>#${esc(c)} · ใช้งานล่าสุด ${ago(f.ts)}</div><div class='bar' style='width:170px;margin:6px 0'><i style='width:${f.lp || 0}%'></i></div><div class='st'>เลเวล ${f.lv || 1}</div></div></div><div class='tiles' style='margin-top:12px'><div class='tile'><small>เล่นไปแล้ว</small><b>${f.pl || 0} ครั้ง</b></div><div class='tile'><small>คะแนนรวม</small><b>${(f.tt || 0).toLocaleString()}</b></div><div class='tile'><small>คอมโบสูงสุด</small><b>${f.bc || 0}</b></div><div class='tile'><small>แม่นยำเฉลี่ย</small><b>${f.ac || 0}%</b></div></div><h2 style='margin-top:6px'>เล่นล่าสุด</h2>${rcH}<h2 style='margin-top:12px'>เพลงที่เพื่อนแชร์</h2>${songsH}<div class='st'>${esc(frMsg)}</div><div class='seg' style='margin-top:10px'><button data-fo='inv:${c}'>เชิญเข้าห้อง</button><button data-fo='del:${c}'>ลบเพื่อน</button><button data-fo='x'>ปิด</button></div></div>`;
  }
  async function openProfile(c) {
    profC = c; renderProfile();
    try { const s = await db.doc('fr/' + c).get(); if (s.exists) { frCache[c] = s.data(); renderProfile(); } } catch (e) { /* ignore */ }
  }
  profEl.onclick = async e => {
    const b = e.target.closest('[data-fo]');
    if (!b) { if (e.target === profEl) { profC = null; renderProfile(); } return; }
    const [a, c, fp] = b.dataset.fo.split(':');
    if (a === 'x') { profC = null; renderProfile(); }
    else if (a === 'inv') { await window.frInvite(c); renderProfile(); }
    else if (a === 'del') { P.friends = P.friends.filter(x => x !== c); saveP(); profC = null; renderProfile(); renderFr(); }
    else if (a === 'dl') { window.frDownload(c, fp); }
  };

  // ---------- หน้าเพื่อน (เขียนใหม่) ----------
  window.renderFr = function () {
    const el = el$('frc'); if (!el) return;
    if (Date.now() - frLast > 30000) { frLast = Date.now(); refFr(); }
    const id = P.code ? esc(P.name) + '#' + P.code : 'กำลังสร้างรหัส… (ต้องเชื่อม Supabase ได้ก่อน)';
    const pendH = P.pend.length ? P.pend.map(x => `<div class='sg' style='cursor:default'><div class='m'><b>${esc(x.n)}#${esc(x.c)}</b><small>ขอเป็นเพื่อนกับคุณ</small></div><button class='x' data-fr='acc:${esc(x.c)}'>ยอมรับ</button><button class='x' data-fr='dec:${esc(x.c)}'>ปฏิเสธ</button></div>`).join('') : `<div class='st'>ไม่มีคำขอที่รอตอบรับ</div>`;
    const sentH = P.sent.length ? P.sent.map(c => `<div class='st'>⏳ ${esc((frCache[c] && frCache[c].n) || c)}#${esc(c)} <button class='x' data-fr='can:${esc(c)}'>ยกเลิก</button></div>`).join('') : '';
    const fl = P.friends.length ? P.friends.map(c => { const f = frCache[c]; return `<div class='sg' data-fo='open:${c}' style='cursor:pointer'>${f ? frAv(f) : `<div class='av' style='width:46px;height:46px'>?</div>`}<div class='m'><b>${f ? esc(f.n || '?') : ''}#${c}</b><small>${f ? `เลเวล ${f.lv || 1} · เล่น ${f.pl || 0} ครั้ง · คอมโบสูงสุด ${f.bc || 0}` : 'กำลังโหลดโปรไฟล์…'}</small></div><button class='x' data-fr='inv:${c}'>เชิญเข้าห้อง</button></div>`; }).join('') : `<div class='st'>ยังไม่มีเพื่อน ใส่รหัสด้านบนเพื่อส่งคำขอ</div>`;
    const mine = songs.filter(s => s.blob).map(s => { const fp = fpOf(s), sh = P.shared.some(x => x.fp === fp); return `<div class='st' style='margin:4px 0'>♪ ${esc(s.name)} <button class='x' data-fr='${sh ? 'un' : 'sh'}:${fp}'>${sh ? 'ยกเลิกแชร์' : 'แชร์ให้เพื่อนโหลด'}</button></div>`; }).join('') || `<div class='st'>ยังไม่มีเพลงในคลัง</div>`;
    el.innerHTML = `<h2>เพื่อน</h2><div class='st'>รหัสเพื่อนของคุณ (ส่งให้เพื่อนใส่เพื่อขอเป็นเพื่อนกับคุณ)</div><div class='icode' style='font-size:26px;letter-spacing:3px'>${id}</div><div class='seg'><button data-fr='copy'>คัดลอกรหัส</button><button data-fr='pub' class='${gS('fpub', true) ? 'on' : ''}'>แชร์โปรไฟล์ให้เพื่อนเห็น: ${gS('fpub', true) ? 'เปิด' : 'ปิด'}</button></div><div class='st'>${esc(frMsg)}</div><div class='st' style='margin-top:12px'>ส่งคำขอเป็นเพื่อน (ใส่ ชื่อ#รหัส หรือรหัสอย่างเดียว)</div><div style='display:flex;gap:8px'><input id='fan' placeholder='เช่น ชื่อ#AB3K9' aria-label='รหัสเพื่อน' style='flex:1;font:inherit;padding:8px 10px;border-radius:10px;border:1px solid var(--line);background:var(--btn);color:var(--tx)'><button data-fr='add'>ส่งคำขอ</button></div>${sentH}<h2 style='margin-top:14px'>คำขอเป็นเพื่อนที่รอคุณตอบ</h2>${pendH}<h2 style='margin-top:14px'>รายชื่อเพื่อน (กดเพื่อดูแฟ้มข้อมูล)</h2>${fl}<h2 style='margin-top:14px'>เพลงของฉันที่แชร์ให้เพื่อน</h2>${mine}<div class='st' style='margin-top:8px'>โปรไฟล์และเพลงที่แชร์ เห็นได้จากทุกคนที่เปิดหน้านี้และรู้รหัสของคุณ</div>`;
    if (profC) renderProfile();
  };
  el$('frc').onclick = async e => {
    const b = e.target.closest('[data-fr]');
    if (b) {
      const [a, x, y] = b.dataset.fr.split(':');
      if (a === 'copy') { try { await navigator.clipboard.writeText(P.name + '#' + P.code); frMsg = 'คัดลอกรหัสแล้ว'; } catch (z) { frMsg = 'กดค้างที่รหัสเพื่อคัดลอก'; } renderFr(); }
      else if (a === 'pub') { S.fpub = !gS('fpub', true); save(); if (S.fpub) pubProf(); renderFr(); }
      else if (a === 'add') addFriend(el$('fan').value);
      else if (a === 'acc') acceptFrom(x, (P.pend.find(p => p.c === x) || {}).n);
      else if (a === 'dec') declineFrom(x);
      else if (a === 'can') { P.sent = P.sent.filter(c => c !== x); saveP(); db.doc('inv/' + x + '/q_' + P.code).delete().catch(() => {}); renderFr(); }
      else if (a === 'inv') window.frInvite(x);
      else if (a === 'sh') frShare(x);
      else if (a === 'un') frUnshare(x);
      return;
    }
    const r = e.target.closest('[data-fo]');
    if (r) openProfile(r.dataset.fo.split(':')[1]);
  };

  // ---------- ฟังตัวอย่างเพลงในห้อง ----------
  let rpv = null, rpvFp = null;
  const paintPv = () => document.querySelectorAll('#room [data-rp]').forEach(b => { if (!b.disabled) b.textContent = (rpvFp && sf(rpvFp) === b.dataset.rp) ? '■' : '▶'; });
  function rpvStop() { if (rpv) { try { rpv.pause(); } catch (e) { /* ignore */ } if (rpv._u) URL.revokeObjectURL(rpv._u); } rpv = null; rpvFp = null; paintPv(); }
  function rpvToggle(v) {
    if (rpvFp && sf(rpvFp) === v) { rpvStop(); return; }
    rpvStop();
    const s = songs.find(x => sf(fpOf(x)) === v); if (!s || !s.blob) return;
    const a = new Audio(); a._u = URL.createObjectURL(s.blob); a.src = a._u; a.volume = S.vol;
    a.onloadedmetadata = () => { const d = a.duration || s.dur || 0; a.currentTime = d > 20 ? d * .3 : 0; a.play().catch(() => {}); };
    a.onended = rpvStop; rpv = a; rpvFp = fpOf(s);
    setTimeout(() => { if (rpv === a) rpvStop(); }, 30000);
    paintPv();
  }
  el$('room').addEventListener('click', e => { const b = e.target.closest('[data-rp]'); if (b) { e.stopImmediatePropagation(); e.stopPropagation(); rpvToggle(b.dataset.rp); } }, true);
  document.addEventListener('click', e => { if (e.target.dataset && (e.target.dataset.go || e.target.dataset.act === 'leave')) rpvStop(); });
  const _rr = window.renderRoom;
  window.renderRoom = function () {
    _rr();
    document.querySelectorAll('#room [data-v]').forEach(row => {
      if (row.querySelector('[data-rp]')) return;
      const v = row.dataset.v, s = songs.find(x => sf(fpOf(x)) === v), has = !!(s && s.blob);
      const b = document.createElement('button'); b.className = 'x'; b.dataset.rp = v; b.disabled = !has;
      b.textContent = has ? ((rpvFp && sf(rpvFp) === v) ? '■' : '▶') : (v === 'demo' ? '–' : '⏳');
      b.title = has ? 'ฟังตัวอย่างก่อนโหวต' : (v === 'demo' ? 'เพลงเดโมไม่มีตัวอย่าง' : 'กำลังโหลดไฟล์เพลงนี้ ฟังได้เมื่อโหลดเสร็จ');
      row.appendChild(b);
    });
  };
  for (const fn of ['start', 'openPick']) { const o = window[fn]; window[fn] = function () { rpvStop(); return o.apply(this, arguments); }; }

  // ---------- เริ่มเกมพร้อมกัน (ทุกคนเตรียมเพลง+โน้ตให้เสร็จก่อน แล้วหัวห้องสั่งเริ่ม) ----------
  const _mc = window.makeChart, mcCache = new Map();
  window.makeChart = function (b, diff, n) {
    const k = [cur.id, diff, n, S.nm, JSON.stringify(skipMap[fpOf(cur)] || null)].join('|');
    if (mcCache.has(k)) return mcCache.get(k).map(o => ({ ...o }));
    const r = _mc(b, diff, n);
    mcCache.set(k, r.map(o => ({ ...o })));
    if (mcCache.size > 6) mcCache.delete(mcCache.keys().next().value);
    return r;
  };
  let mpPending = null;
  const ovl = html => { const o = el$('pickov'); if (!o) return; if (!html) { o.style.display = 'none'; o.innerHTML = ''; return; } o.style.display = 'flex'; o.innerHTML = `<div class='wbox'>${html}</div>`; };
  function beginMP() { if (!mpPending) return; mpPending = null; ovl(''); window.start(); }
  window.startMP = async function (pl, alt) {
    let s = alt || (pl.fp === 'demo' ? DEMO : songs.find(x => fpOf(x) === pl.fp));
    if (!s) {
      const e = allPool().find(x => x.fp === pl.fp);
      if (e && (e.au || e.dk)) { ovl(`<h2>กำลังโหลดเพลงจากเพื่อน…</h2>`); try { s = await ingest(await window.getShared(e), false); } catch (x) { /* ignore */ } }
    }
    if (!s) { ovl(''); rmsg = 'คุณไม่มีไฟล์เพลง "' + pl.name + '" จึงเล่นรอบนี้ไม่ได้'; renderRoom(); pres({ sk: pl.seq }); return; }
    cur = s; S.diff = DIFF[pl.d] ? pl.d : 'normal'; S.keys = [2, 3, 4].includes(pl.k) ? pl.k : 3;
    pres({ f: null, s: 0, c: 0, a: 100, ld: null });
    ovl(`<h2>กำลังเตรียมเพลงและโน้ต…</h2><div class='st'>${esc(pl.name)}</div>`);
    try { await loadCur(); window.makeChart(buf || demo(), S.diff, S.keys); }
    catch (e) { ovl(''); rmsg = 'เล่นเพลงนี้ไม่ได้'; renderRoom(); pres({ sk: pl.seq }); return; }
    mpPending = { pl }; pres({ ld: pl.seq });
    if (pr.h) {
      const t0 = Date.now();
      while (Date.now() - t0 < 12000 && mpPending) {
        const ps = peersList().filter(p => !p.isMe && p.presence.sk !== pl.seq && !String(p.presence.id || '').startsWith('bot'));
        const ready = ps.filter(p => p.presence.ld === pl.seq).length;
        ovl(`<h2>รอเพื่อนเตรียมเพลง… ${ready}/${ps.length}</h2><div class='st'>${esc(pl.name)}</div>`);
        if (ps.every(p => p.presence.ld === pl.seq)) break;
        await new Promise(r => setTimeout(r, 250));
      }
      pres({ play: { ...pr.play, st: pl.seq } }); beginMP();
    } else {
      ovl(`<h2>เตรียมพร้อมแล้ว รอหัวห้องเริ่ม…</h2><div class='st'>${esc(pl.name)}</div>`);
      setTimeout(() => { if (mpPending && mpPending.pl.seq === pl.seq) beginMP(); }, 25000);
      checkSt();
    }
  };
  function checkSt() {
    if (!mpPending) return;
    const hp = peersList().find(p => p.presence.h);
    if (hp && hp.presence.play && hp.presence.play.st === mpPending.pl.seq) beginMP();
  }
  const _onP = window.onP;
  window.onP = function () { _onP(); checkSt(); };
  document.addEventListener('click', e => { if (e.target.dataset && e.target.dataset.pq) pres({ sk: skipSeq }); });


  // ====================================================================
  //  บัญชีผู้ใช้ (อีเมล/รหัสผ่าน หรือ Google) + ซิงก์ข้อมูลและเพลงข้ามอุปกรณ์
  // ====================================================================
  const acct = { user: null, msg: '', confirm: false };
  const isPerm = u => !!u && !u.is_anonymous;
  const KEYS = { S: 'rg2', P: 'rg2prof', alb: 'rg2alb', lyr: 'rg2lyr', skip: 'rg2skip', cov: 'rg2cov', hs: 'rg2scores' };
  const setMsg = m => { acct.msg = m; const x = el$('acm'); if (x) x.textContent = m; };

  el$('tabs').insertAdjacentHTML('beforeend', '<button data-go="account">บัญชี</button>');
  const accCard = document.createElement('div');
  accCard.className = 'card'; accCard.id = 'acc'; accCard.dataset.tab = 'account'; accCard.style.display = 'none';
  el$('menu').appendChild(accCard);

  async function curUser() { await ensureAuth(); const { data } = await sb.auth.getUser(); return data && data.user; }
  async function refreshUser() { try { const { data } = await sb.auth.getUser(); acct.user = (data && data.user) || null; } catch (e) { acct.user = null; } renderAcc(); }

  function renderAcc() {
    const el = el$('acc'); if (!el) return;
    const u = acct.user, perm = isPerm(u);
    const prov = u && u.app_metadata && u.app_metadata.provider;
    const who = perm ? `ล็อกอินแล้ว: <b>${esc(u.email || prov || 'บัญชี')}</b>` : 'ยังไม่ได้ล็อกอิน (ข้อมูลและเพลงอยู่ในเบราว์เซอร์เครื่องนี้เท่านั้น)';
    const inputs = `<div style='display:grid;gap:8px;margin:8px 0'><input id='acem' type='email' class='srch' placeholder='อีเมล' autocomplete='email'><input id='acpw' type='password' class='srch' placeholder='รหัสผ่าน (อย่างน้อย 6 ตัว)' autocomplete='current-password'></div>`;
    el.innerHTML = `<h2>บัญชี</h2><div class='st'>${who}</div>` + (perm ? `
      <div class='st' style='margin-top:10px'>ซิงก์โปรไฟล์ การตั้งค่า คะแนน อัลบั้ม เนื้อเพลง และไฟล์เพลงในคลัง ไปใช้บนอุปกรณ์อื่นได้</div>
      <div class='seg' style='margin-top:8px'><button data-ac='up' class='on'>อัปโหลดข้อมูลและเพลงในเครื่องขึ้นบัญชี</button><button data-ac='down'>${acct.confirm ? 'กดอีกครั้งเพื่อยืนยัน' : 'ดึงข้อมูลและเพลงจากบัญชีมาเครื่องนี้'}</button></div>
      <div class='seg' style='margin-top:8px'><button data-ac='autosync' class='${gS('autosync', true) ? 'on' : ''}'>ซิงก์ข้อมูลอัตโนมัติ (ไม่รวมไฟล์เพลง): ${gS('autosync', true) ? 'เปิด' : 'ปิด'}</button><button data-ac='out'>ออกจากระบบ</button></div>
      <div class='st'>ไฟล์เพลงซิงก์ได้ไฟล์ละไม่เกิน 45 MB เพลงที่ใหญ่กว่านั้นจะถูกข้าม การอัปโหลดเพลงทำเฉพาะตอนกดปุ่ม</div>` : `
      <div class='st' style='margin-top:10px'><b>เคยเล่นบนเครื่องนี้แล้ว</b> → ใส่อีเมล+รหัสผ่านแล้วกด "สมัคร / เชื่อมบัญชีนี้" ข้อมูลเดิมและรหัสเพื่อนจะไม่หาย<br><b>เล่นบนอุปกรณ์ใหม่ หรือมีบัญชีอยู่แล้ว</b> → กด "เข้าสู่ระบบ" แล้วเลือก "ดึงข้อมูล"</div>${inputs}
      <div class='seg'><button data-ac='link' class='on'>สมัคร / เชื่อมบัญชีนี้</button><button data-ac='login'>เข้าสู่ระบบ</button></div>
      <div class='seg' style='margin-top:8px'><button data-ac='glink'>เชื่อมบัญชีนี้ด้วย Google</button><button data-ac='glogin'>เข้าสู่ระบบด้วย Google</button></div>`) + `<div class='st' id='acm'>${esc(acct.msg)}</div>`;
  }

  async function fixCodeOwner(u) {
    if (!P.code) return;
    try {
      const { data } = await sb.from('kv').select('owner').eq('path', 'fr/' + P.code).maybeSingle();
      if (data && data.owner && data.owner !== u.id) { P.code = null; P.fid = null; saveP(); await ensureCode(); await pubProf(); setMsg('รหัสเพื่อนเดิมเป็นของบัญชีอื่น จึงสร้างรหัสใหม่ให้ (เพื่อนต้องเพิ่มคุณใหม่)'); }
    } catch (e) { /* ignore */ }
  }
  const snapObj = () => ({ v: 1, P: JSON.parse(JSON.stringify(P)), S: JSON.parse(JSON.stringify(S)), albums, lyrMap, skipMap, covMap, hs });
  async function upSnapshot(u) {
    const { error } = await sb.from('user_data').upsert({ uid: u.id, data: snapObj(), updated_at: new Date().toISOString() });
    if (error) throw error;
  }
  async function upSongs(u) {
    const { data: ex } = await sb.from('user_songs').select('fp,size').eq('uid', u.id);
    const have = {}; (ex || []).forEach(r => { have[r.fp] = r.size; });
    const list = songs.filter(s => s.blob), rows = [], skipped = []; let n = 0;
    for (const s of list) {
      const fp = fpOf(s); n++;
      if (s.blob.size > 45e6) { skipped.push(s.name); continue; }
      const t = s.blob.type || '', ext = t.includes('video') ? 'mp4' : t.includes('wav') ? 'wav' : 'mp3', path = u.id + '/' + fp + '.' + ext;
      if (have[fp] !== s.blob.size) {
        setMsg('กำลังอัปโหลดเพลง ' + n + '/' + list.length + ': ' + s.name);
        const { error } = await sb.storage.from('library').upload(path, s.blob, { upsert: true, contentType: t || 'application/octet-stream' });
        if (error) throw error;
      }
      rows.push({ uid: u.id, fp, name: s.name, dur: s.dur || 0, size: s.blob.size, tp: t, path, video: !!s.video, added: s.added || Date.now() });
    }
    if (rows.length) { const { error } = await sb.from('user_songs').upsert(rows); if (error) throw error; }
    return { total: list.length, skipped };
  }
  async function uploadAll() {
    const u = await curUser(); if (!isPerm(u)) return setMsg('ต้องล็อกอินก่อน');
    try {
      setMsg('กำลังตรวจรหัสเพื่อน…'); await fixCodeOwner(u);
      setMsg('กำลังอัปโหลดข้อมูล…'); await upSnapshot(u);
      const r = await upSongs(u); await upSnapshot(u);
      setMsg('อัปโหลดเสร็จ: เพลง ' + (r.total - r.skipped.length) + '/' + r.total + (r.skipped.length ? ' (ข้าม ' + r.skipped.length + ' เพลงที่ไฟล์ใหญ่เกิน 45 MB)' : ''));
    } catch (e) { console.warn(e); setMsg('อัปโหลดไม่สำเร็จ: ' + (e.message || e) + ' (ตรวจว่ารัน supabase-accounts.sql แล้ว)'); }
  }
  async function downloadAll() {
    const u = await curUser(); if (!isPerm(u)) return setMsg('ต้องล็อกอินก่อน');
    try {
      setMsg('กำลังดึงข้อมูลจากบัญชี…');
      const { data: row } = await sb.from('user_data').select('data').eq('uid', u.id).maybeSingle();
      const { data: sl } = await sb.from('user_songs').select('*').eq('uid', u.id);
      if (!row && !(sl && sl.length)) return setMsg('บัญชีนี้ยังไม่มีข้อมูล ให้กด "อัปโหลด" จากเครื่องที่มีข้อมูลก่อน');
      if (row && row.data) {
        const d = row.data, w = (k, v) => { try { localStorage.setItem(k, JSON.stringify(v)); } catch (e) { /* ignore */ } };
        if (d.P) w(KEYS.P, d.P); if (d.S) w(KEYS.S, d.S); if (d.albums) w(KEYS.alb, d.albums); if (d.lyrMap) w(KEYS.lyr, d.lyrMap);
        if (d.skipMap) w(KEYS.skip, d.skipMap); if (d.covMap) w(KEYS.cov, d.covMap); if (d.hs) w(KEYS.hs, d.hs);
      }
      let n = 0, got = 0; const mine = new Set(songs.map(s => fpOf(s)));
      for (const r of (sl || [])) {
        n++; if (mine.has(r.fp)) continue;
        setMsg('กำลังดาวน์โหลดเพลง ' + n + '/' + sl.length + ': ' + r.name);
        const { data: blob, error } = await sb.storage.from('library').download(r.path);
        if (error || !blob) continue;
        const f = new File([blob], r.name + (r.tp && r.tp.includes('video') ? '.mp4' : r.tp && r.tp.includes('wav') ? '.wav' : '.mp3'), { type: r.tp || blob.type });
        f.fp0 = r.fp; await ingest(f, true); got++;
      }
      setMsg('เสร็จแล้ว ดึงเพลงใหม่ ' + got + ' เพลง กำลังรีเฟรชหน้า…'); setTimeout(() => location.reload(), 1200);
    } catch (e) { console.warn(e); setMsg('ดึงข้อมูลไม่สำเร็จ: ' + (e.message || e)); }
  }

  accCard.onclick = async e => {
    const a = e.target.dataset.ac; if (!a) return;
    const email = ((el$('acem') || {}).value || '').trim(), pw = (el$('acpw') || {}).value || '', redirect = location.href.split('#')[0].split('?')[0];
    try {
      if (a === 'link') {
        if (!email || pw.length < 6) return setMsg('ใส่อีเมลและรหัสผ่านอย่างน้อย 6 ตัว');
        const u = await curUser();
        const r = u && u.is_anonymous ? await sb.auth.updateUser({ email, password: pw }) : await sb.auth.signUp({ email, password: pw, options: { emailRedirectTo: redirect } });
        if (r.error) throw r.error;
        setMsg('ส่งอีเมลยืนยันไปที่ ' + email + ' แล้ว กดลิงก์ในอีเมล (ถ้าโปรเจกต์ปิดการยืนยันอีเมลไว้จะเชื่อมสำเร็จทันที) แล้วกลับมากด "อัปโหลด"');
        refreshUser();
      } else if (a === 'login') {
        if (!email || !pw) return setMsg('ใส่อีเมลและรหัสผ่าน');
        const r = await sb.auth.signInWithPassword({ email, password: pw });
        if (r.error) throw r.error;
        await refreshUser(); setMsg('เข้าสู่ระบบแล้ว กด "ดึงข้อมูลและเพลงจากบัญชี" เพื่อใช้ข้อมูลเดิมในเครื่องนี้');
      } else if (a === 'glink') {
        const u = await curUser();
        const r = u && u.is_anonymous ? await sb.auth.linkIdentity({ provider: 'google', options: { redirectTo: redirect } }) : await sb.auth.signInWithOAuth({ provider: 'google', options: { redirectTo: redirect } });
        if (r.error) throw r.error;
      } else if (a === 'glogin') {
        const r = await sb.auth.signInWithOAuth({ provider: 'google', options: { redirectTo: redirect } });
        if (r.error) throw r.error;
      } else if (a === 'out') {
        await sb.auth.signOut(); authP = null; acct.user = null; renderAcc(); setMsg('ออกจากระบบแล้ว ข้อมูลเดิมยังอยู่ในเครื่องนี้');
      } else if (a === 'up') { await uploadAll(); }
      else if (a === 'down') {
        if (!acct.confirm) { acct.confirm = true; renderAcc(); setMsg('ข้อมูลและเพลงในเครื่องนี้จะถูกแทนที่/รวมกับของบัญชี กดปุ่มเดิมอีกครั้งเพื่อยืนยัน'); setTimeout(() => { acct.confirm = false; renderAcc(); }, 8000); return; }
        acct.confirm = false; renderAcc(); await downloadAll();
      } else if (a === 'autosync') { S.autosync = !gS('autosync', true); save(); renderAcc(); }
    } catch (err) { console.warn(err); setMsg('ผิดพลาด: ' + (err.message || err)); }
  };
  sb.auth.onAuthStateChange(() => { refreshUser(); });
  ensureAuth().then(refreshUser);
  setInterval(async () => {
    try {
      if (!gS('autosync', true)) return;
      const { data } = await sb.auth.getSession(); const us = data && data.session && data.session.user;
      if (us && !us.is_anonymous) await upSnapshot(us);
    } catch (e) { /* ignore */ }
  }, 180000);
  renderAcc();

  console.info('[backend] เชื่อม Supabase แล้ว:', CFG.url);
})();
