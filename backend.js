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

  // ---------- ห้อง (Supabase Realtime Presence + Broadcast) ----------
  const room = {
    async join(name) {
      await ensureAuth();
      const key = rid();
      let cb = null, state = {};
      const ch = sb.channel('room:' + name, { config: { presence: { key }, broadcast: { self: false } } });
      ch.on('presence', { event: 'sync' }, () => { if (cb) cb(); });
      ch.on('broadcast', { event: 'rtc' }, ({ payload }) => { if (window.__rtcIn) window.__rtcIn(payload); });
      await new Promise((ok, no) => {
        const t = setTimeout(() => no(new Error('timeout')), 12000);
        ch.subscribe(s => {
          if (s === 'SUBSCRIBED') { clearTimeout(t); ok(); }
          else if (s === 'CHANNEL_ERROR' || s === 'TIMED_OUT') { clearTimeout(t); no(new Error('realtime ' + s)); }
        });
      });
      let last = 0, tm = null;
      const push = async () => { tm = null; last = Date.now(); try { await ch.track(JSON.parse(JSON.stringify(state))); } catch (e) { /* ignore */ } };
      return {
        channel: ch, key,
        peers() {
          const out = [], ps = ch.presenceState();
          for (const k in ps) { if (k === key) continue; const a = ps[k]; if (a && a.length) out.push({ peer: k, isMe: false, presence: a[a.length - 1] }); }
          out.push({ peer: key, isMe: true, presence: state });
          return out;
        },
        presence(p) { state = p; const wait = 250 - (Date.now() - last); if (wait <= 0) return push(); if (!tm) tm = setTimeout(push, wait); return Promise.resolve(); },
        onPeers(f) { cb = f; },
        leave() { if (tm) clearTimeout(tm); return sb.removeChannel(ch); }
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

  console.info('[backend] เชื่อม Supabase แล้ว:', CFG.url);
})();
