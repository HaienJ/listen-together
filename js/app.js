import { $, sleep, uid, fmtTime, humanSize, escapeHtml, fileId, probeDuration } from './util.js';
import { Peer } from './peer.js';
import { MqttLink } from './signaling.js';
import * as store from './store.js';
import { sampleOffset, pickOffset, targetPos, decideHost } from './sync-core.js';
import { sendFile, parseFrame } from './transfer.js';

/* ------------------------------------------------------------------ 状态 */
const S = {
  id: uid(),
  room: '',
  pin: '',
  mqtt: null,
  peer: null,
  isHost: false,
  peerId: '',
  stopped: true,

  tracks: new Map(),      // 本地曲库 hash -> track
  peerTracks: new Map(),  // 对方曲库 hash -> {hash,name,size,duration}

  audio: null,
  currentHash: '',
  objectUrl: '',
  authState: null,        // {hash,pos,t0,playing,startAt,rate}
  pendingState: null,     // 还没拿到时钟偏移时先存着
  samples: [],
  offset: 0,              // 对方时钟 − 我的时钟
  userOffset: 0,
  lastDiff: 0,
  seeking: false,

  incoming: null,
  sending: null,

  chat: [],
  chatIds: new Set(),
  reconnect: 0,
  lastHelloAt: 0,
  pingTimer: null,
  pathInfo: { pair: 'unknown', local: '—', remote: '—' },
  applying: false,
  errHistory: [],
  realigns: 0,
  lastSeekAt: 0,
  call: { on: false, muted: false, stream: null, sender: null },
  anchorTimer: null,
  lastAnchorAt: 0,
  correct: false,   // 自动校正默认关闭：优先保证声音顺。需要时在诊断面板里点开
  mobile: false,    // 手机/平板上永远不自动跳转，只做轻微变速（iOS 跳转会让声音卡）
  stalls: 0,        // 音频被系统打断的次数
  mediaRate: 1,     // 音频时钟相对真实时间的速度，1.00 正常
  lastCt: 0,
  lastTickAt: 0,
};

/* ------------------------------------------------------------------ 启动 */
const VERSION = 'v0.3.0';
boot();

async function boot() {
  S.audio = $('#audio');
  S.audio.preload = 'auto';
  $('#tapGate').hidden = true; // 双保险：默认不显示
  document.title = `一起听 ${VERSION}`;

  const ua = navigator.userAgent || '';
  S.mobile = /iPad|iPhone|iPod|Android/i.test(ua) || (navigator.platform === 'MacIntel' && navigator.maxTouchPoints > 1);

  restorePrefs();
  bindUI();

  try {
    const tracks = await store.allTracks();
    for (const t of tracks || []) S.tracks.set(t.hash, t);
  } catch (err) {
    console.warn('读取本地曲库失败', err);
  }
  renderTracks();

  try {
    const msgs = await store.recentMessages(300);
    for (const m of msgs) {
      S.chat.push(m);
      S.chatIds.add(m.id);
      renderChat(m, false);
    }
    scrollChat();
  } catch (err) {
    console.warn('读取聊天记录失败', err);
  }

  setStatus('idle', '未连接');
  setInterval(tick, 1000);
}

/* ------------------------------------------------------------------ 工具 */
function toast(text, ms = 2600) {
  const el = $('#toast');
  el.textContent = text;
  el.hidden = false;
  clearTimeout(toast._t);
  toast._t = setTimeout(() => (el.hidden = true), ms);
}

function setStatus(kind, text) {
  const box = $('#status');
  box.dataset.s = kind;
  $('#statusText').textContent = text;
  updateHints();
}

function updateHints() {
  const connected = S.peer && S.peer.isOpen;
  $('#peerHint').textContent = connected ? `对方 ${S.peerTracks.size} 首` : '';
  $('#chatHint').textContent = connected ? '已连接' : '对方不在线时，消息会先存在本地';
}

function nowAuth() {
  return S.isHost ? performance.now() : performance.now() + S.offset;
}

function savePrefs() {
  try {
    localStorage.setItem('lt-room', S.room);
    localStorage.setItem('lt-pin', S.pin);
    localStorage.setItem('lt-offset', String(S.userOffset));
  } catch {}
}

function restorePrefs() {
  try {
    const room = localStorage.getItem('lt-room');
    const pin = localStorage.getItem('lt-pin');
    const off = Number(localStorage.getItem('lt-offset') || 0);
    if (room) $('#roomCode').value = room;
    if (pin) $('#pin').value = pin;
    if (Number.isFinite(off)) {
      S.userOffset = off;
      $('#offset').value = String(off);
      $('#offsetVal').textContent = off + ' ms';
    }
  } catch {}
}

/* ------------------------------------------------------------------ 连接 */
async function connect() {
  const room = $('#roomCode').value.trim();
  const pin = $('#pin').value.trim() || '0000';
  if (!room) return toast('先填一个房间码');
  if (room.length < 4) return toast('房间码至少 4 位');

  S.room = room;
  S.pin = pin;
  S.stopped = false;
  S.reconnect = 0;
  savePrefs();

  teardownPeer();
  S.samples = [];
  S.offset = 0;
  S.authState = null;
  S.pendingState = null;
  setStatus('connecting', '正在连接信令…');

  try {
    if (S.mqtt) S.mqtt.close();
    const link = new MqttLink({ room, pin, id: S.id });
    link.addEventListener('signal', (e) => onSignal(e.detail));
    link.addEventListener('close', () => {
      // 信令只是“撮合人”，连上之后断了不影响听歌，只有真的断线时才需要它
      if (!S.stopped && S.peer && !S.peer.isOpen) {
        setStatus('reconnecting', '信令断开，重连中…');
      }
    });
    await link.connect();
    S.mqtt = link;
    setStatus('waiting', '把房间码和口令发给对方，等他进来');
    await sayHello();
    $('#btnConnect').hidden = true;
    $('#btnDisconnect').hidden = false;
  } catch (err) {
    setStatus('error', '连接失败');
    toast(err.message || '连接失败');
  }
}

async function sayHello() {
  if (!S.mqtt) return;
  S.lastHelloAt = Date.now();
  try {
    await S.mqtt.publish({ t: 'hello', at: Date.now(), mobile: S.mobile });
  } catch {}
}

function disconnect() {
  S.stopped = true;
  try {
    S.mqtt && S.mqtt.publish({ t: 'bye' }).catch(() => {});
  } catch {}
  const mqtt = S.mqtt;
  S.mqtt = null;
  setTimeout(() => mqtt && mqtt.close(), 200);

  teardownPeer();
  S.peerTracks.clear();
  S.samples = [];
  S.offset = 0;
  S.authState = null;
  stopCallLocally();
  setStatus('idle', '未连接');
  renderPeer();
  $('#btnConnect').hidden = false;
  $('#btnDisconnect').hidden = true;
  stopPing();
  stopAnchorLoop();
}

function teardownPeer() {
  const p = S.peer;
  S.peer = null;
  if (p) {
    try {
      p.close();
    } catch {}
  }
}

async function onSignal(msg) {
  if (msg.t === 'hello') {
    // 已经和某个人连上了，后面再来别人的 hello 一律不理，
    // 否则一个没关掉的旧标签页就能把 peerId 抢走，导致重连乱套
    if (S.peer && S.peerId && msg.id !== S.peerId) return;
    S.peerId = msg.id;
    if (Date.now() - S.lastHelloAt > 1500) sayHello();
    if (S.peer) return;
    if (decideHost(S.mobile, msg.mobile, S.id, msg.id)) {
      await startAsHost();
    } else {
      S.isHost = false;
      setStatus('waiting', '对方准备中…');
    }
    return;
  }

  if (msg.id !== S.peerId) return;

  if (msg.t === 'offer') {
    await startAsGuest(msg.sdp);
  } else if (msg.t === 'answer') {
    if (S.peer) await S.peer.acceptAnswer(msg.sdp).catch((e) => console.warn(e));
  } else if (msg.t === 'bye') {
    toast('对方离开了');
    teardownPeer();
    setStatus('waiting', '等待对方…');
  }
}

async function startAsHost() {
  teardownPeer();
  S.isHost = true;
  setStatus('connecting', '正在建立直连…');
  armConnectWatchdog();
  const peer = new Peer({ isHost: true });
  S.peer = peer;
  await peer.init();
  bindPeer(peer);
  const offer = await peer.createOffer();
  await S.mqtt.publish({ t: 'offer', sdp: offer });
}

async function startAsGuest(offer) {
  teardownPeer();
  S.isHost = false;
  setStatus('connecting', '正在建立直连…');
  armConnectWatchdog();
  const peer = new Peer({ isHost: false });
  S.peer = peer;
  await peer.init();
  bindPeer(peer);
  const answer = await peer.acceptOffer(offer);
  await S.mqtt.publish({ t: 'answer', sdp: answer });
}

function armConnectWatchdog() {
  clearTimeout(armConnectWatchdog._t);
  armConnectWatchdog._t = setTimeout(() => {
    if (!S.peer || S.peer.isOpen || S.stopped) return;
    setStatus('error', '连不上对方（20 秒超时）');
    toast('连不上。试试：一人切到 4G、另一人留在 Wi-Fi，然后重连', 5200);
  }, 20000);
}

function bindPeer(peer) {
  peer.addEventListener('open', () => {
    if (peer !== S.peer) return;
    S.reconnect = 0;
    setStatus('connected', '已连接');
    sendLib();
    sendHistory();
    updateHints();
    startPing(); // 两边都测，这样发起方也能看到 RTT
    startAnchorLoop();
    updateCallUI();
    reattachCall(peer);
  });
  peer.addEventListener('close', () => {
    if (peer !== S.peer || S.stopped) return;
    onPeerDown();
  });
  peer.addEventListener('failed', () => {
    if (peer !== S.peer || S.stopped) return;
    onPeerDown();
  });
  peer.addEventListener('control', (e) => onControl(e.detail));
  peer.addEventListener('binary', (e) => onBinary(e.detail));
  peer.addEventListener('track', (e) => {
    const el = $('#remoteAudio');
    if (!el) return;
    el.srcObject = e.detail;
    el.play().catch(() => {});
    toast('对方已接入语音', 2500);
  });
}

function onPeerDown() {
  S.reconnect += 1;
  stopCallLocally();
  setStatus('reconnecting', `连接断开，正在重连（第 ${S.reconnect} 次）`);
  teardownPeer();
  if (S.reconnect > 6) {
    setStatus('error', '重连多次失败，检查网络后点“连接”');
    return;
  }
  setTimeout(() => {
    if (!S.stopped && S.mqtt) sayHello();
  }, 1500);
}

function startPing() {
  stopPing();
  S.pingTimer = setInterval(() => {
    if (!S.peer || !S.peer.isOpen) return;
    S.peer.sendJson({ t: 'ping', t0: performance.now() });
  }, 2500);
  if (S.peer) S.peer.sendJson({ t: 'ping', t0: performance.now() });
}

function stopPing() {
  if (S.pingTimer) clearInterval(S.pingTimer);
  S.pingTimer = null;
}

/* ------------------------------------------------------------------ 数据通道消息 */
function onControl(msg) {
  const peer = S.peer;
  if (!peer) return;

  switch (msg.t) {
    case 'ping': {
      const t1 = performance.now();
      const t2 = performance.now();
      peer.sendJson({ t: 'pong', t0: msg.t0, t1, t2 });
      break;
    }
    case 'pong': {
      const t3 = performance.now();
      const s = sampleOffset(msg.t0, msg.t1, msg.t2, t3);
      if (Number.isFinite(s.rtt) && s.rtt >= 0 && s.rtt < 5000) {
        S.samples.push(s);
        if (S.samples.length > 20) S.samples.shift();
        S.offset = pickOffset(S.samples);
        if (S.pendingState) {
          const pending = S.pendingState;
          S.pendingState = null;
          applyState(pending);
        }
      }
      break;
    }
    case 'lib': {
      S.peerTracks = new Map();
      for (const t of msg.tracks || []) S.peerTracks.set(t.hash, t);
      renderPeer();
      updateHints();
      break;
    }
    case 'want':
      onWant(msg.hash);
      break;
    case 'file-start':
      onFileStart(msg);
      break;
    case 'file-end':
      onFileEnd();
      break;
    case 'chat':
      receiveChat(msg);
      break;
    case 'history':
      for (const m of msg.msgs || []) {
        if (S.chatIds.has(m.id)) continue;
        receiveChat(m);
      }
      break;
    case 'state':
      onState(msg.state);
      break;
    case 'anchor':
      onAnchor(msg);
      break;
    case 'ask-play':
      if (S.isHost) hostPlay(msg.hash, msg.pos || 0);
      break;
    case 'ask-pause':
      if (S.isHost) hostPause();
      break;
    case 'ask-seek':
      if (S.isHost) hostSeek(msg.pos || 0);
      break;
    case 'ask-sync':
      if (S.isHost) hostSeek(S.audio.currentTime || 0);
      break;
    case 'no-track':
      toast('对方那边没有这首歌');
      break;
    case 'bye':
      toast('对方离开了');
      teardownPeer();
      setStatus('waiting', '等待对方…');
      break;
  }
}

/* ------------------------------------------------------------------ 曲库 */
function sendLib() {
  if (!S.peer) return;
  const tracks = [...S.tracks.values()].map((t) => ({
    hash: t.hash,
    name: t.name,
    size: t.size,
    duration: t.duration || 0,
  }));
  S.peer.sendJson({ t: 'lib', tracks });
}

async function importFiles(files) {
  for (const file of files) {
    if (!file.type || !file.type.startsWith('audio/')) {
      if (!/\.(mp3|m4a|aac|flac|wav|ogg|opus)$/i.test(file.name)) {
        toast(`跳过不是音频的文件：${file.name}`);
        continue;
      }
    }
    const hash = await fileId(file);
    if (S.tracks.has(hash)) {
      toast(`已有：${file.name}`);
      continue;
    }
    toast(`正在读取：${file.name}`);
    const duration = await probeDuration(file);
    const track = {
      hash,
      name: file.name,
      size: file.size,
      type: file.type || 'audio/mpeg',
      duration,
      addingAt: Date.now(),
      blob: file,
    };
    try {
      await store.putTrack(track);
      S.tracks.set(hash, track);
      renderTracks();
      sendLib();
    } catch (err) {
      toast(`保存失败（可能是空间不够）：${file.name}`);
      console.warn(err);
    }
  }
}

function onWant(hash) {
  if (!S.peer || !S.peer.isOpen) return;
  const t = S.tracks.get(hash);
  if (!t) {
    S.peer.sendJson({ t: 'no-track', hash });
    return;
  }
  if (S.sending) {
    toast('正在传另一首，稍等');
    return;
  }
  S.sending = { hash };
  showTransfer(`正在发送 ${t.name}`, 0);
  sendFile(S.peer, t.blob, t, (p) => setTransfer(p, `发送中 ${t.name} ${Math.round(p * 100)}%`))
    .then(() => toast('发送完成'))
    .catch((err) => toast('发送失败：' + (err.message || err)))
    .finally(() => {
      S.sending = null;
      hideTransfer();
    });
}

function onFileStart(msg) {
  S.incoming = {
    hash: msg.hash,
    name: msg.name,
    size: msg.size || 0,
    mime: msg.mime || 'audio/mpeg',
    chunks: [],
    received: 0,
  };
  showTransfer(`正在接收 ${msg.name}`, 0);
}

function onBinary(bytes) {
  const inc = S.incoming;
  if (!inc) return;
  const frame = parseFrame(bytes);
  if (!frame) return;
  inc.chunks.push(frame.data);
  inc.received += frame.data.byteLength;
  const p = inc.size ? Math.min(1, inc.received / inc.size) : 0;
  setTransfer(p, `接收中 ${inc.name} ${Math.round(p * 100)}%`);
}

async function onFileEnd() {
  const inc = S.incoming;
  if (!inc) return;
  S.incoming = null;
  hideTransfer();

  const blob = new Blob(inc.chunks, { type: inc.mime });
  const id = await fileId(blob);
  if (id !== inc.hash) {
    toast('文件校验没对上，请重传一次');
    return;
  }
  const duration = await probeDuration(blob);
  const track = {
    hash: id,
    name: inc.name,
    size: blob.size,
    type: inc.mime,
    duration,
    blob,
  };
  try {
    await store.putTrack(track);
    S.tracks.set(id, track);
    renderTracks();
    sendLib();
    toast(`收到：${inc.name}`);
    // 如果对方正在放这首，传完立刻跟上
    const st = S.authState;
    if (st && st.hash === id && st.playing) {
      const cur = targetPos(st, nowAuth());
      const t = nowAuth();
      S.pendingState = null;
      applyState({ hash: id, pos: cur, t0: t, playing: true, startAt: t + 800, rate: 1 });
    }
  } catch (err) {
    toast('保存失败（可能是空间不够）');
    console.warn(err);
  }
}

/* ------------------------------------------------------------------ 播放与同步 */
async function ensureTrack(hash) {
  if (!hash) return false;
  if (S.currentHash === hash && S.audio.src) return true;
  let t = S.tracks.get(hash);
  if (!t) {
    t = await store.getTrack(hash);
    if (t) S.tracks.set(hash, t);
  }
  if (!t) return false;
  if (S.objectUrl) URL.revokeObjectURL(S.objectUrl);
  S.objectUrl = URL.createObjectURL(t.blob);
  S.audio.src = S.objectUrl;
  S.currentHash = hash;
  renderNow(t);
  return true;
}

function whenMetadata() {
  const a = S.audio;
  if (a.readyState >= 1) return Promise.resolve();
  return new Promise((resolve) => {
    const done = () => {
      a.removeEventListener('loadedmetadata', done);
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(done, 3000);
    a.addEventListener('loadedmetadata', done);
  });
}

function onState(st) {
  applyState(st);
}

/**
 * 发起方每 2 秒报一次“我现在真的播到第几秒”。
 * 加入方照着这个走——这样两边对齐的是手机实际听到的声音，
 * 而不是那条“理想时间线”。手机起步慢半秒，两边就一起慢半秒，不会错开。
 */
function onAnchor(m) {
  if (S.isHost || !m || !m.hash) return;
  if (S.applying) return; // 正在起播，先让它跑完
  if (m.hash !== S.currentHash) {
    // 对方换歌了，走正常的加载流程
    onState({ hash: m.hash, pos: m.pos, t0: m.t0, playing: true, startAt: 0 });
    return;
  }
  S.authState = { hash: m.hash, pos: m.pos, t0: m.t0, playing: !!m.playing, rate: 1 };
  S.lastAnchorAt = Date.now();
}

function startAnchorLoop() {
  stopAnchorLoop();
  S.anchorTimer = setInterval(() => {
    if (!S.isHost || !S.peer || !S.peer.isOpen) return;
    if (!S.currentHash || S.audio.paused) return;
    S.peer.sendJson({
      t: 'anchor',
      hash: S.currentHash,
      pos: S.audio.currentTime || 0,
      t0: performance.now(),
      playing: true,
    });
  }, 2000);
}

function stopAnchorLoop() {
  if (S.anchorTimer) clearInterval(S.anchorTimer);
  S.anchorTimer = null;
}

async function applyState(st) {
  if (!st || !st.hash) return;
  if (!S.isHost && S.samples.length === 0) {
    S.pendingState = st;
    return;
  }
  // 从这里开始到真正起播，校正逻辑一律让路，避免它把刚设好的位置又拽回去
  S.applying = true;
  const ok = await ensureTrack(st.hash);
  if (!ok) {
    S.applying = false;
    if (S.peer && S.peer.isOpen && !S.incoming && !S.sending) {
      S.peer.sendJson({ t: 'want', hash: st.hash });
      toast('这首歌不在本地，正在自动接收，传完会自动跟上播放');
    } else {
      toast('这首歌不在你本地，先在对方列表里点“传给我”');
    }
    return;
  }
  await whenMetadata();
  S.authState = st;

  if (!st.playing) {
    S.applying = false;
    S.audio.pause();
    const pos = Math.max(0, (st.pos || 0) + S.userOffset / 1000);
    try {
      S.audio.currentTime = pos;
    } catch {}
    uiPlaying(false);
    return;
  }

  const now = nowAuth();
  // 关键：如果为了加载文件错过了预定的起播时刻，不能拿“过去的位置”开播，
  // 否则会永久落后一个加载耗时（上一版就是这样，导致一直卡在 1.06 倍速追不上）。
  let startAt = Number(st.startAt) || 0;
  if (!startAt || startAt < now + 50) startAt = now + 300;

  const delay = Math.max(0, startAt - now);
  const posAtStart = (st.pos || 0) + (startAt - st.t0) / 1000;
  const target = Math.max(0, posAtStart + S.userOffset / 1000);

  clearTimeout(applyState._timer);
  S.applying = true; // 起播前不要让漂移校正抢先动手
  applyState._timer = setTimeout(async () => {
    try {
      // iOS 上“边播边改位置”经常不生效，先停再改再播最可靠
      const wasPlaying = !S.audio.paused;
      if (wasPlaying) S.audio.pause();
      S.audio.currentTime = target;
      S.audio.playbackRate = 1;
      await S.audio.play();
      S.lastDiff = 0;
      uiPlaying(true);
      // 起播后再补一次对齐：iOS 真正出声比 play() 返回晚几百毫秒，
      // 不补的话会永久落后一个“起播耗时”。此时刚开播，跳一下听不出来。
      setTimeout(alignStart, 250);
    } catch {
      showTapGate(target);
    } finally {
      S.applying = false;
    }
  }, delay);

  // 兜底：万一 play() 一直不返回，别让 applying 卡死导致校正停摆
  clearTimeout(applyState._guard);
  applyState._guard = setTimeout(() => (S.applying = false), delay + 6000);
}

function hostIssue(st) {
  S.authState = st;
  if (S.peer && S.peer.isOpen) S.peer.sendJson({ t: 'state', state: st });
  applyState(st);
}

function hostPlay(hash, pos) {
  if (!S.tracks.has(hash)) {
    if (S.peer) S.peer.sendJson({ t: 'no-track', hash });
    return;
  }
  if (S.currentHash !== hash) pos = 0; // 换歌从 0 开始
  const now = performance.now();
  hostIssue({
    hash,
    pos: Math.max(0, pos || 0),
    t0: now,
    playing: true,
    startAt: now + 1200,
    rate: 1,
  });
}

function hostPause() {
  const now = performance.now();
  S.audio.pause();
  hostIssue({
    hash: S.currentHash,
    pos: S.audio.currentTime || 0,
    t0: now,
    playing: false,
    rate: 1,
  });
}

function hostSeek(pos) {
  const now = performance.now();
  hostIssue({
    hash: S.currentHash,
    pos: Math.max(0, pos || 0),
    t0: now,
    playing: !S.audio.paused,
    startAt: now + 800,
    rate: 1,
  });
}

async function playTrack(hash) {
  if (!hash) return;
  const connected = S.peer && S.peer.isOpen;

  if (!connected) {
    const ok = await ensureTrack(hash);
    if (!ok) return toast('这首歌不在本地');
    S.authState = null;
    try {
      S.audio.currentTime = 0;
      await S.audio.play();
      uiPlaying(true);
    } catch {
      showTapGate(0);
    }
    return;
  }

  if (S.isHost) {
    hostPlay(hash, 0);
  } else {
    S.peer.sendJson({ t: 'ask-play', hash, pos: 0 });
  }
}

/** 一个键管播放和暂停：现在在放就暂停，现在停着就播 */
async function togglePlayback() {
  if (!S.currentHash) {
    const first = [...S.tracks.keys()][0];
    if (first) return playTrack(first);
    return toast('先导入或选一首歌');
  }

  const playing = !S.audio.paused;
  const connected = S.peer && S.peer.isOpen;
  const from = S.audio.currentTime || 0;

  if (!connected) {
    if (playing) {
      S.audio.pause();
      uiPlaying(false);
    } else {
      try {
        await S.audio.play();
        uiPlaying(true);
      } catch {
        showTapGate(from);
      }
    }
    return;
  }

  if (playing) {
    if (S.isHost) hostPause();
    else S.peer.sendJson({ t: 'ask-pause' });
  } else {
    if (S.isHost) hostPlay(S.currentHash, S.authState ? from : 0);
    else S.peer.sendJson({ t: 'ask-play', hash: S.currentHash, pos: from });
  }
}

/** 手动重新对齐：让发起方按当前进度重新广播一次状态 */
function resync() {
  if (!S.peer || !S.peer.isOpen) return toast('还没连上对方');
  if (!S.currentHash) return toast('先选一首歌');
  if (S.isHost) {
    hostSeek(S.audio.currentTime || 0);
  } else {
    S.peer.sendJson({ t: 'ask-sync' });
    S.peer.sendJson({ t: 'ping', t0: performance.now() });
  }
  toast('已请求重新对齐');
}

function tick() {
  updateTimes();
  syncStep();
  updateDiag();

  // 每 3 秒问一次“现在走的是直连还是中继”
  if (S.peer && S.peer.isOpen && Date.now() - (tick._pathAt || 0) > 3000) {
    tick._pathAt = Date.now();
    S.peer.getPathInfo().then((p) => {
      S.pathInfo = p;
    });
  }
}

function syncStep() {
  const st = S.authState;
  if (!st || !st.playing) return;
  if (!S.currentHash) return;
  if (S.applying) return;

  // 发起方就是基准：它放成什么样，全世界就以什么样为准，不需要校正自己。
  // 以前让它去追“名义时间线”，结果它起步慢半秒就永远慢半秒，还把对方带偏。
  if (S.isHost) return;

  const target = targetPos(st, nowAuth()) + S.userOffset / 1000;
  S.lastTarget = target;

  // 系统（尤其 iOS）可能把音频悄悄挂起，界面还显示在放。
  // 这里发现“应该在放、但实际停了”就主动拉回来，最多每 3 秒拉一次。
  if (S.audio.paused) {
    if (Date.now() - (tick._resumeAt || 0) > 3000) {
      tick._resumeAt = Date.now();
      S.audio.play().catch(() => {});
    }
    return;
  }

  const diffMs = (S.audio.currentTime - target) * 1000;
  S.lastDiff = diffMs;
  S.errHistory.push(Math.round(diffMs));
  if (S.errHistory.length > 8) S.errHistory.shift();

  // 发起方如果锁屏/切走了，就不再有锚点。这时继续播只会越听越散，
  // 干脆跟着停，等他回来再一起继续——两台手机时这条特别重要。
  if (S.lastAnchorAt && Date.now() - S.lastAnchorAt > 8000) {
    if (!S.audio.paused) {
      S.audio.pause();
      toast('对方好像切走了，先停下等你', 4000);
    }
    return;
  }

  // 测“音频时钟走得多快”：1.00 正常，明显小于 1 说明声音在打嗝
  const wall = Date.now();
  if (S.lastTickAt && wall - S.lastTickAt > 200) {
    const dWall = (wall - S.lastTickAt) / 1000;
    const dMed = S.audio.currentTime - S.lastCt;
    if (dMed >= 0 && dMed < dWall * 3) {
      S.mediaRate = S.mediaRate * 0.7 + (dMed / dWall) * 0.3;
    }
  }
  S.lastTickAt = wall;
  S.lastCt = S.audio.currentTime;

  // 自动校正默认关闭：先保证声音顺，再谈对齐。
  if (!S.correct) {
    if (S.audio.playbackRate !== 1) S.audio.playbackRate = 1;
    return;
  }

  // 手机（尤其 iOS）上一跳就卡，所以手机上永远只做轻微变速，绝不自动跳转
  if (S.mobile) {
    if (Math.abs(diffMs) > 150) {
      const rate = Math.max(0.96, Math.min(1.04, 1 - diffMs * 0.0006));
      if (Math.abs(S.audio.playbackRate - rate) > 0.002) S.audio.playbackRate = rate;
    } else if (S.audio.playbackRate !== 1) {
      S.audio.playbackRate = 1;
    }
    return;
  }

  // 桌面：偏差特别大才跳一次，而且限频
  if (Math.abs(diffMs) > 1500) {
    if (Date.now() - S.lastSeekAt > 6000) {
      S.lastSeekAt = Date.now();
      S.realigns += 1;
      hardSeek(target);
    }
    return;
  }

  if (Math.abs(diffMs) > 150) {
    const rate = Math.max(0.97, Math.min(1.03, 1 - diffMs * 0.0004));
    if (Math.abs(S.audio.playbackRate - rate) > 0.002) S.audio.playbackRate = rate;
  } else if (S.audio.playbackRate !== 1) {
    S.audio.playbackRate = 1;
  }
}

/** 起播后补一次对齐，把 iOS 的起播延迟抵掉（刚开播，跳几百毫秒听不出来） */
function alignStart() {
  const st = S.authState;
  if (!st || !st.playing || S.audio.paused) return;
  const expect = targetPos(st, nowAuth()) + S.userOffset / 1000;
  const e = (S.audio.currentTime - expect) * 1000;
  if (Math.abs(e) > 120) {
    try {
      S.audio.currentTime = Math.max(0, expect);
      S.lastDiff = 0;
    } catch {}
  }
}

/** iOS 上播放中直接改 currentTime 有时不生效，先暂停再改再播最可靠 */
async function hardSeek(pos) {  try {
    const wasPlaying = !S.audio.paused;
    if (wasPlaying) S.audio.pause();
    S.audio.currentTime = Math.max(0, pos);
    await S.audio.play();
    S.lastDiff = 0;
    uiPlaying(true);
  } catch {}
}

/* ------------------------------------------------------------------ 语音通话 */
async function toggleCall() {
  if (S.call.on) return endCall();
  await startCall();
}

async function startCall() {
  if (!S.peer || !S.peer.isOpen) return toast('还没连上对方');
  if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
    return toast('这台设备不支持麦克风（需要 HTTPS）');
  }
  try {
    const stream = await navigator.mediaDevices.getUserMedia({
      audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true },
      video: false,
    });
    const track = stream.getAudioTracks()[0];
    if (!track) throw new Error('拿不到麦克风轨道');

    S.call.stream = stream;
    S.call.on = true;
    S.call.muted = false;
    S.call.sender = S.peer.addAudio(track, stream);
    updateCallUI();
    await S.peer.renegotiate();
    toast('语音已开，戴耳机会更清楚', 3200);
  } catch (err) {
    const name = (err && err.name) || '';
    const msg =
      name === 'NotAllowedError' ? '麦克风权限被拒绝，去浏览器设置里允许'
      : name === 'NotFoundError' ? '没找到麦克风设备'
      : (err && err.message) || '开不了麦克风';
    toast(msg, 4000);
    S.call.on = false;
    updateCallUI();
  }
}

function endCall() {
  try {
    S.call.stream && S.call.stream.getTracks().forEach((t) => t.stop());
  } catch {}
  if (S.call.sender && S.peer) {
    try {
      S.call.sender.replaceTrack(null);
    } catch {}
    S.peer.removeAudio(S.call.sender);
    S.peer.renegotiate().catch(() => {});
  }
  S.call = { on: false, muted: false, stream: null, sender: null };
  const el = $('#remoteAudio');
  if (el) el.srcObject = null;
  updateCallUI();
  toast('通话已结束');
}

function toggleMute() {
  const track = S.call.stream && S.call.stream.getAudioTracks()[0];
  if (!track) return;
  S.call.muted = !S.call.muted;
  track.enabled = !S.call.muted;
  updateCallUI();
}

function updateCallUI() {
  const btn = $('#btnCall');
  const mute = $('#btnMute');
  if (!btn) return;
  const connected = !!(S.peer && S.peer.isOpen);
  btn.hidden = !connected;
  mute.hidden = !connected || !S.call.on;
  btn.textContent = S.call.on ? '挂断' : '🎤 语音';
  btn.classList.toggle('primary', S.call.on);
  mute.textContent = S.call.muted ? '取消静音' : '静音';
}

/** 连接断了：关掉麦克风、清掉对端的声音（连接对象都没了，不需要再协商） */
function stopCallLocally() {
  try {
    S.call.stream && S.call.stream.getTracks().forEach((t) => t.stop());
  } catch {}
  S.call = { on: false, muted: false, stream: null, sender: null };
  const el = $('#remoteAudio');
  if (el) el.srcObject = null;
  updateCallUI();
}

/** 重连后把麦克风接回去（新的连接对象不认旧音轨） */
function reattachCall(peer) {
  if (!S.call.on || !S.call.stream) return;
  const track = S.call.stream.getAudioTracks()[0];
  if (!track || track.readyState !== 'live') {
    S.call = { on: false, muted: false, stream: null, sender: null };
    updateCallUI();
    return;
  }
  track.enabled = !S.call.muted;
  S.call.sender = peer.addAudio(track, S.call.stream);
  peer.renegotiate().catch(() => {});
}

/* ------------------------------------------------------------------ 界面 */
function bindUI() {
  $('#btnConnect').addEventListener('click', connect);
  $('#btnDisconnect').addEventListener('click', disconnect);

  $('#roomCode').addEventListener('keydown', (e) => {
    if (e.key === 'Enter') connect();
  });
  $('#pin').addEventListener('keydown', (e) => {
    if (e.key === 'Enter') connect();
  });

  $('#fileInput').addEventListener('change', async (e) => {
    const files = [...(e.target.files || [])];
    e.target.value = '';
    if (files.length) await importFiles(files);
  });

  $('#trackList').addEventListener('click', (e) => {
    const row = e.target.closest('.row');
    if (!row) return;
    const hash = row.dataset.hash;
    const btn = e.target.closest('button');
    if (btn && btn.dataset.act === 'del') {
      deleteTrack(hash);
      return;
    }
    playTrack(hash);
  });

  $('#peerList').addEventListener('click', (e) => {
    const row = e.target.closest('.row');
    if (!row) return;
    const hash = row.dataset.hash;
    if (S.tracks.has(hash)) {
      playTrack(hash);
    } else {
      if (!S.peer || !S.peer.isOpen) return toast('对方不在线');
      S.peer.sendJson({ t: 'want', hash });
      toast('已请求对方发送…');
    }
  });

  $('#btnToggle').addEventListener('click', togglePlayback);

  const seek = $('#seek');
  seek.addEventListener('input', () => {
    S.seeking = true;
    const dur = S.audio.duration || 0;
    $('#curTime').textContent = fmtTime((seek.value / 1000) * dur);
  });
  seek.addEventListener('change', () => {
    S.seeking = false;
    const dur = S.audio.duration || 0;
    const pos = (seek.value / 1000) * dur;
    const connected = S.peer && S.peer.isOpen;
    if (!connected) {
      try {
        S.audio.currentTime = pos;
      } catch {}
      return;
    }
    if (S.isHost) hostSeek(pos);
    else S.peer.sendJson({ t: 'ask-seek', pos });
  });

  $('#offset').addEventListener('input', (e) => {
    S.userOffset = Number(e.target.value) || 0;
    $('#offsetVal').textContent = S.userOffset + ' ms';
    savePrefs();
  });

  $('#chatForm').addEventListener('submit', (e) => {
    e.preventDefault();
    const input = $('#chatInput');
    const text = input.value.trim();
    if (!text) return;
    input.value = '';
    sendChat(text);
  });

  $('#btnDiag').addEventListener('click', () => {
    const el = $('#diag');
    el.hidden = !el.hidden;
  });
  $('#btnCall').addEventListener('click', toggleCall);
  $('#btnMute').addEventListener('click', toggleMute);
  $('#btnDiagClose').addEventListener('click', () => ($('#diag').hidden = true));
  $('#btnResync').addEventListener('click', resync);

  S.audio.addEventListener('loadedmetadata', updateTimes);
  S.audio.addEventListener('play', () => uiPlaying(true));
  S.audio.addEventListener('pause', () => uiPlaying(false));
  // 发起方切到别的 App / 锁屏时，主动发一个暂停，别让对方一个人往下播
  document.addEventListener('visibilitychange', () => {
    if (document.hidden && S.isHost && !S.audio.paused) {
      hostPause();
      toast('你切走了，已同步暂停', 3000);
    }
  });
  // 记录“音频被系统打断”的次数：如果它一直涨，说明卡顿来自设备/解码，不是同步逻辑
  S.audio.addEventListener('waiting', () => (S.stalls += 1));
  S.audio.addEventListener('stalled', () => (S.stalls += 1));
  $('#btnCorrect').textContent = S.correct ? '校正:开' : '校正:关';
  $('#btnCorrect').addEventListener('click', () => {
    S.correct = !S.correct;
    $('#btnCorrect').textContent = S.correct ? '校正:开' : '校正:关';
    toast(S.correct ? '已开启自动校正（可能更卡）' : '已关闭自动校正（声音更顺）');
  });
  window.addEventListener('beforeunload', () => {
    try {
      S.mqtt && S.mqtt.publish({ t: 'bye' });
    } catch {}
  });
}

function uiPlaying(on) {
  $('#cover').classList.toggle('playing', !!on);
  const btn = $('#btnToggle');
  if (!btn) return;
  btn.textContent = on ? '❚❚' : '▶';
  btn.title = on ? '暂停' : '播放';
}

function scrollChat() {
  const box = $('#chatLog');
  box.scrollTop = box.scrollHeight;
}

function renderTracks() {
  const box = $('#trackList');
  const list = [...S.tracks.values()].sort((a, b) => (b.addingAt || 0) - (a.addingAt || 0));
  box.innerHTML = list
    .map(
      (t) => `
      <div class="row ${S.currentHash === t.hash ? 'on' : ''}" data-hash="${t.hash}">
        <div class="row-main">
          <div class="row-title">${escapeHtml(t.name)}</div>
          <div class="row-sub">${humanSize(t.size)} · ${fmtTime(t.duration || 0)}</div>
        </div>
        <button class="btn small" data-act="play">播放</button>
        <button class="btn small ghost" data-act="del" title="从本地删除">✕</button>
      </div>`
    )
    .join('');
  updateHints();
}

function renderPeer() {
  const box = $('#peerList');
  const list = [...S.peerTracks.values()];
  box.innerHTML = list
    .map((t) => {
      const have = S.tracks.has(t.hash);
      return `
      <div class="row" data-hash="${t.hash}">
        <div class="row-main">
          <div class="row-title">${escapeHtml(t.name)}</div>
          <div class="row-sub">${humanSize(t.size)} ${have ? '· 本地已有' : '· 需要传输'}</div>
        </div>
        <button class="btn small">${have ? '播放' : '传给我'}</button>
      </div>`;
    })
    .join('');
}

function renderNow(track) {
  $('#nowTitle').textContent = track ? track.name : '还没有在放歌';
  $('#nowSub').textContent = track ? `${humanSize(track.size)} · ${fmtTime(track.duration || 0)}` : '';
  $('#durTime').textContent = fmtTime(track ? track.duration || 0 : 0);
}

function updateTimes() {
  const a = S.audio;
  if (!S.seeking) {
    const dur = a.duration || (S.tracks.get(S.currentHash) || {}).duration || 0;
    $('#curTime').textContent = fmtTime(a.currentTime || 0);
    $('#durTime').textContent = fmtTime(dur);
    if (dur > 0) {
      const v = Math.round(((a.currentTime || 0) / dur) * 1000);
      if (document.activeElement !== $('#seek')) $('#seek').value = String(v);
    }
  }
}

function renderChat(msg, scroll = true) {
  const box = $('#chatLog');
  const div = document.createElement('div');
  div.className = 'msg ' + (msg.mine ? 'mine' : 'their');
  const time = new Date(msg.ts || Date.now());
  div.innerHTML = `${escapeHtml(msg.text)}<time>${String(time.getHours()).padStart(2, '0')}:${String(
    time.getMinutes()
  ).padStart(2, '0')}</time>`;
  box.appendChild(div);
  if (scroll) scrollChat();
}

function sendChat(text) {
  const now = Date.now();
  const msg = { id: uid(), text, ts: now, mine: true };
  S.chat.push(msg);
  S.chatIds.add(msg.id);
  store.addMessage(msg).catch(() => {});
  renderChat(msg);
  if (S.peer && S.peer.isOpen) S.peer.sendJson({ t: 'chat', id: msg.id, text, ts: now });
}

function receiveChat(m) {
  if (!m || !m.id || S.chatIds.has(m.id)) return;
  S.chatIds.add(m.id);
  const msg = { id: m.id, text: m.text, ts: m.ts || Date.now(), mine: false };
  S.chat.push(msg);
  store.addMessage(msg).catch(() => {});
  renderChat(msg);
}

function sendHistory() {
  if (!S.peer) return;
  const msgs = S.chat.slice(-30).map((m) => ({ id: m.id, text: m.text, ts: m.ts }));
  S.peer.sendJson({ t: 'history', msgs });
}

async function deleteTrack(hash) {
  const t = S.tracks.get(hash);
  if (!t) return;
  if (!confirm(`删除本地文件「${t.name}」？`)) return;
  S.tracks.delete(hash);
  try {
    await store.deleteTrack(hash);
  } catch {}
  if (S.currentHash === hash) {
    S.audio.pause();
    S.audio.removeAttribute('src');
    S.currentHash = '';
    renderNow(null);
  }
  renderTracks();
  sendLib();
}

function showTransfer(text, p) {
  $('#transferBar').hidden = false;
  setTransfer(p || 0, text);
}

function setTransfer(p, text) {
  $('#transferFill').style.width = `${Math.round((p || 0) * 100)}%`;
  $('#transferText').textContent = text || '';
}

function hideTransfer() {
  $('#transferBar').hidden = true;
  $('#transferFill').style.width = '0%';
}

function showTapGate(target) {
  // 没有加载任何歌的时候不要弹这个，否则用户点了也没东西可放
  if (!S.audio.src) return;
  $('#tapGate').hidden = false;
  const btn = $('#btnTapPlay');
  btn.onclick = async () => {
    try {
      if (Number.isFinite(target)) S.audio.currentTime = target;
      await S.audio.play();
      $('#tapGate').hidden = true;
      uiPlaying(true);
    } catch (err) {
      toast(`还是放不了：${err && err.name ? err.name : '未知原因'}`);
    }
  };
}

function updateDiag() {
  const el = $('#diagBody');
  if (!el || $('#diag').hidden) return;
  const pc = S.peer && S.peer.pc;
  const dc = S.peer && S.peer.dc;
  const rtts = S.samples.map((s) => Math.round(s.rtt));
  el.textContent = [
    `版本        ${VERSION}`,
    `角色        ${S.isHost ? '发起方（时间基准）' : '加入方'}`,
    `平台        ${S.mobile ? '手机 / 平板（只变速，不跳转）' : '桌面（允许跳转校正）'}`,
    `状态        ${$('#statusText').textContent}`,
    `数据通道    ${dc ? dc.readyState : '—'}`,
    `ICE         ${pc ? pc.iceConnectionState : '—'}`,
    `连接        ${pc ? pc.connectionState : '—'}`,
    `通路        ${S.pathInfo.pair === 'relay' ? '中继（TURN）' : S.pathInfo.pair === 'direct' ? '直连（P2P）' : '—'}`,
    `候选        ${S.pathInfo.local} → ${S.pathInfo.remote}`,
    `RTT         ${rtts.length ? rtts[rtts.length - 1] + ' ms' : '—'}`,
    `音频        ${S.audio.paused ? '暂停' : '播放中'} · ${(S.audio.currentTime || 0).toFixed(1)}s / 就绪状态 ${S.audio.readyState}`,
    `目标位置    ${Number.isFinite(S.lastTarget) ? S.lastTarget.toFixed(2) + 's' : '—'}`,
    `时钟偏移    ${S.isHost ? '0（基准）' : S.offset.toFixed(1) + ' ms'}`,
    `对时样本    ${S.samples.length} 个，最小 RTT ${rtts.length ? Math.min(...rtts) + ' ms' : '—'}`,
    `通话        ${S.call.on ? (S.call.muted ? '进行中（已静音）' : '进行中') : '未开启'}`,
    `当前误差    ${S.isHost ? '—（发起方不校正自己）' : Math.round(S.lastDiff) + ' ms'}`,
    `锚点        ${
      S.isHost
        ? '每 2 秒向对方播报真实进度'
        : S.lastAnchorAt
          ? ((Date.now() - S.lastAnchorAt) / 1000).toFixed(1) + ' 秒前收到'
          : '还没收到'
    }`,
    `误差历史    ${S.errHistory.slice(-6).join(' / ') || '—'}`,
    `硬对齐次数  ${S.realigns}`,
    `自动校正    ${S.correct ? '开' : '关（先保证声音顺）'}`,
    `卡顿        ${S.stalls} 次（音频被系统打断的次数）`,
    `媒体速率    ${S.mediaRate.toFixed(2)}（1.00 表示声音在正常走）`,
    `播放速度    ${S.audio.playbackRate.toFixed(3)}`,
    `本地曲库    ${S.tracks.size} 首`,
    `对方曲库    ${S.peerTracks.size} 首`,
    `重连次数    ${S.reconnect}`,
  ].join('\n');
}
