import { $, sleep, uid, fmtTime, humanSize, escapeHtml, fileId, probeDuration } from './util.js?v=v1.3.1';
import { Peer } from './peer.js?v=v1.3.1';
import { MqttLink } from './signaling.js?v=v1.3.1';
import * as store from './store.js?v=v1.3.1';
import { sampleOffset, pickOffset, targetPos, decideHost } from './sync-core.js?v=v1.3.1';
import { sendFile, parseFrame } from './transfer.js?v=v1.3.1';
import { readZipDirectory, readZipEntry, commonRoot, folderOf } from './zip.js?v=v1.3.1';
import { extractCoverBlob } from './cover.js?v=v1.3.1';

/* ------------------------------------------------------------------ 状态 */
const S = {
  id: uid(),
  room: '',
  pin: '',
  mqtt: null,
  peer: null,
  isHost: true,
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
  hadPeer: false,
  lastHelloAt: 0,
  lastRecvAt: 0,
  pingTimer: null,
  pathInfo: { pair: 'unknown', local: '—', remote: '—' },
  applying: false,
  errHistory: [],
  realigns: 0,
  lastSeekAt: 0,
  queue: [],
  queueMode: 'order',   // order | one | shuffle
  queueIndex: -1,
  fetchQueue: [],
  fetchTotal: 0,
  fetchDone: 0,
  collapsedFolders: new Set(),
  collapsedPeer: new Set(),
  search: '',

  callMode: 'idle',     // idle | calling | ringing | active
  muted: false,
  camOn: false,
  facing: 'user',   // user=前置 environment=后置
  flipping: false,  // 正在切换摄像头
  miniPos: { x: null, y: null }, // 视频小窗位置（拖动后记住）
  pendingVideo: false,  // 对方邀请的是不是视频通话
  callStream: null,
  callSender: null,
  videoSender: null,
  name: '',
  peerName: '',
  duckEnabled: true,
  soundOn: true,
  stats: { songs: 0, seconds: 0, days: {} },
  lastStatAt: 0,
  lastStatSave: 0,
  playedHash: '',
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
const VERSION = 'v1.3.1';
boot();

/** 申请「持久化存储」：否则系统在空间紧张时可能把整个曲库清掉 */
async function ensurePersistentStorage() {
  try {
    if (!navigator.storage || !navigator.storage.persist) return;
    const already = navigator.storage.persisted ? await navigator.storage.persisted() : false;
    if (already) {
      console.log('存储：已持久化');
      return;
    }
    const granted = await navigator.storage.persist();
    console.log('存储：申请持久化 →', granted ? '成功' : '未授予');
  } catch (err) {
    console.log('存储：申请持久化失败', err);
  }
}

async function boot() {
  S.audio = $('#audio');
  S.audio.preload = 'auto';
  $('#tapGate').hidden = true; // 双保险：默认不显示
  document.title = `一起听 ${VERSION}`;

  const ua = navigator.userAgent || '';
  S.mobile = /iPad|iPhone|iPod|Android/i.test(ua) || (navigator.platform === 'MacIntel' && navigator.maxTouchPoints > 1);
  // 放在 APK 里时这几行能在 logcat 里看到，方便排查权限/安全上下文问题
  console.log(
    `启动：secure=${window.isSecureContext} media=${!!(navigator.mediaDevices && navigator.mediaDevices.getUserMedia)} ` +
      `origin=${location.origin} ver=${VERSION} loc=${location.href}`
  );

  restorePrefs();
  ensurePersistentStorage();
  try {
    S.name = localStorage.getItem('lt-name') || '';
    S.duckEnabled = localStorage.getItem('lt-duck') !== '0';
    S.soundOn = localStorage.getItem('lt-sound') !== '0';
    S.autoPrefetch = localStorage.getItem('lt-autoprefetch') !== '0';
    S.autoConnect = localStorage.getItem('lt-autoconnect') !== '0';
    S.camDeviceId = localStorage.getItem('lt-cam-dev') || '';
    S.micDeviceId = localStorage.getItem('lt-mic-dev') || '';
  } catch {}
  loadStats();
  bindUI();

  try {
    const tracks = await store.allTracks();
    for (const t of tracks || []) S.tracks.set(t.hash, t);
  } catch (err) {
    console.warn('读取本地曲库失败', err);
  }
  renderTracks();
  renderQueue();
  restoreQueuePref();
  setupMediaSession();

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
  setTimeout(checkUpdate, 3000);

  // 上次是连着离开的 → 打开就自动连回上次的房间
  try {
    const was = localStorage.getItem('lt-was-connected') === '1';
    const room = ($('#roomCode').value || '').trim();
    if (S.autoConnect && was && room && room.length >= 4) {
      setTimeout(() => {
        if (!S.stopped) return; // 用户已经自己点了连接
        console.log('自动连接上次的房间：' + room);
        connect();
      }, 900);
    }
  } catch {}
}

/** 是不是跑在 APK 壳里（壳会给 UA 加标记） */
function isInApp() {
  return /ListenTogetherApp/.test(navigator.userAgent);
}

/** App 里的页面挂在 https://localhost，相对路径取不到线上文件，更新信息必须走绝对地址 */
const SITE_BASE = 'https://haienj.github.io/listen-together/';

function updateInfoUrl() {
  const rel = `version.json?t=${Date.now()}`;
  return isInApp() ? SITE_BASE + rel : `./${rel}`;
}

/** 需要系统接管的事（下载安装包、开外部链接）：App 里交给原生，网页里直接跳 */
function openExternal(url) {
  try {
    if (window.LTNative && window.LTNative.openExternal) {
      window.LTNative.openExternal(url);
      return;
    }
  } catch {}
  location.href = url;
}

/** 调原生桥：网页版里没有 LTNative，静默什么都不做 */
function nativeCall(fn, ...args) {
  try {
    const n = window.LTNative;
    if (n && typeof n[fn] === 'function') return n[fn](...args);
  } catch {}
  return undefined;
}

/** 安卓前台服务是否在跑（跑着就说明熄屏/切后台也能保持连接） */
function nativeKeepAlive() {
  try {
    return !!(window.LTNative && window.LTNative.isKeepAlive && window.LTNative.isKeepAlive());
  } catch {
    return false;
  }
}

/** 把 v0.8.2 这种版本号变成可比较的数字 */
function versionNum(v) {
  const m = String(v || '')
    .replace(/^v/i, '')
    .match(/(\d+)\.(\d+)\.(\d+)/);
  if (!m) return 0;
  return Number(m[1]) * 10000 + Number(m[2]) * 100 + Number(m[3]);
}

/** 检查有没有新的 APK。网页版不需要——刷新页面就是最新 */
async function checkApkUpdate(manual) {
  if (!isInApp()) {
    if (manual) toast('网页版刷新页面就是最新，不需要更新包', 4000);
    return;
  }
  try {
    const res = await fetch(updateInfoUrl(), { cache: 'no-store' });
    const ctype = (res.headers.get('content-type') || '').toLowerCase();
    if (!res.ok || !ctype.includes('json')) {
      throw new Error('没找到 version.json（发版时忘了传？）');
    }
    let info;
    try {
      info = await res.json();
    } catch {
      throw new Error('version.json 内容不是合法 JSON');
    }
    const remote = String(info.version || '').trim();
    if (!remote) throw new Error('version.json 里没有 version 字段');
    // 只有比当前版本高才提示，避免服务器还没更新时提示"降级"
    if (versionNum(remote) <= versionNum(VERSION)) {
      if (manual) toast(`已经是最新版（${VERSION}）`);
      return;
    }
    const url = new URL(info.apk || './download/listen-together.apk', SITE_BASE).href;
    S.apkUrl = url;
    const note = String(info.note || '').trim();
    const bar = $('#updateBar');
    const text = $('#updateText');
    const btn = $('#btnReload');
    if (bar && text) {
      text.textContent = note ? `新版本 ${remote}：${note}` : `新版本 ${remote} 可下载`;
      if (btn) btn.textContent = '下载更新';
      bar.hidden = false;
    }
    if (manual) {
      toast(note ? `新版本 ${remote}：${note}` : `发现新版本 ${remote}，点底部按钮下载`, 8000);
    }
  } catch (err) {
    if (manual) toast('检查更新失败：' + (err.message || err), 6000);
  }
}

/** 启动后问一下服务器上是哪个版本，比自己新就弹提示 */
async function checkUpdate() {
  try {
    const res = await fetch(`./index.html?t=${Date.now()}`, { cache: 'no-store' });
    if (res.ok) {
      const html = await res.text();
      const m = html.match(/name="app-version"\s+content="([^"]+)"/);
      const remote = m ? m[1].trim() : '';
      if (remote && remote !== VERSION) {
        const bar = $('#updateBar');
        const text = $('#updateText');
        if (bar && text) {
          text.textContent = `有新版本 ${remote}`;
          bar.hidden = false;
        }
      }
    }
  } catch {
    // 离线或网络不通，静默跳过
  }
  // App 里再顺便看看有没有新的安装包
  checkApkUpdate(false);
}

/* ------------------------------------------------------------------ 工具 */
function toast(text, ms = 2600) {
  const el = $('#toast');
  // 设置窗口是模态 <dialog>（在 top layer），普通层级的 toast 会被它盖住 → 把 toast 挪进 dialog 里
  const dlg = document.querySelector('dialog[open]');
  const host = dlg || document.body;
  if (el.parentElement !== host) host.appendChild(el);
  el.textContent = text;
  el.hidden = false;
  clearTimeout(toast._t);
  toast._t = setTimeout(() => {
    el.hidden = true;
    if (el.parentElement !== document.body) document.body.appendChild(el);
  }, ms);
}

function setStatus(kind, text) {
  const box = $('#status');
  box.dataset.s = kind;
  $('#statusText').textContent = text;
  updateHints();
}

function updateHints() {
  const connected = S.peer && S.peer.isOpen;
  const who = S.peerName || '对方';
  $('#peerHint').textContent = connected ? `${who} · ${S.peerTracks.size} 首` : '';
  $('#chatHint').textContent = connected ? `${who} 已连接` : '对方不在线时，消息会先存在本地';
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
  S.hadPeer = false;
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
    // 断线后信令自己重连回来（mqtt.js 每 2.5 秒试一次）→ 重新握手
    link.addEventListener('ready', () => {
      if (S.stopped) return;
      if (S.mqtt !== link) return;
      if (S.peer && S.peer.isOpen) return;
      sayHello();
      setStatus('waiting', `把房间码和口令发给对方，等他进来 · 信令 ${link.onlineCount()}/${link.brokers.length} 在线`);
    });
    await link.connect();
    S.mqtt = link;
    try {
      localStorage.setItem('lt-was-connected', '1'); // 下次打开自动连回这个房间
    } catch {}
    nativeCall('setKeepAlive', true); // 安卓：开前台服务，熄屏/切后台连接不断
    setStatus('waiting', `把房间码和口令发给对方，等他进来 · 信令 ${link.onlineCount()}/${link.brokers.length} 在线`);
    await sayHello();
    startRetryLoop(); // 不在连接状态时，每隔几秒继续喊 hello
    updateTopbar();
  } catch (err) {
    setStatus('error', '连接失败');
    toast(err.message || '连接失败');
  }
}

/** 顶栏状态：未连 → 输入房间码；等待对方 → 显示断开；连上对方 → 收起输入，换成功通按钮 */
function updateTopbar() {
  const linked = !!S.mqtt;
  const peerOpen = !!(S.peer && S.peer.isOpen);
  const hideInputs = linked && peerOpen;
  ['#roomCode', '#pin'].forEach((sel) => {
    const el = $(sel);
    if (el) el.hidden = hideInputs;
  });
  const con = $('#btnConnect');
  if (con) con.hidden = linked;
  const dis = $('#btnDisconnect');
  if (dis) dis.hidden = !linked;
}

async function sayHello() {
  if (!S.mqtt) return;
  S.lastHelloAt = Date.now();
  try {
    await S.mqtt.publish({ t: 'hello', at: Date.now(), mobile: S.mobile, name: S.name || '' });
  } catch {}
}

function disconnect() {
  S.stopped = true;
  try {
    localStorage.setItem('lt-was-connected', '0'); // 用户主动断开 → 下次打开不自动连
  } catch {}
  try {
    S.mqtt && S.mqtt.publish({ t: 'bye' }).catch(() => {});
  } catch {}
  const mqtt = S.mqtt;
  S.mqtt = null;
  setTimeout(() => mqtt && mqtt.close(), 200);
  nativeCall('setKeepAlive', false);
  nativeCall('cancelCall');
  nativeCall('clearMessages');
  stopRetryLoop();
  clearTimeout(armConnectWatchdog._t);

  teardownPeer();
  S.peerTracks.clear();
  S.samples = [];
  S.offset = 0;
  S.authState = null;
  endCall(false);
  S.isHost = true; // 回到单机：自己就是发起方，下一首 / 自动播放才不会有问题
  setStatus('idle', '未连接');
  renderPeer();
  updateTopbar();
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
    S.peerName = String(msg.name || '').slice(0, 12);
    updateHints();
    // 已经连上 / 正在握手：不再重复握手，也不回 hello（避免两边互相刷 hello）
    if (S.peer) return;
    if (Date.now() - S.lastHelloAt > 1500) sayHello();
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
    toast('连接超时，正在自动重试…', 3000);
    onPeerDown(); // 拆掉这次失败的连接，交给重连循环继续试
  }, 20000);
}

function bindPeer(peer) {
  peer.addEventListener('open', () => {
    if (peer !== S.peer) return;
    S.reconnect = 0;
    S.hadPeer = true;
    S.lastRecvAt = performance.now();
    setStatus('connected', '已连接');
    sendLib();
    sendHistory();
    updateHints();
    startPing(); // 两边都测，这样发起方也能看到 RTT
    startAnchorLoop();
    updateCallUI();
    reattachCall(peer);
    if (S.isHost) broadcastQueue();
    schedulePrefetch(2000);
    // 重连后自动接着传：先续上没传完的那首，再继续队列
    if (S.batch && S.batch.paused) {
      S.batch.paused = false;
      toast('已重连，继续传歌', 3000);
      acquireWakeLock();
      resumeFetch();
    }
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
  peer.addEventListener('track', () => {
    // 只有通话中（发起方在呼叫也算）才把对方的声音/画面放出来；
    // 响铃中先不播，等用户点「接听」
    if (S.callMode === 'active' || S.callMode === 'calling') {
      attachRemoteMedia();
      if (S.callMode === 'active') {
        toast(S.peer.remoteStream.getVideoTracks().length ? '对方已打开视频' : '对方已接入语音', 2200);
      }
    }
  });
}

function onPeerDown() {
  S.reconnect += 1;
  endCall(false);
  // 传输被掐断：把已经收到的部分存起来，重连后接着传
  if (S.incoming) {
    S.partial = S.incoming;
    S.incoming = null;
  }
  if (S.batch) S.batch.paused = true;
  teardownPeer();
  if (S.stopped || !S.mqtt) return;
  setStatus('reconnecting', `连接断开，正在重连…（第 ${S.reconnect} 次）`);
  // 马上喊一声；之后 startRetryLoop 每隔几秒继续喊，直到连上为止（不设上限）
  setTimeout(() => {
    if (!S.stopped && S.mqtt && !S.peer) sayHello();
  }, 400);
}

/** 不在连接状态时，每隔几秒喊一次 hello，直到对方应答 */
let retryTimer = null;
function startRetryLoop() {
  stopRetryLoop();
  retryTimer = setInterval(() => {
    if (S.stopped || !S.mqtt) return;
    if (S.peer) return; // 有连接对象（正在握手或已连上）就别打扰
    sayHello();
  }, 3500);
}
function stopRetryLoop() {
  if (retryTimer) clearInterval(retryTimer);
  retryTimer = null;
}

function startPing() {
  stopPing();
  S.lastRecvAt = performance.now();
  S.pingTimer = setInterval(() => {
    if (!S.peer || !S.peer.isOpen) return;
    // 对方 15 秒连一个 pong 都没有 → 这个连接其实已经死了（半开），主动重建
    if (S.lastRecvAt && performance.now() - S.lastRecvAt > 15000) {
      toast('连接没有响应，正在重连…', 2500);
      onPeerDown();
      return;
    }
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
  S.lastRecvAt = performance.now();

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
      onWant(msg.hash, msg.from || 0);
      break;
    case 'busy':
      // 对方正在传别的，等一会儿再要
      setTimeout(() => {
        if (S.peer && S.peer.isOpen && !S.incoming) {
          S.peer.sendJson({ t: 'want', hash: msg.hash, from: msg.from || 0 });
        }
      }, 1200);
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
      if (S.batch) {
        // 对方那边也没这首（可能已删），跳过继续
        S.batch.skipped += 1;
        setTimeout(pumpFetch, 200);
      } else {
        toast('对方那边没有这首歌');
      }
      break;
    case 'queue':
      applyQueue(msg.list, msg.mode, msg.index);
      break;
    case 'q-add':
      if (S.isHost) addToQueue(msg.hash);
      break;
    case 'q-add-many':
      if (S.isHost) {
        const r = queueAppend(msg.list || []);
        renderQueue();
        broadcastQueue();
        toast(`对方把 ${r.added} 首加进了播放列表`, 3000);
      }
      break;
    case 'q-next-add':
      if (S.isHost) {
        queueInsertNext(msg.hash);
        toast('对方把一首歌排到了下一首', 2500);
      }
      break;
    case 'q-reorder':
      if (S.isHost && Array.isArray(msg.list) && msg.list.length === S.queue.length) {
        const curHash = S.queue[S.queueIndex];
        S.queue = msg.list.slice();
        S.queueIndex = Math.max(0, S.queue.indexOf(curHash));
        broadcastQueue();
      }
      break;
    case 'q-del':
      if (S.isHost) removeFromQueue(msg.hash);
      break;
    case 'q-mode':
      if (S.isHost) applyMode(msg.mode);
      break;
    case 'next':
      if (S.isHost) nextTrack(false);
      break;
    case 'prev':
      if (S.isHost) prevTrack();
      break;
    case 'call-invite':
      onCallInvite(msg);
      break;
    case 'call-accept':
      onCallAccept();
      break;
    case 'call-reject':
      onCallReject();
      break;
    case 'call-end':
      toast('对方挂断了', 2200);
      endCall(false);
      break;
    case 'cam':
      if (S.callMode === 'active' || S.callMode === 'calling') showVideoOff(!msg.on);
      break;
    case 'bye':
      toast('对方离开了');
      endCall(false); // 对方走了：振铃 / 通话都要停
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
    folder: t.folder || '',
  }));
  S.peer.sendJson({ t: 'lib', tracks });
}

const AUDIO_RE = /\.(mp3|m4a|aac|flac|wav|ogg|opus|wma|ape|alac)$/i;

function isAudioFile(file) {
  if (file.type && file.type.startsWith('audio/')) return true;
  return AUDIO_RE.test(file.name);
}

function mimeOf(name) {
  const ext = (name.split('.').pop() || '').toLowerCase();
  const map = {
    mp3: 'audio/mpeg', m4a: 'audio/mp4', aac: 'audio/aac', flac: 'audio/flac',
    wav: 'audio/wav', ogg: 'audio/ogg', opus: 'audio/ogg', wma: 'audio/x-ms-wma', ape: 'audio/x-ape',
  };
  return map[ext] || 'audio/mpeg';
}


/** 把专辑封面缩成小图（否则一张 500KB 的图存进曲库太浪费） */
async function makeCoverDataUrl(blob, max = 320) {
  const url = URL.createObjectURL(blob);
  try {
    const img = await new Promise((resolve, reject) => {
      const i = new Image();
      i.onload = () => resolve(i);
      i.onerror = () => reject(new Error('封面解码失败'));
      i.src = url;
    });
    const nw = img.naturalWidth || max;
    const nh = img.naturalHeight || max;
    const scale = Math.min(1, max / Math.max(nw, nh));
    const w = Math.max(1, Math.round(nw * scale));
    const h = Math.max(1, Math.round(nh * scale));
    const canvas = document.createElement('canvas');
    canvas.width = w;
    canvas.height = h;
    canvas.getContext('2d').drawImage(img, 0, 0, w, h);
    return canvas.toDataURL('image/jpeg', 0.82);
  } catch {
    return '';
  } finally {
    URL.revokeObjectURL(url);
  }
}

/** 取封面存成 data URL；取不到就返回空字符串 */
async function readCover(file) {
  try {
    const art = await extractCoverBlob(file);
    if (!art) return '';
    return await makeCoverDataUrl(art);
  } catch {
    return '';
  }
}

async function importOne(file, folder) {
  if (!isAudioFile(file)) return 'skip';
  const hash = await fileId(file);
  if (S.tracks.has(hash)) return 'dup';
  const duration = await probeDuration(file);
  const cover = await readCover(file);
  const track = {
    hash,
    name: file.name,
    size: file.size,
    type: file.type || mimeOf(file.name),
    duration,
    folder: folder || '',
    cover,
    addingAt: Date.now(),
    blob: file,
  };
  try {
    await store.putTrack(track);
    S.tracks.set(hash, track);
    return 'added';
  } catch (err) {
    console.warn(err);
    const msg = String((err && (err.name + err.message)) || '');
    if (/quota|QuotaExceeded|storage/i.test(msg)) return 'quota';
    return 'fail';
  }
}

async function importEntries(entries) {
  if (!entries.length) return;
  const total = entries.length;
  let added = 0;
  let skipped = 0;
  let failed = 0;
  let quotaAt = 0;
  let i = 0;
  for (const item of entries) {
    i++;
    if (total > 1) showTransfer(`导入 ${i}/${total} · ${item.file.name}`, i / total);
    const r = await importOne(item.file, item.folder);
    if (r === 'added') added++;
    else if (r === 'quota') {
      quotaAt = i;
      break;
    } else if (r === 'fail') failed++;
    else skipped++;
  }
  hideTransfer();
  renderTracks();
  sendLib();
  if (quotaAt) {
    toast(`存储空间不足，导入到第 ${quotaAt} 个文件就停了（已存入 ${added} 首）`, 8000);
    return;
  }
  if (total > 1) {
    const parts = [`新增 ${added} 首`];
    if (skipped) parts.push(`跳过 ${skipped} 首`);
    if (failed) parts.push(`失败 ${failed} 首`);
    toast(`导入完成：${parts.join('，')}`, 4000);
  } else if (failed) {
    toast('保存失败，可能是设备存储不够', 4000);
  }
}

async function importFiles(files) {
  await importEntries([...files].map((file) => ({ file, folder: '' })));
}

/** 整个文件夹：保留子文件夹作为分类 */
async function importFolderFiles(fileList) {
  const files = [...fileList];
  if (!files.length) return;
  const paths = files.map((f) => f.webkitRelativePath || f.name);
  const root = commonRoot(paths);
  await importEntries(files.map((f, i) => ({ file: f, folder: folderOf(paths[i], root) })));
}

/** 压缩包：在前端解开，按包内目录分好类再导入 */
async function importZipFile(file) {
  if (!file) return;
  if (typeof DecompressionStream !== 'function' && !(window.pako && window.pako.inflateRaw)) {
    return toast('这台设备的浏览器不支持解压，请改用「文件夹」导入', 5000);
  }
  let zip;
  try {
    zip = await readZipDirectory(file);
  } catch (err) {
    return toast('读取压缩包失败：' + (err.message || err), 7000);
  }
  const audioEntries = zip.entries.filter((e) => AUDIO_RE.test(e.name));
  if (!audioEntries.length) return toast('压缩包里没找到音频文件', 4000);
  const root = commonRoot(zip.entries.map((e) => e.name));

  // 先算一下解压后要占多少空间，跟设备剩余空间比一比
  const need = audioEntries.reduce((sum, e) => sum + (e.usize || e.csize || 0), 0);
  let free = null;
  try {
    if (navigator.storage && navigator.storage.estimate) {
      const est = await navigator.storage.estimate();
      free = (est.quota || 0) - (est.usage || 0);
    }
  } catch {}
  if (free != null && need > free) {
    toast(
      `这个包解压后约 ${humanSize(need)}，设备只剩约 ${humanSize(free)} 可用，可能存不下`,
      6000
    );
  } else if (file.size > 600 * 1024 * 1024) {
    toast(`这个包 ${humanSize(file.size)}，边解压边导入，需要点时间`, 5000);
  }

  let added = 0;
  let dup = 0;
  let badZip = 0; // 解压失败
  let badStore = 0; // 存不下（其他原因）
  let quotaAt = 0; // 存储满时停在第几首
  let firstErr = '';
  let done = 0;
  // 一条一条处理：解压一条就存一条，立刻释放，避免整包占内存
  for (const entry of audioEntries) {
    done++;
    showTransfer(`解压导入 ${done}/${audioEntries.length}`, done / audioEntries.length);
    let blob;
    try {
      blob = await readZipEntry(zip, entry);
    } catch (err) {
      badZip++;
      if (!firstErr) firstErr = err.message || String(err);
      console.warn('解压失败', entry.name, err);
      continue;
    }
    try {
      const name = entry.name.split('/').pop();
      const f = new File([blob], name, { type: mimeOf(name) });
      const r = await importOne(f, folderOf(entry.name, root));
      if (r === 'added') added++;
      else if (r === 'dup') dup++;
      else if (r === 'quota') {
        quotaAt = done;
        break; // 空间不够就别再试了，再试也是白试
      } else if (r === 'fail') {
        badStore++;
        if (!firstErr) firstErr = '保存失败';
      }
    } catch (err) {
      badStore++;
      if (!firstErr) firstErr = err.message || String(err);
    }
  }
  hideTransfer();
  renderTracks();
  sendLib();

  if (quotaAt) {
    toast(
      `存储空间不足，导入到第 ${quotaAt} 首就停了（已存入 ${added} 首）。` +
        `请先删掉一些歌，或把这个包拆小分批导入`,
      9000
    );
    return;
  }
  const parts = [];
  if (added) parts.push(`新增 ${added} 首`);
  if (dup) parts.push(`已有 ${dup} 首`);
  if (badZip) parts.push(`解压失败 ${badZip} 首`);
  if (badStore) parts.push(`存不下 ${badStore} 首`);
  if (!parts.length) parts.push('没有变化');
  console.log('压缩包导入结果', { added, dup, badZip, badStore, firstErr });
  toast(`压缩包导入：${parts.join('，')}${firstErr ? `（${firstErr}）` : ''}`, 9000);
}

function onWant(hash, from) {
  if (!S.peer || !S.peer.isOpen) return;
  const t = S.tracks.get(hash);
  if (!t) {
    S.peer.sendJson({ t: 'no-track', hash });
    return;
  }
  if (S.sending) {
    // 对端会等不到就一直重试，这里明确回一句
    S.peer.sendJson({ t: 'busy', hash });
    return;
  }
  const CHUNK = 64 * 1024;
  const start = Math.max(0, Math.floor((from || 0) / CHUNK) * CHUNK);
  S.sending = { hash, from: start };
  const label = start ? `续传 ${t.name}（从 ${humanSize(start)} 起）` : `正在发送 ${t.name}`;
  showTransfer(label, 0);
  sendFile(
    S.peer,
    t.blob,
    t,
    (p) => setTransfer(p, `发送中 ${t.name} ${Math.round(p * 100)}%`),
    start
  )
    .then(() => toast('发送完成'))
    .catch((err) => toast('发送失败：' + (err.message || err)))
    .finally(() => {
      S.sending = null;
      hideTransfer();
    });
}

function onFileStart(msg) {
  const from = msg.from || 0;
  // 断点续传：同一首、且对方确实从中间开始发，就接着拼
  const partial = S.partial && S.partial.hash === msg.hash && from > 0 ? S.partial : null;
  S.incoming = {
    hash: msg.hash,
    name: msg.name,
    size: msg.size || 0,
    mime: msg.mime || 'audio/mpeg',
    chunks: partial ? partial.chunks : [],
    received: partial ? partial.received : 0,
  };
  S.partial = null;
  const tip = partial
    ? `续传 ${msg.name}（已有 ${humanSize(partial.received)}）`
    : `正在接收 ${msg.name}`;
  showTransfer(tip, 0);
}

function onBinary(bytes) {
  S.lastRecvAt = performance.now();
  const inc = S.incoming;
  if (!inc) return;
  const frame = parseFrame(bytes);
  if (!frame) return;
  inc.chunks.push(frame.data);
  inc.received += frame.data.byteLength;

  const b = S.batch;
  if (b) {
    // 每 250ms 刷一次，别让文件块把界面刷爆
    const now = Date.now();
    if (!b.lastPaint || now - b.lastPaint > 250) {
      b.lastPaint = now;
      const p = Math.min(1, (b.bytesDone + inc.received) / Math.max(1, b.bytesTotal));
      setTransfer(p, batchSummary());
    }
    return;
  }
  const p = inc.size ? Math.min(1, inc.received / inc.size) : 0;
  setTransfer(p, `接收中 ${inc.name} ${Math.round(p * 100)}%`);
}

async function onFileEnd() {
  const inc = S.incoming;
  if (!inc) return;
  S.incoming = null;
  const b = S.batch;
  if (b) {
    b.done += 1;
    b.bytesDone += inc.size || 0;
    setTransfer(1, batchSummary());
  } else {
    hideTransfer();
  }

  const blob = new Blob(inc.chunks, { type: inc.mime });
  const id = await fileId(blob);
  if (id !== inc.hash) {
    // 校验没过：批量里自动重试一次，再失败就跳过
    if (b && !b.retried.has(inc.hash)) {
      b.retried.add(inc.hash);
      b.done -= 1; // 这次不算完成
      b.bytesDone -= inc.size || 0;
      S.fetchQueue.unshift(inc.hash);
      toast(`${inc.name} 校验没对上，重试一次`, 3000);
    } else {
      if (b) b.skipped += 1;
      toast(`${inc.name} 校验失败，已跳过`, 3000);
    }
    setTimeout(pumpFetch, 300);
    return;
  }
  const duration = await probeDuration(blob);
  const cover = await readCover(blob);
  const track = {
    hash: id,
    name: inc.name,
    size: blob.size,
    type: inc.mime,
    duration,
    cover,
    folder: (S.peerTracks.get(id) || {}).folder || '',
    blob,
  };
  try {
    await store.putTrack(track);
    S.tracks.set(id, track);
    renderTracks();
    sendLib();
    toast(`收到：${inc.name}`);
    schedulePrefetch(400); // 这首到了 → 继续看后面还缺哪几首
    maybeEvict(); // 存完检查一下空间，快满就清旧的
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
  setTimeout(pumpFetch, 300);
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
  schedulePrefetch(2000); // 当前这首开始放之后，提前把接下来三首拉下来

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
  ensureQueueFor(hash);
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
  // 累计听歌时长（只在真的在放的时候）
  const nowMs = Date.now();
  if (S.lastStatAt && !S.audio.paused && S.currentHash) {
    const dt = Math.min(2, (nowMs - S.lastStatAt) / 1000);
    if (dt > 0) {
      S.stats.seconds += dt;
      dayStats().seconds += dt;
    }
  }
  S.lastStatAt = nowMs;
  if (nowMs - S.lastStatSave > 15000) saveStats();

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

/* ------------------------------------------------------------------ 通话时压低音乐 */
// iPhone 的 Safari 会忽略 audio.volume，所以走 Web Audio 的增益节点。
// 代价：音频被接管到网页混音里，极端情况下后台播放会受影响——所以给了开关。
let audioCtx = null;
let gainNode = null;
let duckReady = false;

function ensureDuckGraph() {
  if (duckReady) return true;
  if (!S.audio) return false;
  const AC = window.AudioContext || window.webkitAudioContext;
  if (!AC) return false;
  try {
    audioCtx = new AC();
    const src = audioCtx.createMediaElementSource(S.audio);
    gainNode = audioCtx.createGain();
    gainNode.gain.value = 1;
    src.connect(gainNode);
    gainNode.connect(audioCtx.destination);
    duckReady = true;
    return true;
  } catch (err) {
    console.warn('无法建立音量控制', err);
    duckReady = false;
    return false;
  }
}

function setDuck(on) {
  const v = on ? 0.2 : 1;
  if (!on && !duckReady) {
    try {
      S.audio.volume = 1;
    } catch {}
    return;
  }
  if (ensureDuckGraph()) {
    try {
      if (audioCtx.state === 'suspended') audioCtx.resume().catch(() => {});
      gainNode.gain.setTargetAtTime(v, audioCtx.currentTime, 0.06);
    } catch {
      if (gainNode) gainNode.gain.value = v;
    }
    try {
      S.audio.volume = 1; // 交给增益节点，避免双重衰减
    } catch {}
  } else {
    try {
      S.audio.volume = v;
    } catch {}
  }
}

/** 必须在用户点击的调用链里执行，否则 iOS 会建一个永远挂起的音频上下文 */
async function primeDuck() {
  if (!S.duckEnabled) return false;
  if (!ensureDuckGraph()) return false;
  try {
    if (audioCtx.state !== 'running') await audioCtx.resume();
  } catch {}
  return audioCtx.state === 'running';
}

function applyDuckForCall() {
  const shouldDuck = S.duckEnabled && (S.callMode === 'active' || S.callMode === 'ringing');
  setDuck(shouldDuck);
}

/* ------------------------------------------------------------------ 设置 / 记录 */
const pad2 = (n) => String(n).padStart(2, '0');
function dateKey(d = new Date()) {
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
}
function fmtDur(sec) {
  sec = Math.max(0, Math.round(sec || 0));
  if (sec < 60) return '不到 1 分';
  const h = Math.floor(sec / 3600);
  const m = Math.round((sec % 3600) / 60);
  return h ? `${h} 小时 ${m} 分` : `${m} 分`;
}
function dayStats(k = dateKey()) {
  if (!S.stats.days[k]) S.stats.days[k] = { songs: 0, seconds: 0 };
  return S.stats.days[k];
}
function loadStats() {
  try {
    const raw = JSON.parse(localStorage.getItem('lt-stats') || 'null');
    if (raw && typeof raw === 'object') {
      S.stats = { songs: raw.songs || 0, seconds: raw.seconds || 0, days: raw.days || {} };
    }
  } catch {}
}
function saveStats() {
  try {
    localStorage.setItem('lt-stats', JSON.stringify(S.stats));
    S.lastStatSave = Date.now();
  } catch {}
}

function updateSettingsView() {
  const box = $('#dlgSettings');
  if (!box) return;
  const total = [...S.tracks.values()].reduce((a, t) => a + (t.size || 0), 0);
  const lib = $('#statLib');
  if (lib) {
    lib.textContent = `${S.tracks.size} 首 · ${humanSize(total)}`;
    // 顺便把设备剩余空间也报出来，导入前心里有数
    try {
      navigator.storage
        .estimate()
        .then((est) => {
          const free = (est.quota || 0) - (est.usage || 0);
          if (free > 0) {
            lib.textContent = `${S.tracks.size} 首 · ${humanSize(total)} · 可用 ${humanSize(free)}`;
          }
        })
        .catch(() => {});
    } catch {}
  }
  const dupEl = $('#statDup');
  const verEl = $('#statVer');
  if (verEl) verEl.textContent = VERSION + (isInApp() ? ' · App' : ' · 网页');
  if (dupEl) {
    const groups = findDuplicates();
    const extra = groups.reduce((n, g) => n + g.length - 1, 0);
    dupEl.textContent = extra ? `${groups.length} 组，多出 ${extra} 首` : '没有';
  }
  const today = dayStats();
  if ($('#statToday')) $('#statToday').textContent = `${today.songs} 首 · ${fmtDur(today.seconds)}`;
  if ($('#statTotal')) $('#statTotal').textContent = `${S.stats.songs} 首 · ${fmtDur(S.stats.seconds)}`;
  if ($('#peerNameText')) $('#peerNameText').textContent = S.peerName || '（还没连上）';
}

/** 安卓壳专属：后台保活 / 通知的状态显示与按钮（网页版整块隐藏） */
function updateNativeBox() {
  const box = $('#nativeBox');
  if (!box) return;
  box.hidden = !isInApp();
  if (!isInApp()) return;
  const notif = nativeCall('notificationsAllowed') !== false;
  const battery = nativeCall('ignoringBattery') === true;
  const fs = nativeCall('canFullScreen') !== false;
  const help = $('#nativeHelp');
  if (help) {
    help.textContent =
      '连接时会自动开一个前台服务，熄屏、切到别的 App 也不掉线。' +
      `通知权限：${notif ? '已开 ✓' : '未开'} · 电池白名单：${battery ? '已加 ✓' : '未加'} · 锁屏来电：${fs ? '已开 ✓' : '未开'}`;
  }
}

/** 读当前可用的摄像头 / 麦克风列表，填进设置里的下拉框 */
async function refreshDeviceList() {
  const camSel = $('#camDevice');
  const micSel = $('#micDevice');
  if (!camSel || !micSel) return;
  const hint = $('#deviceHint');
  try {
    if (!navigator.mediaDevices || !navigator.mediaDevices.enumerateDevices) {
      if (hint) hint.textContent = '这台设备的浏览器不支持选择设备';
      return;
    }
    const devs = await navigator.mediaDevices.enumerateDevices();
    const fill = (sel, kind, preferred, defLabel, prefix) => {
      const list = devs.filter((d) => d.kind === kind);
      sel.innerHTML = '';
      const auto = document.createElement('option');
      auto.value = '';
      auto.textContent = defLabel;
      sel.appendChild(auto);
      const seen = new Set();
      list.forEach((d, i) => {
        if (!d.deviceId || seen.has(d.deviceId)) return;
        seen.add(d.deviceId);
        const o = document.createElement('option');
        o.value = d.deviceId;
        o.textContent = d.label || `${prefix} ${i + 1}`;
        sel.appendChild(o);
      });
      if (preferred && !seen.has(preferred)) {
        const o = document.createElement('option');
        o.value = preferred;
        o.textContent = `${prefix}（之前选的·现在找不到）`;
        sel.appendChild(o);
      }
      sel.value = preferred || '';
    };
    fill(camSel, 'videoinput', S.camDeviceId || '', '系统默认', '摄像头');
    fill(micSel, 'audioinput', S.micDeviceId || '', '系统默认', '麦克风');
    if (hint) {
      const labelled = devs.some((d) => d.kind === 'videoinput' && d.label);
      hint.textContent = labelled
        ? '选好之后，下次开始语音 / 视频通话时生效。'
        : '看不到设备名字？先随便打一通视频 / 语音通话授权，回来再点「刷新设备列表」就能看到名字了。';
    }
  } catch (err) {
    if (hint) hint.textContent = '读设备列表失败：' + (err && err.message ? err.message : err);
  }
}

function openSettings() {
  const input = $('#nameInput');
  if (input) input.value = S.name || '';
  const duck = $('#optDuck');
  if (duck) duck.checked = !!S.duckEnabled;
  const sound = $('#optSound');
  if (sound) sound.checked = !!S.soundOn;
  const pf = $('#optPrefetch');
  if (pf) pf.checked = !!S.autoPrefetch;
  const ac = $('#optAutoConnect');
  if (ac) ac.checked = !!S.autoConnect;
  updateSettingsView();
  updateNativeBox();
  refreshDeviceList();
  const dlg = $('#dlgSettings');
  if (dlg && dlg.showModal) {
    try {
      dlg.showModal();
    } catch {}
  } else if (dlg) {
    dlg.setAttribute('open', '');
  }
}

function saveName() {
  const v = ($('#nameInput').value || '').trim().slice(0, 12);
  S.name = v;
  try {
    localStorage.setItem('lt-name', v);
  } catch {}
  if (S.mqtt) sayHello(); // 把新名字告诉对方
  toast(v ? `名字已设为「${v}」` : '名字已清空');
  updateSettingsView();
}

async function clearLibrary() {
  if (!S.tracks.size) return toast('本地曲库已经是空的');
  if (!confirm(`删除本地 ${S.tracks.size} 首歌？删了就没了。`)) return;
  await store.clearTracks();
  S.tracks.clear();
  S.queue = [];
  S.queueIndex = -1;
  S.currentHash = '';
  try {
    S.audio.pause();
    S.audio.removeAttribute('src');
  } catch {}
  renderTracks();
  renderQueue();
  renderNow(null);
  sendLib();
  broadcastQueue();
  updateSettingsView();
  toast('本地曲库已清空');
}

function downloadText(filename, text) {
  const blob = new Blob([text], { type: 'text/plain;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  a.style.display = 'none';
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 5000);
}

function exportChat() {
  if (!S.chat.length) return toast('还没有聊天记录');
  const head =
    `一起听 · 聊天记录\n` +
    `导出时间：${new Date().toLocaleString('zh-CN')}\n` +
    `共 ${S.chat.length} 条\n\n`;
  const body = S.chat
    .map((m) => {
      const d = new Date(m.ts || Date.now());
      const t = `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
      return `[${t}] ${m.mine ? S.name || '我' : S.peerName || '对方'}：${m.text}`;
    })
    .join('\n');
  downloadText(`一起听聊天_${dateKey()}.txt`, head + body);
  toast('已导出到下载文件夹');
}

/* ------------------------------------------------------------------ 沉浸模式 */
function openImmerse() {
  const el = $('#immerse');
  if (!el) return;
  el.classList.remove('in');
  el.hidden = false;
  syncImmerse();
  void el.offsetWidth; // 强制回流，否则过渡不会触发，唱片不会滑出来
  el.classList.add('in');
  console.log('沉浸模式打开');
}

function closeImmerse() {
  const el = $('#immerse');
  if (!el) return;
  el.classList.remove('in');
  setTimeout(() => {
    el.hidden = true;
  }, 420);
}

function syncImmerse() {
  const el = $('#immerse');
  if (!el || el.hidden) return;
  const track = S.tracks.get(S.currentHash);
  const title = $('#immTitle');
  const sub = $('#immSub');
  if (title) title.textContent = track ? track.name : '还没有在放歌';
  if (sub) {
    sub.textContent = track
      ? `${humanSize(track.size)} · ${fmtTime(track.duration || 0)}`
      : '横过来，像把唱片从封套里抽出来';
  }

  const dur = S.audio.duration || (track && track.duration) || 0;
  const cur = S.audio.currentTime || 0;
  if ($('#immCur')) $('#immCur').textContent = fmtTime(cur);
  if ($('#immDur')) $('#immDur').textContent = fmtTime(dur);
  if (dur > 0 && document.activeElement !== $('#immSeek')) {
    $('#immSeek').value = String(Math.round((cur / dur) * 1000));
  }

  const playing = !S.audio.paused;
  if ($('#immToggle')) $('#immToggle').textContent = playing ? '❚❚' : '▶';
  const vinyl = $('#vinyl');
  if (vinyl) vinyl.classList.toggle('playing', playing);
}

/* ------------------------------------------------------------------ 消息提醒 */
let beepCtx = null;
let unread = 0;

function ensureBeepCtx() {
  if (beepCtx) return beepCtx;
  const AC = window.AudioContext || window.webkitAudioContext;
  if (!AC) return null;
  try {
    beepCtx = new AC();
  } catch {
    return null;
  }
  return beepCtx;
}

/** 两声短提示音。直接连到输出，所以通话降音时它仍然是原音量 */
function beep() {
  if (!S.soundOn) return;
  const ctx = ensureBeepCtx();
  if (!ctx) return;
  if (ctx.state === 'suspended') ctx.resume().catch(() => {});
  const t0 = ctx.currentTime + 0.01;
  // 两段音：880Hz 提示，1320Hz 收尾；每段再叠一个高八度泛音，听着更清脆
  const tones = [
    { f: 880, at: 0, dur: 0.15 },
    { f: 1320, at: 0.17, dur: 0.2 },
  ];
  for (const tone of tones) {
    try {
      const at = t0 + tone.at;
      const main = ctx.createOscillator();
      const gain = ctx.createGain();
      main.type = 'triangle';
      main.frequency.value = tone.f;
      gain.gain.setValueAtTime(0.0001, at);
      gain.gain.exponentialRampToValueAtTime(0.5, at + 0.015);
      gain.gain.exponentialRampToValueAtTime(0.0001, at + tone.dur);

      const shine = ctx.createOscillator();
      const shineGain = ctx.createGain();
      shine.type = 'sine';
      shine.frequency.value = tone.f * 2;
      shineGain.gain.setValueAtTime(0.0001, at);
      shineGain.gain.exponentialRampToValueAtTime(0.14, at + 0.015);
      shineGain.gain.exponentialRampToValueAtTime(0.0001, at + tone.dur);

      main.connect(gain);
      gain.connect(ctx.destination);
      shine.connect(shineGain);
      shineGain.connect(ctx.destination);

      main.start(at);
      main.stop(at + tone.dur + 0.02);
      shine.start(at);
      shine.stop(at + tone.dur + 0.02);
    } catch {}
  }
}

function updateUnreadUI() {
  document.title = (unread ? `(${unread}) ` : '') + `一起听 ${VERSION}`;
  const hint = $('#chatHint');
  if (hint && unread) hint.textContent = `${unread} 条新消息`;
  else if (hint) updateHints();
}

function markUnread() {
  unread += 1;
  updateUnreadUI();
}

function clearUnread() {
  if (!unread) return;
  unread = 0;
  updateUnreadUI();
}

/* ------------------------------------------------------------------ 播放列表 */
const MODE_LABEL = { order: '顺序', one: '单曲循环', shuffle: '随机' };
const MODE_NEXT = { order: 'one', one: 'shuffle', shuffle: 'order' };

function trackName(hash) {
  const t = S.tracks.get(hash) || S.peerTracks.get(hash);
  return t ? t.name : hash.slice(0, 6);
}

function renderQueue() {
  const box = $('#queueList');
  if (!box) return;
  box.innerHTML = S.queue
    .map(
      (h, i) => `
      <div class="row ${i === S.queueIndex ? 'on' : ''}" data-hash="${h}" data-idx="${i}">
        <span class="drag-handle" title="拖动调整顺序">≡</span>
        <span class="idx">${i + 1}</span>
        <div class="row-main"><div class="row-title">${escapeHtml(trackName(h))}</div></div>
        <button class="btn small ghost" data-act="q-del">✕</button>
      </div>`
    )
    .join('');
  const hint = $('#queueHint');
  if (hint) hint.textContent = S.queue.length ? `${S.queue.length} 首 · ${MODE_LABEL[S.queueMode]}` : '空';
  const modeBtn = $('#btnMode');
  if (modeBtn) modeBtn.textContent = MODE_LABEL[S.queueMode];
}

/** 拖动结束后：按 DOM 里的新顺序重建队列 */
function commitQueueOrder(list) {
  const order = [...list.querySelectorAll('.row')].map((r) => r.dataset.hash);
  if (order.length !== S.queue.length) return;
  if (!S.isHost && S.peer && S.peer.isOpen) {
    S.peer.sendJson({ t: 'q-reorder', list: order });
    return;
  }
  const curHash = S.queue[S.queueIndex];
  S.queue = order;
  S.queueIndex = Math.max(0, order.indexOf(curHash));
  broadcastQueue();
  toast('顺序已更新', 1600);
}

/** 指针落在哪一行之前（用于插入） */
function rowAfter(list, y) {
  const rows = [...list.querySelectorAll('.row')];
  for (const r of rows) {
    const box = r.getBoundingClientRect();
    if (y < box.top + box.height / 2) return r;
  }
  return null;
}

/** 播放列表拖动排序（指针事件，手机和电脑都能用） */
function bindQueueDrag() {
  const list = $('#queueList');
  if (!list) return;
  let row = null;
  list.addEventListener('pointerdown', (e) => {
    const handle = e.target.closest('.drag-handle');
    if (!handle) return;
    row = handle.closest('.row');
    if (!row) return;
    row.classList.add('dragging');
    try {
      handle.setPointerCapture(e.pointerId);
    } catch {}
    e.preventDefault();
  });
  document.addEventListener('pointermove', (e) => {
    if (!row) return;
    const after = rowAfter(list, e.clientY);
    if (!after) list.appendChild(row);
    else if (after !== row) list.insertBefore(row, after);
  });
  const drop = () => {
    if (!row) return;
    row.classList.remove('dragging');
    row = null;
    commitQueueOrder(list);
  };
  document.addEventListener('pointerup', drop);
  document.addEventListener('pointercancel', drop);
}

function broadcastQueue() {
  renderQueue();
  saveQueuePref();
  if (S.isHost && S.peer && S.peer.isOpen) {
    S.peer.sendJson({ t: 'queue', list: S.queue, mode: S.queueMode, index: S.queueIndex });
  }
}

/** 记住播放列表：刷新页面后还在（歌被删了会自动跳过） */
function saveQueuePref() {
  try {
    localStorage.setItem(
      'lt-queue',
      JSON.stringify({
        list: S.queue.slice(0, 800),
        mode: S.queueMode,
        index: S.queueIndex,
        hash: S.currentHash || '',
      })
    );
  } catch {}
}

function restoreQueuePref() {
  try {
    const raw = localStorage.getItem('lt-queue');
    if (!raw) return;
    const p = JSON.parse(raw);
    if (!p || !Array.isArray(p.list)) return;
    const list = p.list.filter((h) => S.tracks.has(h));
    if (!list.length) return;
    S.queue = list;
    if (p.mode && MODE_LABEL[p.mode]) S.queueMode = p.mode;
    S.queueIndex = Math.min(Math.max(0, p.index | 0), list.length - 1);
    renderQueue();
    if (p.hash && S.tracks.has(p.hash)) renderNow(S.tracks.get(p.hash));
    console.log(`恢复播放列表：${list.length} 首`);
  } catch {}
}

/** 锁屏 / 通知栏的媒体控制 */
function setupMediaSession() {
  if (!('mediaSession' in navigator)) return;
  try {
    navigator.mediaSession.setActionHandler('play', () => {
      if (S.audio.paused) togglePlayback();
    });
    navigator.mediaSession.setActionHandler('pause', () => {
      if (!S.audio.paused) togglePlayback();
    });
    navigator.mediaSession.setActionHandler('nexttrack', () => requestNext(false));
    navigator.mediaSession.setActionHandler('previoustrack', () => requestPrev());
  } catch {}
}

function updateMediaSession(track, playing) {
  if (!('mediaSession' in navigator)) return;
  try {
    if (track) {
      navigator.mediaSession.metadata = new MediaMetadata({
        title: track.name,
        artist: '一起听',
        album: S.peerName ? `和 ${S.peerName} 一起听` : '一起听',
      });
    }
    navigator.mediaSession.playbackState = track ? (playing ? 'playing' : 'paused') : 'none';
  } catch {}
}

function applyQueue(list, mode, index) {
  if (Array.isArray(list)) S.queue = list.slice();
  if (mode && MODE_LABEL[mode]) S.queueMode = mode;
  if (Number.isInteger(index)) S.queueIndex = index;
  renderQueue();
  schedulePrefetch(600); // 队列变了 → 重新看接下来三首要哪些
}

/** 点某首歌时，如果列表还是空的，就把整个本地曲库按顺序填进去，播完能自动接 */
function ensureQueueFor(hash) {
  if (!S.isHost) return;
  if (!S.queue.length) {
    const list = [...S.tracks.keys()];
    if (!list.includes(hash)) return;
    S.queue = list;
    S.queueIndex = list.indexOf(hash);
    broadcastQueue();
    return;
  }
  const i = S.queue.indexOf(hash);
  if (i >= 0) {
    S.queueIndex = i;
    return;
  }
  S.queue.push(hash);
  S.queueIndex = S.queue.length - 1;
  broadcastQueue();
}

function addToQueue(hash) {
  if (!S.isHost && S.peer && S.peer.isOpen) {
    S.peer.sendJson({ t: 'q-add', hash });
    return;
  }
  if (!S.tracks.has(hash)) return toast('这首歌不在你本地');
  if (S.queue.includes(hash)) return toast('列表里已经有了');
  S.queue.push(hash);
  if (S.queueIndex < 0) S.queueIndex = S.queue.length - 1;
  broadcastQueue();
  toast('已加入播放列表');
}

/** 排到下一首（插到当前播放项后面），已经在列表里就先挪过去 */
function queueInsertNext(hash) {
  if (!S.isHost && S.peer && S.peer.isOpen) {
    S.peer.sendJson({ t: 'q-next-add', hash });
    return;
  }
  if (!S.tracks.has(hash)) return toast('这首歌不在你本地');
  const at = S.queue.indexOf(hash);
  if (at >= 0) S.queue.splice(at, 1);
  const insertAt = Math.max(0, S.queueIndex) + 1;
  S.queue.splice(insertAt, 0, hash);
  if (S.queueIndex < 0) S.queueIndex = 0;
  broadcastQueue();
  toast('已排到下一首');
}

function removeFromQueue(hash) {  if (!S.isHost && S.peer && S.peer.isOpen) {
    S.peer.sendJson({ t: 'q-del', hash });
    return;
  }
  const i = S.queue.indexOf(hash);
  if (i < 0) return;
  S.queue.splice(i, 1);
  if (S.queueIndex >= S.queue.length) S.queueIndex = S.queue.length - 1;
  broadcastQueue();
}

/** 把"还没播的部分"洗一次牌：已经播过的不动，当前这首也不动 */
function shuffleUpcoming() {
  if (S.queue.length < 2) return;
  const start = Math.max(0, S.queueIndex + 1);
  for (let i = S.queue.length - 1; i > start; i--) {
    const j = start + Math.floor(Math.random() * (i - start + 1));
    const tmp = S.queue[i];
    S.queue[i] = S.queue[j];
    S.queue[j] = tmp;
  }
}

/** 切模式。随机 = 把列表真正打乱一次，之后按列表顺序播（顺序看得见，也能拖动调整） */
function applyMode(mode) {
  if (mode === 'shuffle') {
    shuffleUpcoming();
    S.queueMode = 'shuffle';
  } else if (MODE_LABEL[mode]) {
    S.queueMode = mode;
  }
  broadcastQueue();
}

function cycleMode() {
  const next = MODE_NEXT[S.queueMode] || 'order';
  if (!S.isHost && S.peer && S.peer.isOpen) {
    S.peer.sendJson({ t: 'q-mode', mode: next });
    return;
  }
  applyMode(next);
  toast(
    next === 'shuffle' ? '已打乱顺序，列表里就是新的播放顺序' : '播放模式：' + MODE_LABEL[S.queueMode],
    next === 'shuffle' ? 3500 : 2000
  );
}

function nextTrack(auto = false) {
  if (!S.queue.length) {
    if (!auto) toast('播放列表是空的');
    return;
  }
  let idx = S.queueIndex;
  if (S.queueMode === 'one' && auto) {
    idx = S.queueIndex < 0 ? 0 : S.queueIndex;
  } else {
    // 随机模式也是按列表顺序走——列表已经被洗过了，这样顺序才是可见、可调整的
    idx = (S.queueIndex + 1) % S.queue.length;
  }
  S.queueIndex = idx;
  broadcastQueue();
  hostPlay(S.queue[idx], 0);
}

function prevTrack() {
  if (!S.queue.length) return;
  const idx = S.queueIndex <= 0 ? S.queue.length - 1 : S.queueIndex - 1;
  S.queueIndex = idx;
  broadcastQueue();
  hostPlay(S.queue[idx], 0);
}

function requestNext(auto = false) {
  if (S.isHost) return nextTrack(auto);
  if (S.peer && S.peer.isOpen) S.peer.sendJson({ t: 'next' });
}

function requestPrev() {
  if (S.isHost) return prevTrack();
  if (S.peer && S.peer.isOpen) S.peer.sendJson({ t: 'prev' });
}

/* ------------------------------------------------------------------ 一键全部下载 */

/* 传歌时保持屏幕常亮：手机息屏后页面会被系统冻住，传输就断了 */
let wakeLock = null;
async function acquireWakeLock() {
  try {
    if (!navigator.wakeLock || wakeLock) return;
    wakeLock = await navigator.wakeLock.request('screen');
    wakeLock.addEventListener('release', () => {
      wakeLock = null;
    });
    console.log('屏幕保持常亮：已开启');
  } catch (err) {
    console.log('屏幕常亮申请失败', err && err.name);
  }
}
function releaseWakeLock() {
  try {
    if (wakeLock) wakeLock.release();
  } catch {}
  wakeLock = null;
}

function fetchAll() {
  if (!S.peer || !S.peer.isOpen) return toast('还没连上对方');
  const missing = [...S.peerTracks.keys()].filter((h) => !S.tracks.has(h));
  if (!missing.length) return toast('对方的歌你都已经有了');
  const bytesTotal = missing.reduce((sum, h) => {
    const t = S.peerTracks.get(h);
    return sum + (t && t.size ? t.size : 0);
  }, 0);
  S.fetchQueue = missing;
  S.batch = {
    total: missing.length,
    done: 0,
    bytesTotal,
    bytesDone: 0,
    t0: Date.now(),
    cancelled: false,
    skipped: 0,
    retried: new Set(),
    lastPaint: 0,
  };
  const btn = $('#btnCancelFetch');
  if (btn) btn.hidden = false;
  acquireWakeLock();
  toast(`开始接收 ${missing.length} 首，共 ${humanSize(bytesTotal)}`, 4000);
  if (missing.length > 30) {
    setTimeout(
      () =>
        toast('歌很多，传起来要一段时间。如果能拿到同一个压缩包，两边各自导入会快得多', 7000),
      4500
    );
  }
  pumpFetch();
}

/** 重连后：先续上没传完的那首，再继续队列 */
function resumeFetch() {
  const p = S.partial;
  if (p && S.peer && S.peer.isOpen) {
    S.peer.sendJson({ t: 'want', hash: p.hash, from: p.received });
    const pct = Math.min(1, p.received / Math.max(1, p.size));
    showTransfer(`续传 ${p.name}`, pct);
    return;
  }
  pumpFetch();
}

/** 批量传输的一行摘要：第几首、传了多少、速度、还要多久 */
function batchSummary() {
  const b = S.batch;
  if (!b) return '';
  const secs = Math.max(1, (Date.now() - b.t0) / 1000);
  const speed = b.bytesDone / secs;
  let eta = '';
  if (speed > 20480 && b.bytesTotal > b.bytesDone) {
    eta = ` · 剩 ${fmtEta((b.bytesTotal - b.bytesDone) / speed)}`;
  }
  return `${b.done}/${b.total} · ${humanSize(b.bytesDone)}/${humanSize(b.bytesTotal)} · ${fmtSpeed(speed)}${eta}`;
}

function fmtSpeed(bytesPerSec) {
  if (bytesPerSec >= 1048576) return `${(bytesPerSec / 1048576).toFixed(1)}MB/s`;
  return `${Math.max(0, Math.round(bytesPerSec / 1024))}KB/s`;
}

function fmtEta(secs) {
  if (!isFinite(secs) || secs <= 0) return '—';
  if (secs < 60) return '不到 1 分钟';
  if (secs < 3600) return `${Math.round(secs / 60)} 分钟`;
  return `${(secs / 3600).toFixed(1)} 小时`;
}

function pumpFetch() {
  const b = S.batch;
  if (b && b.cancelled) return finishBatch('已取消');
  if (!S.fetchQueue.length) {
    if (b) finishBatch('全部下载完成');
    return;
  }
  if (S.incoming || S.sending) return;
  const hash = S.fetchQueue.shift();
  if (S.tracks.has(hash)) return pumpFetch();
  if (!S.peer || !S.peer.isOpen) {
    // 保持批次不结束，等重连后自动继续
    if (b) {
      b.paused = true;
      if (b.total > 1) setTransfer(1, '已暂停，等待重连…');
    }
    return;
  }
  const from = S.partial && S.partial.hash === hash ? S.partial.received : 0;
  S.peer.sendJson({ t: 'want', hash, from });
  S.wantRetry = 0;
  armWantWatchdog(hash, from);
  if (b) {
    const p = Math.min(1, b.bytesDone / Math.max(1, b.bytesTotal));
    showTransfer(batchSummary(), p);
  }
}

/** 对方迟迟不发（或者回了 busy 丢了），4 秒后自动再要一次，最多 3 次 */
function armWantWatchdog(hash, from) {
  clearTimeout(S.wantTimer);
  S.wantTimer = setTimeout(() => {
    if (S.incoming || !S.peer || !S.peer.isOpen) return;
    if (S.wantRetry >= 3) {
      if (S.batch) S.batch.skipped += 1;
      toast('这一首对方没响应，跳过', 3000);
      S.wantRetry = 0;
      pumpFetch();
      return;
    }
    S.wantRetry += 1;
    S.peer.sendJson({ t: 'want', hash, from: from || 0 });
    armWantWatchdog(hash, from);
  }, 4000);
}

function finishBatch(reason) {
  const b = S.batch;
  hideTransfer();
  clearTimeout(S.wantTimer);
  releaseWakeLock();
  const btn = $('#btnCancelFetch');
  if (btn) btn.hidden = true;
  if (!b) return;
  const parts = [reason];
  if (b.done) parts.push(`已收 ${b.done} 首`);
  if (b.skipped) parts.push(`跳过 ${b.skipped} 首`);
  toast(parts.join('，'), 6000);
  S.batch = null;
  S.fetchQueue = [];
  S.partial = null;
  S.fetchTotal = 0;
  S.fetchDone = 0;
}

function cancelFetch() {
  if (!S.batch) return;
  S.batch.cancelled = true;
  toast('正在停止…');
  if (!S.incoming) finishBatch('已取消');
}

/* ------------------------------------------------------------------ 自动预取 + 存储清理 */
/** 队列里接下来 n 首的 hash（顺序 / 随机模式都是按下标往下走；单曲循环不用预取） */
function upcomingQueueHashes(n) {
  const out = [];
  if (!S.queue.length || S.queueMode === 'one') return out;
  const len = S.queue.length;
  const base = S.queueIndex < 0 ? -1 : S.queueIndex;
  for (let k = 1; k <= n && k < len; k++) {
    const h = S.queue[(base + k + len) % len];
    if (h && !out.includes(h)) out.push(h);
  }
  return out;
}

let prefetchTimer = null;
function schedulePrefetch(delay = 2000) {
  clearTimeout(prefetchTimer);
  prefetchTimer = setTimeout(runPrefetch, delay);
}

function runPrefetch() {
  if (!S.autoPrefetch) return;
  if (S.isHost || !S.peer || !S.peer.isOpen) return;
  if (S.batch) return; // 「全部下载」进行中，不插队
  let queued = 0;
  for (const h of upcomingQueueHashes(3)) {
    if (S.tracks.has(h)) continue;
    if (S.fetchQueue.includes(h)) continue;
    if (S.incoming && S.incoming.hash === h) continue;
    S.fetchQueue.push(h);
    queued += 1;
  }
  if (queued && !S.incoming && !S.sending) pumpFetch();
}

/** 存储快满了就把最久没听过的歌删掉（不碰当前 / 接下来三首 / 正在传的） */
async function maybeEvict() {
  try {
    if (!navigator.storage || !navigator.storage.estimate) return;
    const est = await navigator.storage.estimate();
    const quota = est.quota || 0;
    const usage = est.usage || 0;
    if (!quota) return;
    const KEEP_BYTES = 150 * 1024 * 1024;
    const free = quota - usage;
    if (usage < quota * 0.8 && free > KEEP_BYTES) return; // 还没到线

    const protect = new Set();
    if (S.currentHash) protect.add(S.currentHash);
    for (const h of upcomingQueueHashes(3)) protect.add(h);
    if (S.incoming && S.incoming.hash) protect.add(S.incoming.hash);

    const cands = [...S.tracks.values()]
      .filter((t) => t.lastPlayedAt && !protect.has(t.hash))
      .sort((a, b) => (a.lastPlayedAt || 0) - (b.lastPlayedAt || 0)); // 最久没听的先删

    let freed = 0;
    let removed = 0;
    for (const t of cands) {
      if (free + freed > quota * 0.22) break; // 腾出约两成空间就停
      S.tracks.delete(t.hash);
      try {
        await store.deleteTrack(t.hash);
      } catch {}
      freed += t.size || 0;
      removed += 1;
    }
    if (removed) {
      renderTracks();
      renderQueue();
      sendLib();
      toast(`存储快满了，已自动清掉 ${removed} 首以前听过的歌`, 4500);
    }
  } catch {}
}

/* ------------------------------------------------------------------ 语音通话 */
/** 摄像头/麦克风错误 → 人话 */
function micError(err) {
  const name = (err && err.name) || '';
  if (name === 'NotAllowedError') return '麦克风权限被拒绝，去浏览器设置里允许';
  if (name === 'NotFoundError') return '没找到麦克风设备';
  return (err && err.message) || '开不了麦克风';
}

/** 摄像头打不开时的提示（区分权限 / 被占用 / 没有） */
function camError(err) {
  const name = (err && err.name) || '';
  if (name === 'NotAllowedError') return '摄像头权限被拒绝，可以先用语音通话';
  if (name === 'NotFoundError') return '没找到摄像头';
  if (name === 'NotReadableError') return '摄像头被别的应用占用了，可以先用语音通话';
  return '摄像头打不开，先用语音通话';
}

/**
 * 取麦克风/摄像头。
 * 摄像头逐级放宽约束：iOS 有时会因为分辨率或朝向约束直接拒绝；
 * 实在打不开就退回纯语音，别让整个通话失败（调用方用 stream._videoFailed 提示原因）。
 */
async function getMedia(withVideo) {
  if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
    throw new Error('这台设备不支持麦克风（需要 HTTPS）');
  }
  const audio = { echoCancellation: true, noiseSuppression: true, autoGainControl: true };
  if (S.micDeviceId) audio.deviceId = { ideal: S.micDeviceId }; // 设置里选过麦克风
  if (!withVideo) return navigator.mediaDevices.getUserMedia({ audio, video: false });

  // 设置里选过摄像头就优先用它（先用 exact 确保真的是它，失败再放宽）；没选就按「前置」要
  const tries = [];
  if (S.camDeviceId) {
    tries.push(
      { deviceId: { exact: S.camDeviceId }, width: { ideal: 1280 }, height: { ideal: 720 } },
      { deviceId: { exact: S.camDeviceId } },
      { deviceId: { ideal: S.camDeviceId }, width: { ideal: 1280 }, height: { ideal: 720 } },
      { deviceId: { ideal: S.camDeviceId } }
    );
  } else {
    tries.push({ facingMode: 'user', width: { ideal: 1280 }, height: { ideal: 720 } }, { facingMode: 'user' });
  }
  tries.push(true);
  let lastErr = null;
  for (let i = 0; i < tries.length; i++) {
    try {
      const s = await navigator.mediaDevices.getUserMedia({ audio, video: tries[i] });
      if (s.getVideoTracks().length) return s;
      try {
        s.getTracks().forEach((t) => t.stop());
      } catch {}
    } catch (err) {
      lastErr = err;
      const name = (err && err.name) || '';
      // 权限被拒 / 没有摄像头：再换约束也没用，直接收手
      if (name === 'NotAllowedError' || name === 'SecurityError' || name === 'NotFoundError') break;
      // 摄像头被占用：等一下再试
      if (name === 'NotReadableError' || name === 'AbortError') await new Promise((r) => setTimeout(r, 400));
    }
  }

  try {
    const s = await navigator.mediaDevices.getUserMedia({ audio, video: false });
    s._videoFailed = lastErr || null; // 让上层能提示「先用语音」
    return s;
  } catch (err) {
    throw lastErr || err;
  }
}

/* ---------- 来电铃声：WebAudio 合成的两个柔和音，每 3 秒响一次 ---------- */
let ringCtx = null;
let ringTimer = null;

function ringOnce(ctx, when) {
  const notes = [659.25, 880]; // E5 → A5，柔和的上行两音
  for (let i = 0; i < notes.length; i++) {
    const start = when + i * 0.42;
    const osc = ctx.createOscillator();
    const g = ctx.createGain();
    osc.type = 'sine';
    osc.frequency.value = notes[i];
    g.gain.setValueAtTime(0.0001, start);
    g.gain.exponentialRampToValueAtTime(0.08, start + 0.06);
    g.gain.exponentialRampToValueAtTime(0.0001, start + 0.9);
    osc.connect(g);
    g.connect(ctx.destination);
    osc.start(start);
    osc.stop(start + 1.0);
  }
}

function startRingtone() {
  try {
    const AC = window.AudioContext || window.webkitAudioContext;
    if (!AC) return;
    if (!ringCtx) ringCtx = new AC();
    if (ringCtx.state === 'suspended') ringCtx.resume().catch(() => {});
    if (ringTimer) return; // 已经在响
    const play = () => {
      try {
        ringOnce(ringCtx, ringCtx.currentTime + 0.05);
      } catch {}
    };
    play();
    ringTimer = setInterval(play, 3000);
  } catch {}
}

function stopRingtone() {
  if (ringTimer) {
    clearInterval(ringTimer);
    ringTimer = null;
  }
  if (ringCtx) {
    try {
      ringCtx.suspend().catch(() => {});
    } catch {}
  }
}

function showCallBanner(on) {
  const el = $('#incomingCall');
  if (el) el.hidden = !on;
  if (on) startRingtone();
  else {
    stopRingtone();
    nativeCall('cancelCall'); // 关掉系统通知栏里的来电提醒
  }
}

function attachRemoteAudio() {
  attachRemoteMedia();
}

async function toggleCall() {
  if (S.callMode === 'active' || S.callMode === 'calling') return endCall(true);
  if (S.callMode === 'ringing') return; // 响铃中请用横幅上的接听/拒绝
  await startCallAsCaller(false);
}

async function toggleVideoCall() {
  if (S.callMode === 'active' || S.callMode === 'calling') return endCall(true);
  if (S.callMode === 'ringing') return;
  await startCallAsCaller(true);
}

/** 把轨道挂到连接上。老版本 peer.js 没有 addVideo 时退回 addAudio（两者内部一样） */
function addTrackToPeer(track, stream, isVideo) {
  if (!S.peer || !track) return null;
  const fn =
    isVideo && typeof S.peer.addVideo === 'function'
      ? S.peer.addVideo
      : S.peer.addAudio;
  try {
    return fn.call(S.peer, track, stream);
  } catch {
    return null;
  }
}

async function startCallAsCaller(video) {
  if (!S.peer || !S.peer.isOpen) return toast('还没连上对方');
  // iOS 要求 getUserMedia 紧跟用户点击，中间不能先 await 别的；
  // 所以音量控制不 await，跟取流同时开始
  const priming = primeDuck().catch(() => {});
  try {
    const stream = await getMedia(!!video);
    await priming;
    S.callStream = stream;
    S.muted = false;
    S.camOn = !!(video && stream.getVideoTracks().length);
    S.facing = 'user';
    if (!S.camOn) hideVideoOverlayControls(); // 语音通话别把视频界面拉出来
    if (video && !S.camOn) toast(camError(stream._videoFailed) + '（先用语音）', 4000);
    S.callSender = addTrackToPeer(stream.getAudioTracks()[0], stream, false);
    if (S.camOn) S.videoSender = addTrackToPeer(stream.getVideoTracks()[0], stream, true);
    watchVideoTrack(stream.getVideoTracks()[0]);
    S.callMode = 'calling';
    S.peer.sendJson({ t: 'call-invite', video: S.camOn });
    await S.peer.renegotiate();
    showLocalPreview();
    updateCallUI();
    toast(S.camOn ? '正在呼叫对方（视频）…' : '正在呼叫对方…', 3000);
    clearTimeout(startCallAsCaller._t);
    startCallAsCaller._t = setTimeout(() => {
      if (S.callMode === 'calling') {
        toast('对方没有接听', 3000);
        endCall(true);
      }
    }, 30000);
  } catch (err) {
    toast(micError(err), 4000);
    S.callMode = 'idle';
    updateCallUI();
  }
}

function onCallInvite(msg) {
  if (!S.peer) return;
  const wantVideo = !!(msg && msg.video);
  if (S.callMode === 'active') {
    S.peer.sendJson({ t: 'call-accept' });
    return;
  }
  if (S.callMode === 'ringing') return;
  S.pendingVideo = wantVideo;
  S.callMode = 'ringing';
  const kind = $('#incomingKind');
  if (kind) kind.textContent = wantVideo ? '视频来电' : '语音来电';
  const nm = $('#incomingName');
  if (nm) nm.textContent = S.peerName || '对方';
  const sub = $('#incomingSub');
  if (sub) sub.textContent = `邀请你${wantVideo ? '视频' : '语音'}通话`;
  showCallBanner(true);
  // 页面在后台（熄屏 / 切走了）：发一条系统来电通知，锁屏也能亮屏
  if (document.hidden) nativeCall('notifyCall', S.peerName || '对方', wantVideo);
  applyDuckForCall();
  updateCallUI();
  toast(`对方邀请你${wantVideo ? '视频' : '语音'}通话`, 4000);
  try {
    navigator.vibrate && navigator.vibrate([120, 80, 120]);
  } catch {}
}

async function acceptCall() {
  showCallBanner(false);
  if (!S.peer) return;
  const wantVideo = !!S.pendingVideo;
  // iOS：getUserMedia 紧跟点击（不先 await primeDuck）
  const priming = primeDuck().catch(() => {});
  let stream;
  try {
    stream = await getMedia(wantVideo);
  } catch (err) {
    toast(micError(err), 4000);
    rejectCall();
    return;
  }
  await priming;
  try {
    S.callStream = stream;
    S.muted = false;
    S.camOn = !!(wantVideo && stream.getVideoTracks().length);
    S.facing = 'user';
    if (!S.camOn) hideVideoOverlayControls(); // 语音通话别把视频界面拉出来
    if (wantVideo && !S.camOn) toast(camError(stream._videoFailed) + '（先用语音）', 4000);
    S.callSender = addTrackToPeer(stream.getAudioTracks()[0], stream, false);
    if (S.camOn) S.videoSender = addTrackToPeer(stream.getVideoTracks()[0], stream, true);
    watchVideoTrack(stream.getVideoTracks()[0]);
    S.callMode = 'active';
    S.peer.sendJson({ t: 'call-accept' });
    if (S.camOn) S.peer.sendJson({ t: 'cam', on: true });
    await S.peer.renegotiate();
    showLocalPreview();
    attachRemoteMedia();
    applyDuckForCall();
    updateCallUI();
    toast('通话已接通');
  } catch (err) {
    toast(micError(err), 4000);
    rejectCall();
  }
}

function rejectCall() {
  showCallBanner(false);
  if (S.peer) S.peer.sendJson({ t: 'call-reject' });
  S.callMode = 'idle';
  applyDuckForCall();
  updateCallUI();
}

function onCallAccept() {
  clearTimeout(startCallAsCaller._t);
  S.callMode = 'active';
  attachRemoteMedia();
  applyDuckForCall();
  updateCallUI();
  if (S.peer && S.camOn) S.peer.sendJson({ t: 'cam', on: true });
  toast('对方已接听');
}

function onCallReject() {
  clearTimeout(startCallAsCaller._t);
  toast('对方拒绝了通话', 3000);
  endCall(false);
}

function stopMic() {
  try {
    if (S.callStream) S.callStream.getTracks().forEach((t) => t.stop());
  } catch {}
  if (S.peer) {
    if (S.callSender) {
      try {
        S.callSender.replaceTrack(null);
      } catch {}
      S.peer.removeAudio(S.callSender);
    }
    if (S.videoSender) {
      try {
        S.videoSender.replaceTrack(null);
      } catch {}
      S.peer.removeAudio(S.videoSender);
    }
    S.peer.renegotiate().catch(() => {});
  }
  S.callStream = null;
  S.callSender = null;
  S.videoSender = null;
  S.muted = false;
  S.camOn = false;
  S.pendingVideo = false;
  hideVideoOverlay();
}

function endCall(notify) {
  clearTimeout(startCallAsCaller._t);
  if (notify && S.peer && S.peer.isOpen) S.peer.sendJson({ t: 'call-end' });
  stopMic();
  S.callMode = 'idle';
  const audio = $('#remoteAudio');
  if (audio) audio.srcObject = null;
  const video = $('#remoteVideo');
  if (video) video.srcObject = null;
  // 把上一通的远端轨道清干净，否则下次会被误判成还有视频
  if (S.peer && S.peer.remoteStream) {
    S.peer.remoteStream.getTracks().forEach((t) => {
      try {
        S.peer.remoteStream.removeTrack(t);
      } catch {}
    });
  }
  showCallBanner(false);
  applyDuckForCall();
  updateCallUI();
}

/** 摄像头轨道被系统掐断（iOS 切后台回来很常见）→ 自动重新取一路接回去 */
function watchVideoTrack(track) {
  if (!track || track._ltWatch) return;
  track._ltWatch = true;
  track.addEventListener('ended', () => {
    setTimeout(() => {
      if (S.callMode !== 'active' && S.callMode !== 'calling') return;
      if (!S.callStream) return;
      const cur = S.callStream.getVideoTracks()[0];
      if (cur && cur.readyState === 'live') return;
      refreshVideoTrack();
    }, 400);
  });
}

async function refreshVideoTrack() {
  if (!S.callStream || S.flipping) return;
  const cur = S.callStream.getVideoTracks()[0];
  if (cur && cur.readyState === 'live') return;
  // 依次尝试：选中的设备 → 朝向 → 不带约束（某个失败不会停住）
  const tries = [];
  if (S.camDeviceId) tries.push({ deviceId: { ideal: S.camDeviceId } });
  tries.push({ facingMode: { ideal: S.facing || 'user' } }, true);
  for (const v of tries) {
    try {
      const fresh = await navigator.mediaDevices.getUserMedia({ video: v, audio: false });
      const track = fresh.getVideoTracks()[0];
      if (!track) continue;
      if (cur) {
        try {
          S.callStream.removeTrack(cur);
        } catch {}
      }
      S.callStream.addTrack(track);
      track.enabled = S.camOn;
      if (S.videoSender) await S.videoSender.replaceTrack(track);
      watchVideoTrack(track);
      showLocalPreview();
      return;
    } catch {}
  }
}

function showLocalPreview() {
  const el = $('#localVideo');
  if (!el) return;
  const track = S.callStream && S.callStream.getVideoTracks()[0];
  el.srcObject = track ? new MediaStream([track]) : null;
  if (track) el.play().catch(() => {});
}

function showVideoOverlay(on) {
  const el = $('#videoOverlay');
  if (!el) return;
  const wasHidden = el.hidden;
  el.hidden = !on;
  // iOS Safari：视频元素还在 display:none 时 assign srcObject / play 可能不出画面（黑屏）。
  // 等它真正显示出来之后，把本机预览（和对方画面）再播一次。
  if (on && wasHidden) {
    setTimeout(() => {
      if (el.hidden) return;
      showLocalPreview();
      const rv = $('#remoteVideo');
      if (rv && rv.srcObject) rv.play().catch(() => {});
    }, 80);
  }
}

function hideVideoOverlay() {
  showVideoOverlay(false);
  setMiniVideo(false);
  showVideoOff(false);
  const lv = $('#localVideo');
  if (lv) lv.srcObject = null;
  const rv = $('#remoteVideo');
  if (rv) rv.srcObject = null;
}

/** 对方的音视频到达后：有视频就放到大画面，只有声音就走 audio 元素 */
function attachRemoteMedia() {
  if (!S.peer) return;
  const stream = S.peer.remoteStream;

  // 上一通视频通话留下的轨道会变成 ended，但它仍然留在 stream 里。
  // 不剔除的话，语音通话也会被当成「有视频」，弹出没有画面的视频界面。
  stream
    .getTracks()
    .filter((t) => t.readyState === 'ended')
    .forEach((t) => {
      try {
        stream.removeTrack(t);
      } catch {}
    });

  const liveVideo = stream.getVideoTracks().filter((t) => t.readyState === 'live');
  const hasVideo = liveVideo.length > 0;

  // 对方中途关掉视频（轨道结束）时，把界面退回语音形态
  liveVideo.forEach((t) => {
    if (t._ltOnEnd) return;
    t._ltOnEnd = true;
    t.addEventListener('ended', () => attachRemoteMedia());
  });

  const audioEl = $('#remoteAudio');
  const videoEl = $('#remoteVideo');
  if (hasVideo && videoEl) {
    if (audioEl) audioEl.srcObject = null; // 避免同一个声音播两遍
    videoEl.srcObject = stream;
    showVideoOverlay(true);
    videoEl.play().catch(() => {});
  } else if (audioEl) {
    if (videoEl) videoEl.srcObject = null;
    audioEl.srcObject = stream;
    audioEl.play().catch(() => {});
    showVideoOverlay(false);
    hideVideoOverlayControls();
  }
}

/** 退回语音形态：收起视频界面，但别把对方的声音也掐了 */
function hideVideoOverlayControls() {
  showVideoOverlay(false);
  setMiniVideo(false);
  showVideoOff(false);
}

/** 前后置 / 多摄像头切换：先关旧的再开新的；电脑上按设备列表轮换（含外接摄像头） */
async function flipCamera() {
  const track = S.callStream && S.callStream.getVideoTracks()[0];
  if (!track) return toast('这次通话没有开摄像头');
  if (S.flipping) return;
  S.flipping = true;
  const oldId = ((track.getSettings && track.getSettings()) || {}).deviceId || '';
  try {
    // iPhone 同一时间只能开一颗摄像头：先把旧的停掉，再去要新的
    try {
      track.stop();
    } catch {}

    let fresh = null;

    // 电脑上可能有多个摄像头（含外接）：按设备列表一个个轮换
    // （手机还是走下面的前后置老办法，避免 iOS 的怪毛病）
    try {
      const devs = (await navigator.mediaDevices.enumerateDevices()).filter((d) => d.kind === 'videoinput');
      if (!S.mobile && devs.length > 1 && oldId) {
        const idx = devs.findIndex((d) => d.deviceId === oldId);
        if (idx >= 0) {
          const next = devs[(idx + 1) % devs.length];
          fresh = await navigator.mediaDevices.getUserMedia({
            video: { deviceId: { exact: next.deviceId }, width: { ideal: 1280 }, height: { ideal: 720 } },
            audio: false,
          });
          S.camDeviceId = next.deviceId;
          try {
            localStorage.setItem('lt-cam-dev', next.deviceId);
          } catch {}
        }
      }
    } catch {
      fresh = null;
    }

    // 没有设备列表（手机 / 没授权）→ 按前后置的老办法
    if (!fresh) {
      const target = S.facing === 'user' ? 'environment' : 'user';
      try {
        fresh = await navigator.mediaDevices.getUserMedia({
          video: { facingMode: { ideal: target }, width: { ideal: 1280 }, height: { ideal: 720 } },
          audio: false,
        });
      } catch {
        fresh = await navigator.mediaDevices.getUserMedia({
          video: { facingMode: { ideal: target } },
          audio: false,
        });
      }
      const freshTrack0 = fresh && fresh.getVideoTracks()[0];
      const newId0 = freshTrack0 ? (((freshTrack0.getSettings && freshTrack0.getSettings()) || {}).deviceId || '') : '';
      // 取到的是同一颗摄像头，说明这台设备只有一颗
      if (!freshTrack0 || (oldId && newId0 && oldId === newId0)) {
        if (fresh) fresh.getTracks().forEach((t) => t.stop());
        toast('这台设备只有一颗摄像头', 2500);
        await refreshVideoTrack();
        return;
      }
      S.facing = target;
    }

    const freshTrack = fresh && fresh.getVideoTracks()[0];
    if (S.videoSender) await S.videoSender.replaceTrack(freshTrack);
    freshTrack.enabled = S.camOn;
    if (S.callStream) {
      try {
        S.callStream.removeTrack(track);
      } catch {}
      S.callStream.addTrack(freshTrack);
    }
    watchVideoTrack(freshTrack);
    showLocalPreview();
    const label = freshTrack.label || '';
    toast(label ? '已切到：' + label : (S.facing === 'user' ? '已切到前置摄像头' : '已切到后置摄像头'), 1600);
  } catch (err) {
    toast('切换摄像头失败：' + (err && err.name ? err.name : err), 3000);
    await refreshVideoTrack(); // 旧轨已停，尽量把原摄像头接回去
  } finally {
    S.flipping = false;
  }
}

/** 通话中直接把摄像头换成指定的设备（设置里改下拉框时立刻生效） */
async function switchCameraToDevice(deviceId) {
  if (!S.callStream) return;
  const old = S.callStream.getVideoTracks()[0];
  if (!old || !S.camOn) return; // 摄像头现在没开着：等下次开摄像头/通话时按新设置取
  if (S.flipping) return;
  // “系统默认”（空值）→ 用设备列表里第一个
  if (!deviceId) {
    try {
      const devs = (await navigator.mediaDevices.enumerateDevices()).filter((d) => d.kind === 'videoinput');
      deviceId = devs.length ? devs[0].deviceId : '';
    } catch {}
  }
  const oldId = ((old.getSettings && old.getSettings()) || {}).deviceId || '';
  if (oldId && deviceId === oldId) {
    toast('已经在用这个摄像头了', 1800);
    return;
  }
  S.flipping = true;
  try {
    try {
      old.stop();
    } catch {}
    let fresh = null;
    try {
      fresh = await navigator.mediaDevices.getUserMedia({
        video: { deviceId: { exact: deviceId }, width: { ideal: 1280 }, height: { ideal: 720 } },
        audio: false,
      });
    } catch {
      try {
        fresh = await navigator.mediaDevices.getUserMedia({
          video: { deviceId: { ideal: deviceId } },
          audio: false,
        });
      } catch {}
    }
    const t = fresh && fresh.getVideoTracks()[0];
    if (!t) {
      toast('切不过去，先用原来的摄像头', 2500);
      await refreshVideoTrack();
      return;
    }
    if (S.videoSender) await S.videoSender.replaceTrack(t);
    t.enabled = S.camOn;
    try {
      S.callStream.removeTrack(old);
    } catch {}
    S.callStream.addTrack(t);
    watchVideoTrack(t);
    showLocalPreview();
    toast('已切换摄像头：' + (t.label || '新摄像头'), 2000);
  } catch (err) {
    toast('切换摄像头失败：' + (err && err.name ? err.name : err), 3000);
    await refreshVideoTrack();
  } finally {
    S.flipping = false;
  }
}

function toggleCamera() {
  const track = S.callStream && S.callStream.getVideoTracks()[0];
  if (!track) return toast('这次通话没有开摄像头');
  S.camOn = !S.camOn;
  track.enabled = S.camOn;
  const lv = $('#localVideo');
  if (lv) lv.style.opacity = S.camOn ? '1' : '0.25';
  // 明确告诉对方，比靠“帧停了”去猜可靠
  if (S.peer && S.peer.isOpen) S.peer.sendJson({ t: 'cam', on: S.camOn });
  updateCallUI();
}

/** 对方的摄像头状态 */
function showVideoOff(off) {
  const hint = $('#videoOffHint');
  if (!hint) return;
  hint.hidden = !off;
}

/** 视频缩成小窗：位置可拖动，其余界面照常用 */
function setMiniVideo(on) {
  const el = $('#videoOverlay');
  if (!el) return;
  const wasMini = el.classList.contains('mini');
  el.classList.toggle('mini', !!on);
  const restore = $('#btnRestoreVideo');
  if (restore) restore.hidden = !on;
  if (on) {
    if (!wasMini) {
      const x = S.miniPos.x ?? window.innerWidth - 16 - 150;
      const y = S.miniPos.y ?? window.innerHeight - 22 - 200;
      placeMini(x, y);
    }
  } else {
    el.style.left = '';
    el.style.top = '';
  }
}

/** 把小窗放到指定位置，并限制在屏幕内 */
function placeMini(x, y) {
  const el = $('#videoOverlay');
  if (!el) return;
  const w = 150;
  const h = 200;
  const m = 8;
  const maxX = Math.max(m, window.innerWidth - w - m);
  const maxY = Math.max(m, window.innerHeight - h - m);
  const nx = Math.min(Math.max(m, x), maxX);
  const ny = Math.min(Math.max(m, y), maxY);
  S.miniPos = { x: nx, y: ny };
  el.style.left = `${nx}px`;
  el.style.top = `${ny}px`;
}

/** 小窗拖动：指针事件，点一下（没拖动）就还原成全屏 */
function bindMiniDrag() {
  const el = $('#videoOverlay');
  if (!el) return;
  let drag = null;
  el.addEventListener('pointerdown', (e) => {
    if (!el.classList.contains('mini')) return;
    if (e.target.closest('#btnRestoreVideo')) return;
    drag = {
      px: e.clientX,
      py: e.clientY,
      ox: S.miniPos.x ?? 0,
      oy: S.miniPos.y ?? 0,
      moved: false,
    };
    try {
      el.setPointerCapture(e.pointerId);
    } catch {}
  });
  el.addEventListener('pointermove', (e) => {
    if (!drag) return;
    const dx = e.clientX - drag.px;
    const dy = e.clientY - drag.py;
    if (Math.abs(dx) > 4 || Math.abs(dy) > 4) drag.moved = true;
    if (drag.moved) placeMini(drag.ox + dx, drag.oy + dy);
  });
  const endDrag = () => {
    if (!drag) return;
    const wasTap = !drag.moved;
    drag = null;
    if (wasTap && el.classList.contains('mini')) setMiniVideo(false);
  };
  el.addEventListener('pointerup', endDrag);
  el.addEventListener('pointercancel', endDrag);
  window.addEventListener('resize', () => {
    if (el.classList.contains('mini')) placeMini(S.miniPos.x ?? 0, S.miniPos.y ?? 0);
  });
}

function toggleMute() {
  const track = S.callStream && S.callStream.getAudioTracks()[0];
  if (!track) return;
  S.muted = !S.muted;
  track.enabled = !S.muted;
  updateCallUI();
}

function updateCallUI() {
  const btn = $('#btnCall');
  const mute = $('#btnMute');
  const video = $('#btnVideo');
  if (!btn) return;
  const connected = !!(S.peer && S.peer.isOpen);
  const inCall = S.callMode !== 'idle';
  btn.hidden = !connected;
  if (mute) mute.hidden = !connected || S.callMode !== 'active';
  if (video) video.hidden = !connected || inCall;
  btn.textContent =
    S.callMode === 'idle' ? '🎤 语音'
    : S.callMode === 'calling' ? '呼叫中…'
    : S.callMode === 'ringing' ? '邀请中'
    : '挂断';
  btn.classList.toggle('primary', S.callMode === 'active');
  if (mute) mute.textContent = S.muted ? '取消静音' : '静音';
  // 视频界面：圆形按钮的状态与文字
  const lbCam = $('#lbCam');
  if (lbCam) lbCam.textContent = S.camOn ? '关摄像头' : '开摄像头';
  const lbMute = $('#lbMute');
  if (lbMute) lbMute.textContent = S.muted ? '取消静音' : '静音';
  const camBtn = $('#btnCamToggle');
  if (camBtn) camBtn.classList.toggle('off', !S.camOn);
  const vmBtn = $('#btnVideoMute');
  if (vmBtn) vmBtn.classList.toggle('off', !!S.muted);
  updateTopbar();
}

/** 重连后把音视频接回去（新的连接对象不认旧轨道） */
function reattachCall(peer) {
  if (S.callMode !== 'active' && S.callMode !== 'calling') return;
  const audio = S.callStream && S.callStream.getAudioTracks()[0];
  if (!audio || audio.readyState !== 'live') {
    S.callMode = 'idle';
    updateCallUI();
    return;
  }
  audio.enabled = !S.muted;
  S.callSender = addTrackToPeer(audio, S.callStream, false);
  const video = S.callStream.getVideoTracks()[0];
  if (video && video.readyState === 'live') {
    video.enabled = S.camOn;
    S.videoSender = addTrackToPeer(video, S.callStream, true);
  }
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

  $('#folderInput').addEventListener('change', async (e) => {
    const files = [...(e.target.files || [])];
    e.target.value = '';
    if (files.length) await importFolderFiles(files);
  });

  $('#zipInput').addEventListener('change', async (e) => {
    const file = (e.target.files || [])[0];
    e.target.value = '';
    if (file) await importZipFile(file);
  });

  $('#trackList').addEventListener('click', (e) => {
    const head = e.target.closest('.folder-head');
    if (head) {
      const folder = head.dataset.folder || '';
      if (e.target.closest('button[data-act="playfolder"]')) {
        playFolder(folder);
        return;
      }
      if (S.collapsedFolders.has(folder)) S.collapsedFolders.delete(folder);
      else S.collapsedFolders.add(folder);
      renderTracks();
      return;
    }
    const row = e.target.closest('.row');
    if (!row) return;
    const hash = row.dataset.hash;
    const btn = e.target.closest('button');
    if (btn && btn.dataset.act === 'del') {
      deleteTrack(hash);
      return;
    }
    if (btn && btn.dataset.act === 'add') {
      addToQueue(hash);
      return;
    }
    if (btn && btn.dataset.act === 'next') {
      queueInsertNext(hash);
      return;
    }
    playTrack(hash);
  });

  $('#peerList').addEventListener('click', (e) => {
    const head = e.target.closest('.folder-head');
    if (head) {
      const folder = head.dataset.folder || '';
      if (S.collapsedPeer.has(folder)) S.collapsedPeer.delete(folder);
      else S.collapsedPeer.add(folder);
      renderPeer();
      return;
    }
    const row = e.target.closest('.row');
    if (!row) return;
    const hash = row.dataset.hash;
    const btn = e.target.closest('button');
    if (btn && btn.dataset.act === 'add') {
      addToQueue(hash);
      return;
    }
    if (S.tracks.has(hash)) {
      playTrack(hash);
    } else {
      if (!S.peer || !S.peer.isOpen) return toast('对方不在线');
      S.peer.sendJson({ t: 'want', hash });
      toast('已请求对方发送…');
    }
  });

  $('#btnToggle').addEventListener('click', togglePlayback);
  $('#btnNext').addEventListener('click', () => requestNext(false));
  $('#btnPrev').addEventListener('click', () => requestPrev());
  $('#btnMode').addEventListener('click', () => cycleMode());
  $('#btnFetchAll').addEventListener('click', () => fetchAll());
  $('#btnCancelFetch').addEventListener('click', cancelFetch);
  $('#btnAddAll').addEventListener('click', addAllToQueue);
  bindQueueDrag();

  // 曲库搜索：点放大镜展开输入框
  $('#btnLibSearch').addEventListener('click', () => {
    const box = $('#libSearch');
    if (!box) return;
    box.hidden = !box.hidden;
    if (!box.hidden) {
      box.focus();
    } else {
      box.value = '';
      S.search = '';
      renderTracks();
    }
  });
  $('#libSearch').addEventListener('input', (e) => {
    S.search = e.target.value || '';
    renderTracks();
  });
  // 保险：任何一次点击都尝试把音频上下文唤醒（iOS 切后台后常会挂起）
  document.addEventListener(
    'click',
    () => {
      if (audioCtx && audioCtx.state === 'suspended') audioCtx.resume().catch(() => {});
      // 顺便把提示音的上下文建起来（必须有手势，否则会一直是挂起状态）
      const ctx = ensureBeepCtx();
      if (ctx && ctx.state === 'suspended') ctx.resume().catch(() => {});
    },
    true
  );
  $('#btnCallAccept').addEventListener('click', acceptCall);
  $('#btnCallReject').addEventListener('click', rejectCall);
  $('#btnSettings').addEventListener('click', openSettings);
  $('#btnImmerse').addEventListener('click', openImmerse);
  $('#btnExitImmerse').addEventListener('click', closeImmerse);
  $('#immPrev').addEventListener('click', () => requestPrev());
  $('#immNext').addEventListener('click', () => requestNext(false));
  $('#immToggle').addEventListener('click', togglePlayback);
  $('#immSeek').addEventListener('change', (e) => {
    const dur = S.audio.duration || 0;
    if (!dur) return;
    const pos = (Number(e.target.value) / 1000) * dur;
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
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') closeImmerse();
  });
  $('#btnReload').addEventListener('click', () => {
    // App 里有新安装包：交给系统浏览器下载，下完点安装即可
    if (S.apkUrl) {
      openExternal(S.apkUrl);
      toast('已交给浏览器下载，下载完点「安装」就行', 7000);
      return;
    }
    location.href = `./?t=${Date.now()}`;
  });
  $('#btnCheckUpdate').addEventListener('click', () => checkApkUpdate(true));
  $('#btnUpdateClose').addEventListener('click', () => ($('#updateBar').hidden = true));
  $('#btnSaveName').addEventListener('click', saveName);
  $('#btnExportChat').addEventListener('click', exportChat);
  $('#btnClearLib').addEventListener('click', clearLibrary);
  $('#btnDedup').addEventListener('click', cleanupDuplicates);
  $('#btnFillCovers').addEventListener('click', backfillCovers);
  // 安卓原生功能（网页里没有，点了也没关系）
  if ($('#btnNativeNotif')) $('#btnNativeNotif').addEventListener('click', () => nativeCall('requestNotifications'));
  if ($('#btnNativeBattery')) $('#btnNativeBattery').addEventListener('click', () => nativeCall('openAppSettings'));
  if ($('#btnNativeFullscreen'))
    $('#btnNativeFullscreen').addEventListener('click', () => nativeCall('openFullScreenSettings'));
  $('#optDuck').addEventListener('change', (e) => {
    S.duckEnabled = !!e.target.checked;
    try {
      localStorage.setItem('lt-duck', S.duckEnabled ? '1' : '0');
    } catch {}
    applyDuckForCall();
    if (S.callMode === 'active') {
      toast(S.duckEnabled ? '通话时音乐自动降到 20%' : '通话时不再降低音乐音量');
    }
  });
  $('#optSound').addEventListener('change', (e) => {
    S.soundOn = !!e.target.checked;
    try {
      localStorage.setItem('lt-sound', S.soundOn ? '1' : '0');
    } catch {}
    if (S.soundOn) beep();
    toast(S.soundOn ? '新消息会响一下' : '新消息不再响');
  });
  $('#optPrefetch').addEventListener('change', (e) => {
    S.autoPrefetch = !!e.target.checked;
    try {
      localStorage.setItem('lt-autoprefetch', S.autoPrefetch ? '1' : '0');
    } catch {}
    toast(S.autoPrefetch ? '会自动提前下载接下来的 3 首' : '已关闭自动下载（点歌时才下）');
    if (S.autoPrefetch) schedulePrefetch(300);
  });
  $('#optAutoConnect').addEventListener('change', (e) => {
    S.autoConnect = !!e.target.checked;
    try {
      localStorage.setItem('lt-autoconnect', S.autoConnect ? '1' : '0');
    } catch {}
    toast(S.autoConnect ? '下次打开会自动连回上次的房间' : '已关闭自动连接');
  });
  $('#camDevice').addEventListener('change', async (e) => {
    S.camDeviceId = e.target.value || '';
    try {
      localStorage.setItem('lt-cam-dev', S.camDeviceId);
    } catch {}
    if (S.callStream && S.camOn) {
      // 正在视频通话 → 立刻换过去
      await switchCameraToDevice(S.camDeviceId);
    } else {
      toast(S.camDeviceId ? '摄像头选好了（下次通话生效）' : '摄像头改回系统默认');
    }
  });
  $('#micDevice').addEventListener('change', (e) => {
    S.micDeviceId = e.target.value || '';
    try {
      localStorage.setItem('lt-mic-dev', S.micDeviceId);
    } catch {}
    toast(S.micDeviceId ? '麦克风选好了（下次通话生效）' : '麦克风改回系统默认');
  });
  $('#btnRefreshDevices').addEventListener('click', () => refreshDeviceList());
  $('#btnGrantDevices').addEventListener('click', async () => {
    try {
      if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) return toast('这台设备不支持');
      const s = await navigator.mediaDevices.getUserMedia({ audio: true, video: true });
      s.getTracks().forEach((t) => t.stop());
      toast('授权完成');
    } catch (err) {
      toast('授权失败：' + (err && err.name ? err.name : err), 3500);
    }
    await refreshDeviceList();
  });
  $('#btnCloseSettings').addEventListener('click', () => {
    const dlg = $('#dlgSettings');
    if (dlg && dlg.close) {
      try {
        dlg.close();
      } catch {}
    } else if (dlg) dlg.removeAttribute('open');
  });
  // 对话框关掉（按钮或 Esc）→ 把 toast 放回 body，免得它留在已关闭的 dialog 里
  const dlgSettingsEl = $('#dlgSettings');
  if (dlgSettingsEl) {
    dlgSettingsEl.addEventListener('close', () => {
      const t = $('#toast');
      if (t && t.parentElement !== document.body) {
        document.body.appendChild(t);
        t.hidden = true;
      }
    });
  }
  $('#queueList').addEventListener('click', (e) => {
    const row = e.target.closest('.row');
    if (!row) return;
    const hash = row.dataset.hash;
    if (e.target.closest('button')) return removeFromQueue(hash);
    if (S.tracks.has(hash)) playTrack(hash);
    else toast('这首不在本地，先传过来');
  });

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
    clearUnread();
  });

  // 打开聊天、聚焦输入框、滚到底就当作“已读”
  $('#chatInput').addEventListener('focus', clearUnread);
  $('#chatLog').addEventListener('click', clearUnread);
  $('#chatLog').addEventListener('scroll', () => {
    const box = $('#chatLog');
    if (box.scrollHeight - box.scrollTop - box.clientHeight < 40) clearUnread();
  });

  $('#btnDiag').addEventListener('click', () => {
    const el = $('#diag');
    el.hidden = !el.hidden;
  });
  $('#btnCall').addEventListener('click', toggleCall);
  $('#btnVideo').addEventListener('click', toggleVideoCall);
  $('#btnMute').addEventListener('click', toggleMute);
  $('#btnCamToggle').addEventListener('click', toggleCamera);
  $('#btnFlipCam').addEventListener('click', flipCamera);
  $('#btnVideoMute').addEventListener('click', toggleMute);
  $('#btnVideoHangup').addEventListener('click', () => endCall(true));
  $('#btnMiniVideo').addEventListener('click', () => setMiniVideo(true));
  $('#btnRestoreVideo').addEventListener('click', () => setMiniVideo(false));
  bindMiniDrag();
  $('#btnDiagClose').addEventListener('click', () => ($('#diag').hidden = true));
  $('#btnResync').addEventListener('click', resync);

  S.audio.addEventListener('loadedmetadata', updateTimes);
  S.audio.addEventListener('play', () => {
    uiPlaying(true);
    // 一首新歌开始放，记一次
    if (S.currentHash && S.currentHash !== S.playedHash) {
      S.playedHash = S.currentHash;
      S.stats.songs += 1;
      dayStats().songs += 1;
      saveStats();
    }
  });
  S.audio.addEventListener('pause', () => uiPlaying(false));
  // 一首放完：只有发起方决定下一首，然后广播出去，两边自然一致
  S.audio.addEventListener('ended', () => {
    S.playedHash = ''; // 让单曲循环也能被计一次
    if (!S.isHost) return;
    nextTrack(true);
  });
  // 发起方切到别的 App / 锁屏时，主动发一个暂停，别让对方一个人往下播
  document.addEventListener('visibilitychange', () => {
    // 安卓前台服务在跑（nativeKeepAlive）时，熄屏/切后台也能继续播放，不要暂停
    if (document.hidden && S.isHost && !S.audio.paused && !nativeKeepAlive()) {
      hostPause();
      toast('你切走了，已同步暂停', 3000);
    }
    // 批量传歌时切后台，系统可能把页面冻住导致传输中断
    if (document.hidden && S.batch && !S.batch.warned) {
      S.batch.warned = true;
      toast('切到后台可能会中断传歌，建议留在当前页面', 5000);
    }
    // 回到前台：清掉系统通知（消息 / 来电），重新申请常亮，继续传
    if (!document.hidden) {
      nativeCall('clearMessages');
      nativeCall('cancelCall');
      if (S.batch) {
        acquireWakeLock();
        if (!S.incoming && S.peer && S.peer.isOpen) resumeFetch();
      }
      // 从后台回来：连接可能已经半死。给一次机会（立刻 ping），
      // 没回应的话 ping 循环 15 秒后会判定超时并自动重连
      if (S.mqtt && !S.stopped) {
        if (S.peer && S.peer.isOpen) {
          S.lastRecvAt = performance.now();
          try {
            S.peer.sendJson({ t: 'ping', t0: performance.now() });
          } catch {}
        } else if (!S.peer) {
          setTimeout(() => {
            if (!S.stopped && S.mqtt && !S.peer) sayHello();
          }, 500);
        }
      }
      // iOS 切后台会把摄像头轨道掐断 → 回来时重新打开
      if (S.callMode === 'active' && S.camOn) {
        const vt = S.callStream && S.callStream.getVideoTracks()[0];
        if (!vt || vt.readyState !== 'live') refreshVideoTrack();
      }
      // 回到前台：视频可能被系统停住了，把画面重新播起来（iOS 黑屏常见）
      if (S.callMode === 'active') {
        const vo = $('#videoOverlay');
        if (vo && !vo.hidden) {
          showLocalPreview();
          const rv = $('#remoteVideo');
          if (rv && rv.srcObject) rv.play().catch(() => {});
        }
      }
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
  if (btn) {
    btn.textContent = on ? '❚❚' : '▶';
    btn.title = on ? '暂停' : '播放';
  }
  syncImmerse();
  updateMediaSession(S.tracks.get(S.currentHash), !!on);
}

function scrollChat() {
  const box = $('#chatLog');
  box.scrollTop = box.scrollHeight;
}

function trackRowHtml(t) {
  const art = t.cover
    ? `<img class="row-art" src="${t.cover}" alt="" loading="lazy" />`
    : '<span class="row-art row-art-none">♪</span>';
  return `
      <div class="row ${S.currentHash === t.hash ? 'on' : ''}" data-hash="${t.hash}" title="${escapeHtml(t.name)}">
        ${art}
        <div class="row-main">
          <div class="row-title">${escapeHtml(t.name)}</div>
          <div class="row-sub">${humanSize(t.size)} · ${fmtTime(t.duration || 0)}</div>
        </div>
        <div class="row-acts">
          <button class="btn small" data-act="play" title="播放">▶</button>
          <button class="btn small ghost" data-act="next" title="下一首播放">⏭</button>
          <button class="btn small ghost" data-act="add" title="加入播放列表">＋</button>
          <button class="btn small ghost" data-act="del" title="从本地删除">✕</button>
        </div>
      </div>`;
}

function sortedTracksOf(folder) {
  return [...S.tracks.values()]
    .filter((t) => (t.folder || '') === folder)
    .sort((a, b) => a.name.localeCompare(b.name, 'zh'));
}

/** 按曲库当前的显示顺序（分类在前、分类内按名称）列出全部歌曲 */
function allTracksInViewOrder() {
  const all = [...S.tracks.values()];
  const folders = [...new Set(all.map((t) => t.folder || ''))];
  folders.sort((a, b) => (a === '' ? 1 : b === '' ? -1 : a.localeCompare(b, 'zh')));
  const out = [];
  for (const f of folders) out.push(...sortedTracksOf(f));
  return out;
}

function renderTracks() {
  const box = $('#trackList');
  const q = (S.search || '').trim().toLowerCase();
  const all = [...S.tracks.values()].filter(
    (t) => !q || t.name.toLowerCase().includes(q) || (t.folder || '').toLowerCase().includes(q)
  );
  if (!all.length) {
    box.innerHTML = q ? '<div class="hint" style="padding:10px 4px">没有匹配的歌</div>' : '';
    updateHints();
    return;
  }
  const folders = [...new Set(all.map((t) => t.folder || ''))];
  const byName = (a, b) => a.name.localeCompare(b.name, 'zh');
  // 只有散装歌曲时不出分组头，保持原来的干净样子
  if (folders.length === 1 && !folders[0]) {
    box.innerHTML = all.slice().sort(byName).map(trackRowHtml).join('');
    updateHints();
    return;
  }
  folders.sort((a, b) => (a === '' ? 1 : b === '' ? -1 : a.localeCompare(b, 'zh')));
  box.innerHTML = folders
    .map((folder) => {
      const tracks = all.filter((t) => (t.folder || '') === folder).sort(byName);
      const collapsed = S.collapsedFolders.has(folder);
      return `
        <div class="folder-head" data-folder="${escapeHtml(folder)}">
          <div class="folder-name">
            <span class="folder-caret">${collapsed ? '▸' : '▾'}</span>
            ${escapeHtml(folder || '未分类')}
            <span class="folder-count">${tracks.length}</span>
          </div>
          <button class="btn small ghost" data-act="playfolder">播放全部</button>
        </div>` + (collapsed ? '' : tracks.map(trackRowHtml).join(''));
    })
    .join('');
  updateHints();
}

/** 把一批歌追加进播放列表（发起方执行，统一广播一次） */
function queueAppend(hashes) {
  let added = 0;
  let dup = 0;
  for (const h of hashes) {
    if (!S.tracks.has(h)) continue;
    if (S.queue.includes(h)) {
      dup += 1;
      continue;
    }
    S.queue.push(h);
    added += 1;
  }
  if (added && S.queueIndex < 0) S.queueIndex = S.queue.length - 1;
  return { added, dup };
}

/** 曲库「全部加入」：按当前分类顺序一次性加进播放列表 */
function addAllToQueue() {
  const list = allTracksInViewOrder().map((t) => t.hash);
  if (!list.length) return toast('曲库还是空的');
  if (!S.isHost && S.peer && S.peer.isOpen) {
    S.peer.sendJson({ t: 'q-add-many', list });
    toast(`已请对方把 ${list.length} 首加进播放列表`);
    return;
  }
  const { added, dup } = queueAppend(list);
  renderQueue();
  broadcastQueue();
  toast(
    added
      ? `已加入 ${added} 首${dup ? `，${dup} 首已在列表里` : ''}`
      : '这些歌都已在播放列表里',
    4000
  );
}

/** 把一个分类一次性放进播放列表并从第一首开始 */
async function playFolder(folder) {
  const tracks = sortedTracksOf(folder);
  if (!tracks.length) return;
  S.queue = tracks.map((t) => t.hash);
  S.queueIndex = 0;
  renderQueue();
  broadcastQueue();
  await playTrack(S.queue[0]);
  toast(`开始播放「${folder || '未分类'}」共 ${tracks.length} 首`, 2400);
}

function renderPeer() {
  const box = $('#peerList');
  const list = [...S.peerTracks.values()];
  if (!list.length) {
    box.innerHTML = '';
    return;
  }
  const rowHtml = (t) => {
    const have = S.tracks.has(t.hash);
    return `
      <div class="row" data-hash="${t.hash}">
        <div class="row-main">
          <div class="row-title">${escapeHtml(t.name)}</div>
          <div class="row-sub">${humanSize(t.size)} ${have ? '· 本地已有' : '· 需要传输'}</div>
        </div>
        <button class="btn small">${have ? '播放' : '传给我'}</button>
        ${have ? '<button class="btn small ghost" data-act="add" title="加入播放列表">＋</button>' : ''}
      </div>`;
  };
  const byName = (a, b) => a.name.localeCompare(b.name, 'zh');
  const folders = [...new Set(list.map((t) => t.folder || ''))];
  // 对方都是散装歌 / 老版本没带 folder：不出分组头，和以前一样
  if (folders.length === 1 && !folders[0]) {
    box.innerHTML = list.slice().sort(byName).map(rowHtml).join('');
    return;
  }
  folders.sort((a, b) => (a === '' ? 1 : b === '' ? -1 : a.localeCompare(b, 'zh')));
  box.innerHTML = folders
    .map((folder) => {
      const tracks = list.filter((t) => (t.folder || '') === folder).sort(byName);
      const collapsed = S.collapsedPeer.has(folder);
      return `
        <div class="folder-head" data-folder="${escapeHtml(folder)}">
          <div class="folder-name">
            <span class="folder-caret">${collapsed ? '▸' : '▾'}</span>
            ${escapeHtml(folder || '未分类')}
            <span class="folder-count">${tracks.length}</span>
          </div>
        </div>` + (collapsed ? '' : tracks.map(rowHtml).join(''));
    })
    .join('');
}

function renderNow(track) {
  $('#nowTitle').textContent = track ? track.name : '还没有在放歌';
  $('#nowSub').textContent = track ? `${humanSize(track.size)} · ${fmtTime(track.duration || 0)}` : '';
  $('#durTime').textContent = fmtTime(track ? track.duration || 0 : 0);
  applyCover(track);
  updateMediaSession(track, !S.audio.paused);
  // 记下「最近一次播放时间」：存储满了优先删最久没听的
  if (track && track.hash) {
    track.lastPlayedAt = Date.now();
    clearTimeout(renderNow._saveT);
    renderNow._saveT = setTimeout(() => {
      try {
        store.putTrack(track).catch(() => {});
      } catch {}
    }, 4000);
  }
}

/** 把封面铺到播放器、沉浸模式的封套上 */
function applyCover(track) {
  const cover = (track && track.cover) || '';
  const el = $('#cover');
  if (el) {
    el.classList.toggle('has-art', !!cover);
    el.style.backgroundImage = cover ? `url("${cover}")` : '';
  }
  const sleeve = $('#sleeve');
  if (sleeve) {
    sleeve.classList.toggle('has-art', !!cover);
    sleeve.style.backgroundImage = cover ? `url("${cover}")` : '';
  }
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
  syncImmerse();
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

  // 提醒：声音 + 顶部提示 + 未读数
  beep();
  markUnread();
  toast(`${S.peerName || '对方'}：${m.text.slice(0, 40)}`, 3200);
  // 页面在后台（熄屏 / 切走了）：走系统通知栏，别让消息悄悄漏掉
  if (document.hidden) nativeCall('notifyMessage', S.peerName || '对方', String(m.text || '').slice(0, 120));
  try {
    navigator.vibrate && navigator.vibrate(60);
  } catch {}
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
  await removeTrackSilently(hash);
  renderTracks();
  sendLib();
}

/** 不弹确认的删除（清理重复时用） */
async function removeTrackSilently(hash) {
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
  const qi = S.queue.indexOf(hash);
  if (qi >= 0) {
    S.queue.splice(qi, 1);
    if (S.queueIndex >= S.queue.length) S.queueIndex = S.queue.length - 1;
    renderQueue();
  }
}

/** 判断是不是同一首歌：去扩展名、去结尾的 (2) 副本标记、忽略大小写和空白 */
function normName(name) {
  return String(name || '')
    .replace(/\.[a-z0-9]{1,5}$/i, '')
    .replace(/\s*[（(]\d+[)）]\s*$/, '')
    .replace(/\s+/g, ' ')
    .trim()
    .toLowerCase();
}

/** 找出同名但内容不同的歌（多半是不同码率或重复导入） */
function findDuplicates() {
  const map = new Map();
  for (const t of S.tracks.values()) {
    const key = normName(t.name);
    if (!key) continue;
    if (!map.has(key)) map.set(key, []);
    map.get(key).push(t);
  }
  return [...map.values()].filter((g) => g.length > 1);
}

/** 给已经导入的老歌补封面（封面功能是后加的，之前的歌没存过图） */
async function backfillCovers() {
  const list = [...S.tracks.values()].filter((t) => !t.cover && t.blob);
  if (!list.length) return toast('所有歌都已有封面了');
  let done = 0;
  let found = 0;
  for (const t of list) {
    done += 1;
    showTransfer(`读取封面 ${done}/${list.length} · ${t.name}`, done / list.length);
    const cover = await readCover(t.blob);
    if (!cover) continue;
    t.cover = cover;
    try {
      await store.putTrack(t);
      found += 1;
    } catch {}
  }
  hideTransfer();
  renderTracks();
  applyCover(S.tracks.get(S.currentHash));
  toast(`补全完成：${found}/${list.length} 首找到了封面`, 5000);
}

async function cleanupDuplicates() {
  const groups = findDuplicates();
  if (!groups.length) return toast('没发现重复歌曲');
  const extra = groups.reduce((n, g) => n + g.length - 1, 0);
  if (
    !confirm(
      `发现 ${groups.length} 组重复，共多出 ${extra} 首。\n每组保留体积最大（音质最好）的一份，其余删除？`
    )
  ) {
    return;
  }
  let removed = 0;
  for (const group of groups) {
    const keep = group.slice().sort((a, b) => (b.size || 0) - (a.size || 0))[0];
    for (const t of group) {
      if (t.hash === keep.hash) continue;
      await removeTrackSilently(t.hash);
      removed += 1;
    }
  }
  renderTracks();
  sendLib();
  broadcastQueue();
  updateSettingsView();
  toast(`已清理 ${removed} 首重复歌曲`, 4000);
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
    `视口        ${window.innerWidth}×${window.innerHeight} · 文档宽 ${document.documentElement.scrollWidth}`,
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
    `通话        ${({ idle: '未开启', calling: '呼叫中', ringing: '响铃中', active: S.muted ? '进行中（静音）' : '进行中' })[S.callMode]}`,
    `播放列表    ${S.queue.length} 首 · ${MODE_LABEL[S.queueMode]} · 第 ${S.queueIndex + 1 || 0} 首`,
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
