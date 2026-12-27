// 信令：只用来交换“怎么连”的几 KB 信息，连上之后不传任何业务数据。
// 用公共 MQTT 服务器做撮合，所有内容是加密的（口令派生密钥）。
// 同时连所有公共服务器：只要有一台双方都能连上，就能撮合到 —— 不靠轮换碰运气。

import { b64url, unb64url } from './util.js';

/** 实测可用的公共 MQTT over WebSocket 服务器 */
export const DEFAULT_BROKERS = [
  'wss://broker.emqx.io:8084/mqtt',
  'wss://test.mosquitto.org:8081/mqtt',
  'wss://mqtt-dashboard.com:8884/mqtt',
];

async function deriveKey(pin) {
  const enc = new TextEncoder();
  const base = await crypto.subtle.importKey('raw', enc.encode(pin || '0000'), 'PBKDF2', false, [
    'deriveKey',
  ]);
  return crypto.subtle.deriveKey(
    {
      name: 'PBKDF2',
      salt: enc.encode('listen-together-v1'),
      iterations: 120000,
      hash: 'SHA-256',
    },
    base,
    { name: 'AES-GCM', length: 256 },
    false,
    ['encrypt', 'decrypt']
  );
}

export class MqttLink extends EventTarget {
  constructor({ room, pin, id, brokers = DEFAULT_BROKERS }) {
    super();
    this.room = room;
    this.pin = pin || '0000';
    this.id = id;
    this.brokers = Array.isArray(brokers) && brokers.length ? brokers.slice() : DEFAULT_BROKERS.slice();
    this.topic = `lt/v1/${room}`;
    this.clients = new Map(); // url -> mqtt client（同时连多台）
    this.key = null;
    this.ready = false;
    this._seen = new Set(); // 同一条消息从两台服务器各收到一次时去重
  }

  /** 当前有几台服务器是连着的 */
  onlineCount() {
    let n = 0;
    for (const c of this.clients.values()) if (c.connected) n += 1;
    return n;
  }

  _setReady(v) {
    if (this.ready === v) return;
    this.ready = v;
    this.dispatchEvent(new CustomEvent(v ? 'ready' : 'close'));
  }

  /** 同时连所有服务器：第一台连上就成功，其余几台继续在后台连（连上就一起用） */
  async connect() {
    this.key = await deriveKey(this.pin);
    if (typeof window.mqtt === 'undefined') throw new Error('MQTT 组件没有加载');

    await new Promise((resolve, reject) => {
      let fail = 0;
      let done = false;
      const total = this.brokers.length;
      const timer = setTimeout(() => {
        if (done) return;
        done = true;
        reject(new Error('连接公共信令超时，可能是网络限制'));
      }, 12000);

      for (const url of this.brokers) {
        this._openBroker(url).then(
          () => {
            if (done) return;
            done = true;
            clearTimeout(timer);
            resolve();
          },
          () => {
            fail += 1;
            if (fail === total && !done) {
              done = true;
              clearTimeout(timer);
              reject(new Error('所有信令服务器都连不上，检查网络'));
            }
          }
        );
      }
    });
  }

  /** 连一台：订阅成功就 resolve；失败 reject 并从 clients 里删掉 */
  _openBroker(url) {
    return new Promise((resolve, reject) => {
      const client = window.mqtt.connect(url, {
        clientId: `lt_${this.id}_${Math.random().toString(16).slice(2, 6)}`,
        clean: true,
        reconnectPeriod: 2500,
        connectTimeout: 8000,
        keepalive: 30,
      });
      this.clients.set(url, client);
      let settled = false;

      const cleanup = () => {
        clearTimeout(timer);
        client.removeListener('connect', onConnect);
        client.removeListener('error', onError);
      };

      const fail = (err) => {
        if (settled) return;
        settled = true;
        cleanup();
        try {
          client.end(true);
        } catch {}
        this.clients.delete(url);
        reject(err);
      };

      const timer = setTimeout(() => {
        fail(new Error('连接公共信令超时，可能是网络限制'));
      }, 12000);

      const onError = (err) => {
        fail(new Error('信令连接失败：' + (err && err.message ? err.message : err)));
      };

      const onConnect = () => {
        client.subscribe(this.topic, { qos: 0 }, (err) => {
          if (err) {
            fail(err);
            return;
          }
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          client.removeListener('connect', onConnect);
          client.removeListener('error', onError);

          // 之后网络抖动产生的 error 事件必须有人接，否则会抛异常打断页面
          client.on('error', (e) => {
            if (this.clients.get(url) !== client) return;
            console.warn('信令错误', e && e.message);
          });
          // mqtt.js 会每 2.5 秒自动重连：重连成功后要重新订阅
          // （clean session 下服务器会忘掉订阅）
          client.on('connect', () => {
            if (this.clients.get(url) !== client) return;
            client.subscribe(this.topic, { qos: 0 }, (e2) => {
              if (e2) console.warn('重新订阅信令失败', e2 && e2.message);
            });
            if (this.ready) this.dispatchEvent(new CustomEvent('ready'));
            else this._setReady(true);
          });
          client.on('close', () => {
            if (this.clients.get(url) !== client) return;
            this._setReady(this.onlineCount() > 0);
          });
          client.on('message', (topic, payload) => {
            if (this.clients.get(url) !== client) return;
            this._onRaw(payload);
          });

          this._setReady(true);
          resolve();
        });
      };

      client.on('connect', onConnect);
      client.on('error', onError);
      client.once('error', () => {});
    });
  }

  async _onRaw(payload) {
    try {
      const outer = JSON.parse(payload.toString());
      if (!outer || !outer.p) return;
      // 同一条消息会从多台服务器各来一次（内容一样）→ 只处理一次
      if (this._seen.has(outer.p)) return;
      this._seen.add(outer.p);
      if (this._seen.size > 60) {
        const first = this._seen.values().next().value;
        this._seen.delete(first);
      }
      const buf = unb64url(outer.p);
      const iv = buf.subarray(0, 12);
      const ct = buf.subarray(12);
      const plain = await crypto.subtle.decrypt({ name: 'AES-GCM', iv }, this.key, ct);
      const msg = JSON.parse(new TextDecoder().decode(plain));
      if (!msg || msg.id === this.id) return; // 忽略自己发的
      this.dispatchEvent(new CustomEvent('signal', { detail: msg }));
    } catch {
      // 解密失败（口令不对）或格式不对，直接忽略
    }
  }

  async publish(obj) {
    const live = [...this.clients.values()].filter((c) => c.connected);
    if (!live.length) throw new Error('信令未连接');
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const data = new TextEncoder().encode(JSON.stringify({ ...obj, id: this.id }));
    const ct = new Uint8Array(
      await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, this.key, data)
    );
    const buf = new Uint8Array(iv.length + ct.length);
    buf.set(iv, 0);
    buf.set(ct, iv.length);
    const payload = JSON.stringify({ p: b64url(buf) });
    for (const c of live) {
      try {
        c.publish(this.topic, payload, { qos: 0 });
      } catch {}
    }
  }

  close() {
    for (const c of this.clients.values()) {
      try {
        c.end(true);
      } catch {}
    }
    this.clients.clear();
    this.ready = false;
  }
}
