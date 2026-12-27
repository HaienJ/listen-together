// 信令：只用来交换“怎么连”的几 KB 信息，连上之后不传任何业务数据。
// 这里用公共 MQTT 服务器做撮合，所有内容是加密的（口令派生密钥）。
// 有多台公共服务器：第一台连不上就自动换下一台；等不到对方时也会轮换。

import { b64url, unb64url } from './util.js';

/** 按“先试哪台”的固定顺序排；实测可用的公共 MQTT over WebSocket 服务器 */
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
  constructor({ room, pin, id, broker, brokers = DEFAULT_BROKERS }) {
    super();
    this.room = room;
    this.pin = pin || '0000';
    this.id = id;
    this.brokers = Array.isArray(brokers) && brokers.length ? brokers.slice() : DEFAULT_BROKERS.slice();
    this.brokerIndex = broker ? Math.max(0, this.brokers.indexOf(broker)) : 0;
    this.broker = this.brokers[this.brokerIndex];
    this.topic = `lt/v1/${room}`;
    this.client = null;
    this.key = null;
    this.ready = false;
  }

  /** 依次试所有信令服务器，连上哪台用哪台 */
  async connect() {
    this.key = await deriveKey(this.pin);
    if (typeof window.mqtt === 'undefined') throw new Error('MQTT 组件没有加载');

    let lastErr = null;
    const start = this.brokerIndex; // 固定起点（循环里会改 brokerIndex，不能拿它算）
    for (let i = 0; i < this.brokers.length; i++) {
      const idx = (start + i) % this.brokers.length;
      this.brokerIndex = idx;
      this.broker = this.brokers[idx];
      try {
        await this._connectCurrent();
        return;
      } catch (err) {
        lastErr = err;
        console.warn('信令服务器连不上，换下一台：', this.broker, err && err.message);
      }
    }
    throw lastErr || new Error('所有信令服务器都连不上，检查网络');
  }

  /** 连当前这台（this.broker） */
  _connectCurrent() {
    return new Promise((resolve, reject) => {
      const client = window.mqtt.connect(this.broker, {
        clientId: `lt_${this.id}_${Math.random().toString(16).slice(2, 6)}`,
        clean: true,
        reconnectPeriod: 2500,
        connectTimeout: 8000,
        keepalive: 30,
      });
      this.client = client;

      let settled = false;
      const fail = (err) => {
        if (settled) return;
        settled = true;
        cleanup();
        try {
          client.end(true);
        } catch {}
        reject(err);
      };

      const timer = setTimeout(() => {
        fail(new Error('连接公共信令超时，可能是网络限制'));
      }, 12000);

      const cleanup = () => {
        clearTimeout(timer);
        client.removeListener('connect', onConnect);
        client.removeListener('error', onError);
      };

      const onConnect = () => {
        client.subscribe(this.topic, { qos: 0 }, (err) => {
          if (err) {
            fail(err);
            return;
          }
          if (settled) return;
          settled = true;
          this.ready = true;
          cleanup();
          // 之后网络抖动产生的 error 事件必须有人接，否则会抛异常打断页面
          client.on('error', (e) => {
            if (this.client !== client) return;
            console.warn('信令错误', e && e.message);
          });
          // mqtt.js 会每 2.5 秒自动重连：重连成功后要重新订阅
          // （clean session 下服务器会忘掉订阅），并通知页面「信令又通了」
          client.on('connect', () => {
            if (this.client !== client) return; // 已经换到别的信令服务器了
            this.ready = true;
            client.subscribe(this.topic, { qos: 0 }, (e2) => {
              if (e2) console.warn('重新订阅信令失败', e2 && e2.message);
            });
            this.dispatchEvent(new CustomEvent('ready'));
          });
          this.dispatchEvent(new CustomEvent('ready'));
          resolve();
        });
      };

      const onError = (err) => {
        fail(new Error('信令连接失败：' + (err && err.message ? err.message : err)));
      };

      client.on('connect', onConnect);
      client.on('error', onError);
      client.once('error', () => {});
      client.on('message', (topic, payload) => {
        if (this.client !== client) return;
        this._onRaw(payload);
      });
      client.on('close', () => {
        if (this.client !== client) return; // 已经换到别的信令服务器了
        this.ready = false;
        this.dispatchEvent(new CustomEvent('close'));
      });
    });
  }

  /**
   * 还在等对方时换下一台信令服务器。
   * 两边会按同样的顺序、同样的节奏轮换，转一圈总能在同一台上遇到。
   */
  async nextBroker() {
    if (this._switching) return false;
    this._switching = true;
    try {
      try {
        this.client && this.client.end(true);
      } catch {}
      this.client = null;
      this.ready = false;
      this.brokerIndex = (this.brokerIndex + 1) % this.brokers.length;
      this.broker = this.brokers[this.brokerIndex];
      await this._connectCurrent();
      return true;
    } catch (err) {
      console.warn('换信令服务器失败：', this.broker, err && err.message);
      return false;
    } finally {
      this._switching = false;
    }
  }

  async _onRaw(payload) {
    try {
      const outer = JSON.parse(payload.toString());
      if (!outer || !outer.p) return;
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
    if (!this.client || !this.client.connected) throw new Error('信令未连接');
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const data = new TextEncoder().encode(JSON.stringify({ ...obj, id: this.id }));
    const ct = new Uint8Array(
      await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, this.key, data)
    );
    const buf = new Uint8Array(iv.length + ct.length);
    buf.set(iv, 0);
    buf.set(ct, iv.length);
    this.client.publish(this.topic, JSON.stringify({ p: b64url(buf) }), { qos: 0 });
  }

  close() {
    if (this.client) {
      try {
        this.client.end(true);
      } catch {}
    }
    this.client = null;
    this.ready = false;
  }
}
