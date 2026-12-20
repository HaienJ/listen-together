// 信令：只用来交换“怎么连”的几 KB 信息，连上之后不传任何业务数据。
// 这里用公共 MQTT 服务器做撮合，所有内容是加密的（口令派生密钥）。

import { b64url, unb64url } from './util.js';

const DEFAULT_BROKER = 'wss://broker.emqx.io:8084/mqtt';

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
  constructor({ room, pin, id, broker = DEFAULT_BROKER }) {
    super();
    this.room = room;
    this.pin = pin || '0000';
    this.id = id;
    this.broker = broker;
    this.topic = `lt/v1/${room}`;
    this.client = null;
    this.key = null;
    this.ready = false;
  }

  async connect() {
    this.key = await deriveKey(this.pin);
    if (typeof window.mqtt === 'undefined') throw new Error('MQTT 组件没有加载');

    return new Promise((resolve, reject) => {
      const client = window.mqtt.connect(this.broker, {
        clientId: `lt_${this.id}_${Math.random().toString(16).slice(2, 6)}`,
        clean: true,
        reconnectPeriod: 2500,
        connectTimeout: 8000,
        keepalive: 30,
      });
      this.client = client;

      const timer = setTimeout(() => {
        cleanup();
        reject(new Error('连接公共信令超时，可能是网络限制'));
      }, 12000);

      const cleanup = () => {
        clearTimeout(timer);
        client.removeListener('connect', onConnect);
        client.removeListener('error', onError);
      };

      const onConnect = () => {
        client.subscribe(this.topic, { qos: 0 }, (err) => {
          if (err) {
            cleanup();
            reject(err);
            return;
          }
          this.ready = true;
          cleanup();
          // 之后网络抖动产生的 error 事件必须有人接，否则会抛异常打断页面
          client.on('error', (e) => console.warn('信令错误', e && e.message));
          // mqtt.js 会每 2.5 秒自动重连：重连成功后要重新订阅
          // （clean session 下服务器会忘掉订阅），并通知页面「信令又通了」
          client.on('connect', () => {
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
        cleanup();
        reject(new Error('信令连接失败：' + (err && err.message ? err.message : err)));
      };

      client.on('connect', onConnect);
      client.on('error', onError);
      client.once('error', () => {});
      client.on('message', (topic, payload) => this._onRaw(payload));
      client.on('close', () => {
        this.ready = false;
        this.dispatchEvent(new CustomEvent('close'));
      });
    });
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
