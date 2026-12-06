// 信令层真实通信测试（需要联网，所以不放进 npm test）
// 跑法： node tests/mqtt.e2e.mjs
import { readFileSync } from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, '..');

// 把浏览器版 mqtt 挂到 window 上，模拟页面环境
// mqtt 会自己判断“是不是浏览器”，这里把必要的全局变量伪装出来
globalThis.window = globalThis;
globalThis.document = { URL: 'https://localhost/' };
globalThis.location = { protocol: 'https:' };
// 浏览器里有 Worker（mqtt 用它做后台心跳），Node 里没有，给个空壳
globalThis.Worker = class {
  constructor() {}
  postMessage() {}
  terminate() {}
  addEventListener() {}
  removeEventListener() {}
};
const bundle = readFileSync(join(root, 'vendor', 'mqtt.min.js'), 'utf8');
// 这个包是 "var mqtt = (...)" 的形式，在函数里跑完把它取出来
globalThis.window.mqtt = new Function(bundle + '\nreturn mqtt;')();
if (!globalThis.window.mqtt) {
  console.error('✗ mqtt 未加载');
  process.exit(1);
}

const { MqttLink } = await import(pathToFileURL(join(root, 'js', 'signaling.js')).href);

const room = 'e2e' + Math.random().toString(36).slice(2, 7);
const pin = '4321';
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

function once(target, type, timeout = 8000) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('等待 ' + type + ' 超时')), timeout);
    target.addEventListener(
      type,
      (e) => {
        clearTimeout(t);
        resolve(e.detail);
      },
      { once: true }
    );
  });
}

let failed = 0;
const check = (ok, label) => {
  console.log((ok ? '✓ ' : '✗ ') + label);
  if (!ok) failed++;
};

const a = new MqttLink({ room, pin, id: 'aaa0001' });
const b = new MqttLink({ room, pin, id: 'bbb0002' });
const c = new MqttLink({ room, pin: '9999', id: 'ccc0003' }); // 口令不同，不该收到

await Promise.all([a.connect(), b.connect(), c.connect()]);
console.log('三个客户端都已连上公共信令');

let cGot = false;
c.addEventListener('signal', () => (cGot = true));

const gotB = once(b, 'signal');
const gotA = once(a, 'signal');

await a.publish({ t: 'hello', at: 1 });
const msgB = await gotB;
check(msgB.t === 'hello' && msgB.id === 'aaa0001', 'B 收到 A 的 hello，且能认出是谁发的');

await b.publish({ t: 'hello', at: 2 });
const msgA = await gotA;
check(msgA.id === 'bbb0002', 'A 收到 B 的 hello（双向通）');

// 附带一段接近真实大小的 SDP，验证加密 + 传输不会截断
const fakeSdp = 'v=0\r\no=- 123 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n' + 'a=candidate:1 1 udp 2 1.2.3.4 5000 typ host\r\n'.repeat(80);
const gotBig = once(b, 'signal');
await a.publish({ t: 'offer', sdp: { type: 'offer', sdp: fakeSdp } });
const big = await gotBig;
check(big.sdp.sdp.length > 2500, `能传 2.5KB 以上的 SDP（实收 ${big.sdp.sdp.length} 字节）`);
check(big.sdp.sdp === fakeSdp, '大消息内容没有被截断或改坏');

await wait(800);
check(cGot === false, '口令不同的第三方收不到任何内容');

a.close();
b.close();
c.close();
await wait(300);

console.log(failed === 0 ? '\n全部通过' : `\n${failed} 项失败`);
process.exit(failed === 0 ? 0 : 1);
