// 纯逻辑单元测试：时钟同步与漂移校正
import test from 'node:test';
import assert from 'node:assert/strict';
import { sampleOffset, pickOffset, targetPos, driftAction, SYNC } from '../js/sync-core.js';

test('两边时钟完全一致时 offset 为 0', () => {
  const s = sampleOffset(0, 10, 10, 20);
  assert.equal(s.rtt, 20);
  assert.equal(s.offset, 0);
});

test('对方时钟快 5000ms 时 offset 能被正确算出', () => {
  // t0=0 发出；5ms 后到对方（对方时钟 5005）；1ms 处理；再 5ms 回来（t3=11）
  const s = sampleOffset(0, 5005, 5006, 11);
  assert.equal(s.rtt, 10);
  assert.equal(s.offset, 5000);
});

test('pickOffset 选 RTT 最小的样本', () => {
  const samples = [
    { rtt: 120, offset: 100 },
    { rtt: 18, offset: 105 },
    { rtt: 60, offset: 99 },
  ];
  assert.equal(pickOffset(samples), 105);
});

test('pickOffset 只保留最近 keep 个', () => {
  const samples = [];
  for (let i = 0; i < 30; i++) samples.push({ rtt: 1000 - i, offset: i });
  // 最后 8 个是 i=22..29，rtt 从 978 递减到 971，最小的是 i=29
  assert.equal(pickOffset(samples, 8), 29);
});

test('样本为空时返回 0', () => {
  assert.equal(pickOffset([]), 0);
});

test('targetPos：暂停时就是 pos', () => {
  assert.equal(targetPos({ pos: 42, t0: 1000, playing: false }, 99999), 42);
});

test('targetPos：播放中按时间推进', () => {
  const st = { pos: 10, t0: 1000, playing: true, rate: 1 };
  assert.equal(targetPos(st, 3500), 12.5);
});

test('targetPos：空状态返回 0', () => {
  assert.equal(targetPos(null, 100), 0);
});

test('漂移：小于 80ms 不处理', () => {
  assert.equal(driftAction(30).mode, 'none');
  assert.equal(driftAction(-79).mode, 'none');
});

test('漂移：超过 500ms 直接跳', () => {
  assert.equal(driftAction(501).mode, 'seek');
  assert.equal(driftAction(-900).mode, 'seek');
});

test('漂移：中间区间用变速，且不超过上下限', () => {
  const slow = driftAction(200); // 我播快了，要减速
  assert.equal(slow.mode, 'rate');
  assert.ok(slow.rate < 1);
  assert.ok(slow.rate >= SYNC.RATE_MIN);

  const fast = driftAction(-200); // 我播慢了，要加速
  assert.ok(fast.rate > 1);
  assert.ok(fast.rate <= SYNC.RATE_MAX);

  assert.equal(driftAction(50).mode, 'none'); // 边界内
});
