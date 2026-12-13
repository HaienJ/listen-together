// 传输协议：分片序号、断点续传的起点对齐
import test from 'node:test';
import assert from 'node:assert/strict';
import { sendFile } from '../js/transfer.js';

const CHUNK = 64 * 1024;

function fakePeer() {
  const json = [];
  const frames = [];
  return {
    bufferedAmount: 0,
    sendJson: (m) => json.push(m),
    sendBinary: (f) => frames.push(f),
    json,
    frames,
  };
}

function seqOf(frame) {
  return new DataView(frame.buffer, frame.byteOffset, 4).getUint32(0, false);
}

function bytesSent(peer) {
  return peer.frames.reduce((sum, f) => sum + (f.byteLength - 4), 0);
}

test('从头发：seq 从 0 开始，总字节数等于文件大小', async () => {
  const size = CHUNK * 2 + 123;
  const blob = new Blob([new Uint8Array(size)]);
  const peer = fakePeer();

  await sendFile(peer, blob, { hash: 'h1', name: 'a.mp3' }, null, 0);

  assert.equal(peer.json[0].t, 'file-start');
  assert.equal(peer.json[0].from, 0);
  assert.equal(peer.json[0].size, size);
  assert.equal(peer.json.at(-1).t, 'file-end');
  assert.equal(bytesSent(peer), size);
  assert.equal(seqOf(peer.frames[0]), 0);
  assert.equal(peer.frames.length, 3); // 两整片 + 一片零头
});

test('断点续传：从指定偏移开始，seq 与字节数都要对得上', async () => {
  const size = CHUNK * 5;
  const blob = new Blob([new Uint8Array(size)]);
  const peer = fakePeer();

  await sendFile(peer, blob, { hash: 'h2', name: 'b.mp3' }, null, CHUNK * 2);

  assert.equal(peer.json[0].from, CHUNK * 2);
  assert.equal(bytesSent(peer), size - CHUNK * 2);
  assert.equal(seqOf(peer.frames[0]), 2);
});

test('非对齐的偏移会被向下取整到分片边界', async () => {
  const size = CHUNK * 4;
  const blob = new Blob([new Uint8Array(size)]);
  const peer = fakePeer();

  await sendFile(peer, blob, { hash: 'h3', name: 'c.mp3' }, null, 100000);

  assert.equal(peer.json[0].from, CHUNK); // 100000 落在第 2 片里，回退到第 1 片边界
  assert.equal(bytesSent(peer), size - CHUNK);
});

test('偏移超过文件大小：什么都不发，只发结尾', async () => {
  const blob = new Blob([new Uint8Array(100)]);
  const peer = fakePeer();

  await sendFile(peer, blob, { hash: 'h4', name: 'd.mp3' }, null, CHUNK * 2);

  assert.equal(peer.frames.length, 0);
  assert.equal(peer.json.at(-1).t, 'file-end');
});
