// zip 读取与前缀/分类计算的测试。用 Node 自己拼一个 zip，不依赖外部库。
import test from 'node:test';
import assert from 'node:assert/strict';
import { deflateRawSync } from 'node:zlib';
import { readZipDirectory, readZipEntry, commonRoot, folderOf } from '../js/zip.js';

/** 手工拼 zip：entries = [{ name, data, deflate }] */
function buildZip(entries) {
  const chunks = [];
  const central = [];
  let offset = 0;
  const enc = new TextEncoder();

  for (const e of entries) {
    const nameBytes = enc.encode(e.name);
    const raw = e.data;
    const compressed = e.deflate ? deflateRawSync(raw) : raw;
    const method = e.deflate ? 8 : 0;
    const crc = crc32(raw);

    const local = new DataView(new ArrayBuffer(30));
    local.setUint32(0, 0x04034b50, true);
    local.setUint16(4, 20, true);
    local.setUint16(6, 0x800, true); // UTF-8 文件名
    local.setUint16(8, method, true);
    local.setUint16(10, 0, true);
    local.setUint16(12, 0, true);
    local.setUint32(14, crc, true);
    local.setUint32(18, compressed.length, true);
    local.setUint32(22, raw.length, true);
    local.setUint16(26, nameBytes.length, true);
    local.setUint16(28, 0, true);

    const localHead = new Uint8Array(local.buffer);
    chunks.push(localHead, nameBytes, compressed);

    const cen = new DataView(new ArrayBuffer(46));
    cen.setUint32(0, 0x02014b50, true);
    cen.setUint16(4, 20, true);
    cen.setUint16(6, 20, true);
    cen.setUint16(8, 0x800, true);
    cen.setUint16(10, method, true);
    cen.setUint32(16, crc, true);
    cen.setUint32(20, compressed.length, true);
    cen.setUint32(24, raw.length, true);
    cen.setUint16(28, nameBytes.length, true);
    cen.setUint32(42, offset, true);
    central.push(new Uint8Array(cen.buffer), nameBytes);

    offset += localHead.length + nameBytes.length + compressed.length;
  }

  const cenStart = offset;
  let cenSize = 0;
  for (const c of central) cenSize += c.length;

  const eocd = new DataView(new ArrayBuffer(22));
  eocd.setUint32(0, 0x06054b50, true);
  eocd.setUint16(8, entries.length, true);
  eocd.setUint16(10, entries.length, true);
  eocd.setUint32(12, cenSize, true);
  eocd.setUint32(16, cenStart, true);

  return new Blob([...chunks, ...central, new Uint8Array(eocd.buffer)]);
}

function crc32(buf) {
  let table = crc32.table;
  if (!table) {
    table = crc32.table = new Int32Array(256);
    for (let i = 0; i < 256; i++) {
      let c = i;
      for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
      table[i] = c;
    }
  }
  let crc = -1;
  for (let i = 0; i < buf.length; i++) crc = (crc >>> 8) ^ table[(crc ^ buf[i]) & 0xff];
  return (crc ^ -1) >>> 0;
}

test('列出条目：跳过目录，保留中文文件名', async () => {
  const zip = await readZipDirectory(
    buildZip([
      { name: '音乐/', data: new Uint8Array(0) },
      { name: '音乐/钢琴曲/卡农.mp3', data: new TextEncoder().encode('aaa') },
      { name: '音乐/中文/晴天.mp3', data: new TextEncoder().encode('bbb') },
    ])
  );
  assert.equal(zip.entries.length, 2);
  assert.deepEqual(
    zip.entries.map((e) => e.name),
    ['音乐/钢琴曲/卡农.mp3', '音乐/中文/晴天.mp3']
  );
});

test('取出内容：store 和 deflate 都要还原成一模一样的字节', async () => {
  const body = new TextEncoder().encode('hello 一起听 '.repeat(50));
  const zip = await readZipDirectory(
    buildZip([
      { name: 'a.mp3', data: body, deflate: false },
      { name: 'b.mp3', data: body, deflate: true },
    ])
  );
  const a = await readZipEntry(zip, zip.entries[0]);
  const b = await readZipEntry(zip, zip.entries[1]);
  assert.equal(await a.text(), new TextDecoder().decode(body));
  assert.equal(await b.text(), new TextDecoder().decode(body));
});

test('反斜杠分隔的路径会被归一化（PowerShell 打的包就这样）', async () => {
  const zip = await readZipDirectory(
    buildZip([
      { name: '音乐\\钢琴曲\\卡农.mp3', data: new TextEncoder().encode('x') },
      { name: '音乐\\中文\\晴天.mp3', data: new TextEncoder().encode('y') },
    ])
  );
  assert.deepEqual(
    zip.entries.map((e) => e.name),
    ['音乐/钢琴曲/卡农.mp3', '音乐/中文/晴天.mp3']
  );
  const root = commonRoot(zip.entries.map((e) => e.name));
  assert.equal(root, '音乐');
  assert.equal(folderOf(zip.entries[0].name, root), '钢琴曲');
  assert.equal(zip.entries[0].name.split('/').pop(), '卡农.mp3');
});

test('commonRoot：取共同的第一层目录', () => {
  assert.equal(commonRoot(['音乐/a.mp3', '音乐/jazz/b.mp3']), '音乐');
  assert.equal(commonRoot(['音乐/a.mp3', '其他/b.mp3']), '');
  assert.equal(commonRoot(['a.mp3', '音乐/b.mp3']), '');
});

test('folderOf：去掉根目录和文件名', () => {
  assert.equal(folderOf('音乐/钢琴曲/卡农.mp3', '音乐'), '钢琴曲');
  assert.equal(folderOf('音乐/晴天.mp3', '音乐'), '');
  assert.equal(folderOf('a.mp3', ''), '');
  assert.equal(folderOf('音乐/中文/老歌/晴天.mp3', '音乐'), '中文/老歌');
});
