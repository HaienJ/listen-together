// 从音频文件里抠出专辑封面。mp3/flac 的封面在头部标签里，m4a 在 MP4 的元数据里
// 只做"读图"，不依赖任何第三方库

function str(bytes, start, len) {
  let s = '';
  for (let i = 0; i < len && start + i < bytes.length; i++) s += String.fromCharCode(bytes[start + i]);
  return s;
}

const be32 = (b, o) => ((b[o] << 24) | (b[o + 1] << 16) | (b[o + 2] << 8) | b[o + 3]) >>> 0;
const be24 = (b, o) => (b[o] << 16) | (b[o + 1] << 8) | b[o + 2];

/** ID3v2 的长度是"每字节只用 7 位"的特殊编码 */
function syncsafe(b, o) {
  return ((b[o] & 0x7f) << 21) | ((b[o + 1] & 0x7f) << 14) | ((b[o + 2] & 0x7f) << 7) | (b[o + 3] & 0x7f);
}

async function readBytes(file, start, end) {
  return new Uint8Array(await file.slice(start, end).arrayBuffer());
}

/** ID3v2 的图片帧：APIC（v2.3/2.4）或 PIC（v2.2） */
function parsePictureFrame(frame, oldFormat) {
  let p = 0;
  const enc = frame[p++];
  let mime = '';
  if (oldFormat) {
    mime = str(frame, p, 3).toLowerCase();
    p += 3;
    mime = mime === 'jpg' ? 'image/jpeg' : mime === 'png' ? 'image/png' : 'image/' + mime;
  } else {
    let s = p;
    while (p < frame.length && frame[p] !== 0) p++;
    mime = str(frame, s, p - s) || 'image/jpeg';
    p++; // 串结束符
  }
  p++; // 图片类型
  // 描述文字：单字节编码以 \0 结尾，UTF-16 以双字节 \0\0 结尾
  if (enc === 1 || enc === 2) {
    while (p + 1 < frame.length && !(frame[p] === 0 && frame[p + 1] === 0)) p += 2;
    p += 2;
  } else {
    while (p < frame.length && frame[p] !== 0) p++;
    p++;
  }
  if (p >= frame.length) return null;
  return new Blob([frame.subarray(p)], { type: mime });
}

async function fromId3(file) {
  const head = await readBytes(file, 0, 10);
  const ver = head[3];
  const size = syncsafe(head, 6);
  if (size <= 0) return null;
  const tag = await readBytes(file, 10, 10 + size);
  let p = 0;
  while (p + 6 <= tag.length) {
    if (tag[p] === 0) break; // 填充区，结束
    const id = ver === 2 ? str(tag, p, 3) : str(tag, p, 4);
    const hdr = ver === 2 ? 6 : 10;
    if (p + hdr > tag.length) break;
    let fsize;
    if (ver === 2) fsize = be24(tag, p + 3);
    else if (ver === 4) fsize = syncsafe(tag, p + 4);
    else fsize = be32(tag, p + 4);
    if (!fsize || p + hdr + fsize > tag.length) break;
    if (id === 'APIC' || id === 'PIC') {
      const out = parsePictureFrame(tag.subarray(p + hdr, p + hdr + fsize), ver === 2);
      if (out) return out;
    }
    p += hdr + fsize;
  }
  return null;
}

/** FLAC 的 PICTURE 元数据块 */
async function fromFlac(file) {
  let p = 4; // 跳过 fLaC
  for (let guard = 0; guard < 32; guard++) {
    const h = await readBytes(file, p, p + 4);
    if (h.length < 4) return null;
    const last = (h[0] & 0x80) !== 0;
    const type = h[0] & 0x7f;
    const len = be24(h, 1);
    if (type === 6 && len > 0) {
      const block = await readBytes(file, p + 4, p + 4 + len);
      let q = 4; // 图片类型
      const mimeLen = be32(block, q);
      q += 4;
      const mime = str(block, q, mimeLen) || 'image/jpeg';
      q += mimeLen;
      const descLen = be32(block, q);
      q += 4 + descLen + 16; // 描述 + 宽高深色数
      const dataLen = be32(block, q);
      q += 4;
      if (dataLen > 0 && q + dataLen <= block.length) {
        return new Blob([block.subarray(q, q + dataLen)], { type: mime });
      }
      return null;
    }
    if (last) return null;
    p += 4 + len;
  }
  return null;
}

/** m4a/mp4：在 ilst 里找 covr，后面跟 data 原子 */
async function fromMp4(file) {
  const buf = new Uint8Array(await file.arrayBuffer());
  for (let i = 0; i + 8 < buf.length; i++) {
    if (buf[i] !== 0x63 || buf[i + 1] !== 0x6f || buf[i + 2] !== 0x76 || buf[i + 3] !== 0x72) continue;
    const p = i + 4;
    if (p + 16 > buf.length) break;
    const atomSize = be32(buf, p);
    if (str(buf, p + 4, 4) !== 'data') continue;
    // data 原子：size(4) 'data'(4) version+flags(4) locale(4) 然后才是图片
    // flags 的最低字节表示图片类型：13 = JPEG，14 = PNG
    const flags = buf[p + 11];
    const start = p + 16;
    const end = Math.min(buf.length, p + atomSize);
    if (end - start < 8) continue;
    const mime = flags === 14 ? 'image/png' : 'image/jpeg';
    return new Blob([buf.subarray(start, end)], { type: mime });
  }
  return null;
}

/** 入口：认得出格式就试着取封面，取不到返回 null（不是错误） */
export async function extractCoverBlob(file) {
  try {
    const head = await readBytes(file, 0, 12);
    if (head[0] === 0x49 && head[1] === 0x44 && head[2] === 0x33) return await fromId3(file);
    if (head[0] === 0x66 && head[1] === 0x4c && head[2] === 0x61 && head[3] === 0x43) return await fromFlac(file);
    if (head.length >= 8 && str(head, 4, 4) === 'ftyp') return await fromMp4(file);
    return null;
  } catch {
    return null;
  }
}
