// 文件传输：把文件切成 64KB 的小块，通过数据通道一块块发过去

import { sleep } from './util.js';

const CHUNK = 64 * 1024;
const HIGH_WATER = 1024 * 1024; // 发送缓冲区超过 1MB 就先等等，避免把对方撑爆

/**
 * @param {Peer} peer
 * @param {Blob} file
 * @param {{hash:string,name:string,type?:string}} meta
 * @param {(p:number)=>void} onProgress
 * @param {number} from 从第几字节开始发（断点续传用，必须是分片的整数倍）
 */
export async function sendFile(peer, file, meta, onProgress, from = 0) {
  const start = Math.max(0, Math.floor(from / CHUNK) * CHUNK);
  peer.sendJson({
    t: 'file-start',
    hash: meta.hash,
    name: meta.name,
    size: file.size,
    mime: meta.type || file.type || 'application/octet-stream',
    from: start,
  });

  let offset = start;
  let seq = start / CHUNK;
  while (offset < file.size) {
    if (peer.bufferedAmount > HIGH_WATER) {
      await sleep(30);
      continue;
    }
    const slice = file.slice(offset, Math.min(offset + CHUNK, file.size));
    const buf = await slice.arrayBuffer();
    const frame = new Uint8Array(4 + buf.byteLength);
    new DataView(frame.buffer).setUint32(0, seq, false);
    frame.set(new Uint8Array(buf), 4);
    peer.sendBinary(frame);
    offset += buf.byteLength;
    seq += 1;
    if (onProgress) onProgress(Math.min(1, offset / file.size));
    if (seq % 16 === 0) await sleep(0); // 让出主线程，界面不卡
  }

  peer.sendJson({ t: 'file-end', hash: meta.hash });
}

/** 解析收到的二进制帧：前 4 字节是序号，其余是数据 */
export function parseFrame(bytes) {
  if (bytes.byteLength < 4) return null;
  const seq = new DataView(bytes.buffer, bytes.byteOffset, 4).getUint32(0, false);
  return { seq, data: bytes.subarray(4) };
}
