// 极简 zip 读取：只做「列出条目」和「取出一条的字节」，不依赖第三方库。
// 支持 store（不压缩）和 deflate 两种，够用来导入音乐压缩包。

/** zip 里的文件名可能是 GBK（中文 Windows 压出来的），按标志位判断 */
export function decodeZipName(bytes, flags) {
  if (flags & 0x800) return new TextDecoder('utf-8').decode(bytes);
  try {
    return new TextDecoder('gbk').decode(bytes);
  } catch {
    return new TextDecoder('utf-8').decode(bytes);
  }
}

/** 读中央目录，返回 { u8, dv, entries } */
export async function readZipDirectory(file) {
  const buf = await file.arrayBuffer();
  const dv = new DataView(buf);
  const u8 = new Uint8Array(buf);

  // 从尾部往前找 EOCD（0x06054b50），注释最长 64KB
  let eocd = -1;
  const min = Math.max(0, buf.byteLength - 66000);
  for (let i = buf.byteLength - 22; i >= min; i--) {
    if (dv.getUint32(i, true) === 0x06054b50) {
      eocd = i;
      break;
    }
  }
  if (eocd < 0) throw new Error('不是有效的 zip 文件');

  const count = dv.getUint16(eocd + 10, true);
  let off = dv.getUint32(eocd + 16, true);
  const entries = [];
  for (let i = 0; i < count; i++) {
    if (dv.getUint32(off, true) !== 0x02014b50) break;
    const flags = dv.getUint16(off + 8, true);
    const method = dv.getUint16(off + 10, true);
    const csize = dv.getUint32(off + 20, true);
    const usize = dv.getUint32(off + 24, true);
    const nameLen = dv.getUint16(off + 28, true);
    const extraLen = dv.getUint16(off + 30, true);
    const commentLen = dv.getUint16(off + 32, true);
    const localOff = dv.getUint32(off + 42, true);
    const rawName = decodeZipName(u8.subarray(off + 46, off + 46 + nameLen), flags);
    // 有的打包工具（比如 PowerShell 的 Compress-Archive）用反斜杠当分隔符，
    // 不合 zip 规范，这里统一转成正斜杠，否则目录结构和文件名都会错
    const name = rawName.replace(/\\/g, '/');
    if (!name.endsWith('/')) {
      entries.push({ name, method, csize, usize, localOff });
    }
    off += 46 + nameLen + extraLen + commentLen;
  }
  return { u8, dv, entries };
}

/** 取出一条的内容（返回 Blob） */
export async function readZipEntry(zip, entry) {
  const { u8, dv } = zip;
  const p = entry.localOff;
  if (dv.getUint32(p, true) !== 0x04034b50) throw new Error('数据损坏');
  const nameLen = dv.getUint16(p + 26, true);
  const extraLen = dv.getUint16(p + 28, true);
  const start = p + 30 + nameLen + extraLen;
  const raw = u8.subarray(start, start + entry.csize);
  if (entry.method === 0) return new Blob([raw]);
  if (entry.method === 8) {
    const stream = new Blob([raw]).stream().pipeThrough(new DecompressionStream('deflate-raw'));
    return await new Response(stream).blob();
  }
  throw new Error('不支持的压缩方式（只认 store / deflate）');
}

/** 所有路径共同的第一层文件夹（用户选的那个根目录 / 压缩包的顶层文件夹） */
export function commonRoot(paths) {
  if (!paths.length) return '';
  const segs = paths.map((p) => p.split('/'));
  if (!segs.every((s) => s.length >= 2)) return '';
  const first = segs[0][0];
  return segs.every((s) => s[0] === first) ? first : '';
}

/** 由相对路径算出分类：去掉根目录和文件名之后剩下的部分 */
export function folderOf(path, root) {
  const parts = path.split('/');
  let dirs = parts.slice(0, -1);
  if (root && dirs[0] === root) dirs = dirs.slice(1);
  return dirs.join('/');
}
