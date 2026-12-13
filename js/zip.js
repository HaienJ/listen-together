// 极简 zip 读取：只做「列出条目」和「取出一条的字节」，不依赖第三方库。
// 支持 store（不压缩）和 deflate 两种，够用来导入音乐压缩包。
//
// 关键设计：全程按「块」读文件（Blob.slice），绝不把整个包读进内存。
// 手机上 1GB 级的压缩包如果整体 arrayBuffer()，会直接内存爆掉、报 NotReadableError。

/** zip 里的文件名可能是 GBK（中文 Windows 压出来的），按标志位判断 */
export function decodeZipName(bytes, flags) {
  if (flags & 0x800) return new TextDecoder('utf-8').decode(bytes);
  try {
    return new TextDecoder('gbk').decode(bytes);
  } catch {
    return new TextDecoder('utf-8').decode(bytes);
  }
}

/** 只读尾部那一小段，找 EOCD（目录结束标记） */
async function findEocd(file) {
  const size = file.size;
  if (!size) throw new Error('这个文件是空的');
  const tailLen = Math.min(size, 66000); // 注释最长 64KB
  const tailStart = size - tailLen;
  let tail;
  try {
    tail = new Uint8Array(await file.slice(tailStart, size).arrayBuffer());
  } catch (err) {
    throw new Error('读不到这个文件：可能还在云盘里没下载，或文件已被移动');
  }
  const dv = new DataView(tail.buffer, tail.byteOffset, tail.byteLength);
  for (let i = tail.length - 22; i >= 0; i--) {
    if (dv.getUint32(i, true) === 0x06054b50) {
      return { tail, dv, tailStart, eocd: i };
    }
  }
  throw new Error('不是有效的 zip 文件（找不到目录结构）');
}

/** 读中央目录，返回 { file, entries } */
export async function readZipDirectory(file) {
  const { dv, tailStart, eocd } = await findEocd(file);
  const count = dv.getUint16(eocd + 10, true);
  if (count === 0xffff) {
    throw new Error('这个压缩包太大（ZIP64），请分卷压缩');
  }
  const cenSize = dv.getUint32(eocd + 12, true);
  const cenOffset = dv.getUint32(eocd + 16, true);
  if (!cenSize || cenOffset === 0xffffffff) {
    throw new Error('这个压缩包太大（ZIP64），请分卷压缩');
  }

  let cen;
  try {
    cen = new Uint8Array(await file.slice(cenOffset, cenOffset + cenSize).arrayBuffer());
  } catch (err) {
    throw new Error('读不到压缩包的目录，文件可能不完整');
  }
  const cdv = new DataView(cen.buffer, cen.byteOffset, cen.byteLength);

  const entries = [];
  let off = 0;
  for (let i = 0; i < count; i++) {
    if (off + 46 > cen.length || cdv.getUint32(off, true) !== 0x02014b50) break;
    const flags = cdv.getUint16(off + 8, true);
    const method = cdv.getUint16(off + 10, true);
    const csize = cdv.getUint32(off + 20, true);
    const usize = cdv.getUint32(off + 24, true);
    const nameLen = cdv.getUint16(off + 28, true);
    const extraLen = cdv.getUint16(off + 30, true);
    const commentLen = cdv.getUint16(off + 32, true);
    const localOff = cdv.getUint32(off + 42, true);
    const rawName = decodeZipName(
      cen.subarray(off + 46, off + 46 + nameLen),
      flags
    );
    // 有的打包工具（比如 PowerShell 的 Compress-Archive）用反斜杠当分隔符，
    // 不合 zip 规范，这里统一转成正斜杠，否则目录结构和文件名都会错
    const name = rawName.replace(/\\/g, '/');
    if (!name.endsWith('/')) {
      if (csize === 0xffffffff || usize === 0xffffffff) {
        throw new Error('压缩包里有超过 4GB 的文件（ZIP64），暂不支持');
      }
      entries.push({ name, method, csize, usize, localOff });
    }
    off += 46 + nameLen + extraLen + commentLen;
  }
  return { file, size: file.size, entries };
}

/** zip 压缩方式的可读名字，报错时用得上 */
export function methodName(method) {
  const names = {
    0: '仅存储',
    8: 'Deflate（标准）',
    9: 'Deflate64',
    12: 'BZip2',
    14: 'LZMA',
    93: 'Zstandard',
    95: 'XZ',
    98: 'PPMd',
    99: 'AES 加密',
  };
  return names[method] || `未知方式 ${method}`;
}

let rawDeflateOk = null;

/** 浏览器自带的 DecompressionStream 支不支持 deflate-raw（老 WebView 不支持） */
export function canUseRawDeflate() {
  if (rawDeflateOk !== null) return rawDeflateOk;
  try {
    // eslint-disable-next-line no-new
    new DecompressionStream('deflate-raw');
    rawDeflateOk = true;
  } catch {
    rawDeflateOk = false;
  }
  return rawDeflateOk;
}

/** 解 raw deflate：能用系统 API 就用，不能就用自带的 pako */
async function inflateRawBlob(rawBlob) {
  if (canUseRawDeflate()) {
    const stream = rawBlob.stream().pipeThrough(new DecompressionStream('deflate-raw'));
    return await new Response(stream).blob();
  }
  const bytes = new Uint8Array(await rawBlob.arrayBuffer());
  const pako = typeof window !== 'undefined' ? window.pako : undefined;
  if (pako && typeof pako.inflateRaw === 'function') {
    return new Blob([pako.inflateRaw(bytes)]);
  }
  throw new Error('这台设备不支持解压（缺少 deflate-raw，也没加载内置解压器）');
}

/** 取出一条的内容（只读这一条需要的那几 MB） */
export async function readZipEntry(zip, entry) {
  if (entry.method === 99) {
    throw new Error('这个压缩包是加密的（AES），请先解压再导入');
  }
  const need = 30 + 1024; // 本地头 + 文件名/扩展段（留足余量）
  let head;
  try {
    head = new Uint8Array(
      await zip.file.slice(entry.localOff, Math.min(zip.size, entry.localOff + need)).arrayBuffer()
    );
  } catch (err) {
    throw new Error('读不到这一条的头部');
  }
  const dv = new DataView(head.buffer, head.byteOffset, head.byteLength);
  if (head.length < 30 || dv.getUint32(0, true) !== 0x04034b50) {
    throw new Error('数据损坏');
  }
  const flags = dv.getUint16(6, true);
  if (flags & 1) throw new Error('这个压缩包带密码，请先解压再导入');
  const nameLen = dv.getUint16(26, true);
  const extraLen = dv.getUint16(28, true);
  const dataStart = entry.localOff + 30 + nameLen + extraLen;
  const dataEnd = dataStart + entry.csize;
  if (dataEnd > zip.size) throw new Error('数据超出文件范围');

  const raw = zip.file.slice(dataStart, dataEnd);
  if (entry.method === 0) return raw;
  if (entry.method === 8) return inflateRawBlob(raw);
  throw new Error(`这个包用的是 ${methodName(entry.method)} 压缩，请用普通 ZIP（Deflate）重新压缩`);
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
