// 本地数据库：歌曲（含文件本体）与聊天记录，全部存在浏览器里，不上传

const DB_NAME = 'listen-together';
const DB_VER = 1;
let dbPromise = null;

function openDB() {
  if (dbPromise) return dbPromise;
  dbPromise = new Promise((resolve, reject) => {
    const req = indexedDB.open(DB_NAME, DB_VER);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains('tracks')) {
        db.createObjectStore('tracks', { keyPath: 'hash' });
      }
      if (!db.objectStoreNames.contains('messages')) {
        const s = db.createObjectStore('messages', { keyPath: 'id' });
        s.createIndex('ts', 'ts');
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
  return dbPromise;
}

function run(storeName, mode, fn) {
  return openDB().then(
    (db) =>
      new Promise((resolve, reject) => {
        const tx = db.transaction(storeName, mode);
        const store = tx.objectStore(storeName);
        let result;
        try {
          result = fn(store);
        } catch (err) {
          reject(err);
          return;
        }
        tx.oncomplete = () => resolve(result && result.__req ? result.__req.result : result);
        tx.onerror = () => reject(tx.error);
        tx.onabort = () => reject(tx.error || new Error('事务被中止'));
      })
  );
}

const wrap = (req, extra = {}) => ({ __req: req, ...extra });

export const putTrack = (track) => run('tracks', 'readwrite', (s) => wrap(s.put(track)));
export const getTrack = (hash) => run('tracks', 'readonly', (s) => wrap(s.get(hash)));
export const deleteTrack = (hash) => run('tracks', 'readwrite', (s) => wrap(s.delete(hash)));
export const allTracks = () => run('tracks', 'readonly', (s) => wrap(s.getAll()));

export const addMessage = (m) => run('messages', 'readwrite', (s) => wrap(s.put(m)));
export const deleteMessage = (id) => run('messages', 'readwrite', (s) => wrap(s.delete(id)));

export async function recentMessages(limit = 500) {
  const list = await run('messages', 'readonly', (s) => wrap(s.getAll()));
  const arr = Array.isArray(list) ? list : [];
  arr.sort((a, b) => (a.ts || 0) - (b.ts || 0));
  return arr.slice(-limit);
}

export async function clearAll() {
  await run('messages', 'readwrite', (s) => wrap(s.clear()));
  await run('tracks', 'readwrite', (s) => wrap(s.clear()));
}

/** 只清曲库，聊天记录保留 */
export async function clearTracks() {
  await run('tracks', 'readwrite', (s) => wrap(s.clear()));
}
