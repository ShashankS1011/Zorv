import { decryptFramePayload, encryptFramePayload } from '../net/crypto.js';

const DB_NAME = 'crdt-studio-db';
const DB_VERSION = 2;
const STORE_OPS = 'ops';
const STORE_SNAPSHOTS = 'snapshots';const STORE_ROOM_STATS = 'roomStats';
const INDEX_BY_ROOM = 'byRoom';

export const COMPACTION_INTERVAL_OPS = 500; export const COMPACTION_INTERVAL_BYTES = 1024 * 1024; export const STORAGE_QUOTA_WARNING_RATIO = 0.8; export const STORAGE_QUOTA_CRITICAL_RATIO = 0.95; export const STORAGE_QUOTA_CHECK_INTERVAL_MS = 60_000; export const STORAGE_QUOTA_CHECK_INTERVAL_OPS = 100;  export type StorageQuotaLevel = 'ok' | 'warning' | 'critical' | 'unknown';  export interface StorageQuotaInfo {   usage: number | null;   quota: number | null;   usageRatio: number | null;   level: StorageQuotaLevel;   shouldCompact: boolean; }  export interface StorageManagerLike {   estimate(): Promise<{ usage?: number; quota?: number }>; }  export interface CompactionThresholds {   maxOps?: number;   maxBytes?: number;   storage?: StorageManagerLike | null; }  const UNKNOWN_QUOTA: StorageQuotaInfo = {   usage: null,   quota: null,   usageRatio: null,   level: 'unknown',   shouldCompact: false, };  export function classifyStorageQuota(usage?: number, quota?: number): StorageQuotaInfo {   if (usage === undefined || quota === undefined || !Number.isFinite(usage) || !Number.isFinite(quota) || quota <= 0 || usage < 0) {     return { ...UNKNOWN_QUOTA };   }   const usageRatio = usage / quota;   const level: StorageQuotaLevel =     usageRatio >= STORAGE_QUOTA_CRITICAL_RATIO ? 'critical' : usageRatio >= STORAGE_QUOTA_WARNING_RATIO ? 'warning' : 'ok';   return { usage, quota, usageRatio, level, shouldCompact: level !== 'ok' }; }  export async function getStorageQuota(storage?: StorageManagerLike | null): Promise<StorageQuotaInfo> {   const manager = storage === undefined ? globalThis.navigator?.storage : storage;   if (!manager?.estimate) return { ...UNKNOWN_QUOTA };   try {     const estimate = await manager.estimate();     return classifyStorageQuota(estimate.usage, estimate.quota);   } catch {     return { ...UNKNOWN_QUOTA };   } }  export function formatStorageQuotaWarning(info: StorageQuotaInfo): string {   if (info.usageRatio === null || !info.shouldCompact) return '';   const percent = Math.round(info.usageRatio * 100);   return `Local storage is ${percent}% full. Compaction has been scheduled to free space.`; }  export class StorageQuotaMonitor {   private timer: ReturnType<typeof setInterval> | undefined;   private checking = false; private stopped = false;    constructor(     private readonly onQuota: (info: StorageQuotaInfo) => void,     private readonly intervalMs: number = STORAGE_QUOTA_CHECK_INTERVAL_MS,     private readonly storage?: StorageManagerLike | null,   ) {}    async checkNow(): Promise<StorageQuotaInfo | null> {     if (this.checking) return null;     this.checking = true;     try {       const info = await getStorageQuota(this.storage);       this.onQuota(info);       return info;     } finally {       this.checking = false;     }   }    start(): void { this.stopped = false;     if (this.timer !== undefined) return;     void this.checkNow();     this.timer = setInterval(() => void this.checkNow(), this.intervalMs);   }    stop(): void { this.stopped = true;     clearInterval(this.timer);     this.timer = undefined;   } }  export function shouldCompactDelta(   opCount: number,   deltaBytes: number,   quota: StorageQuotaInfo | null,   thresholds: CompactionThresholds = {}, ): boolean {   return (     opCount >= (thresholds.maxOps ?? COMPACTION_INTERVAL_OPS) ||     deltaBytes >= (thresholds.maxBytes ?? COMPACTION_INTERVAL_BYTES) ||     (quota?.shouldCompact ?? false)   ); }

interface OpRecord {
  id?: number;
  roomId: string;
  bytes: Uint8Array;
  createdAt: number;
}

interface SnapshotRecord {
  roomId: string;
  bytes: Uint8Array;
  undoBytes?: Uint8Array;
  updatedAt: number;
}

interface RoomStatsRecord { roomId: string; deltaBytes: number; } export interface RoomPersistedState {
  snapshot: Uint8Array | null;
  undoState: Uint8Array | null;
  deltas: Uint8Array[];
  opIds: number[];
  decryptFailures: number;
}

export interface AppendDeltaResult { deltaBytes: number; quota: StorageQuotaInfo | null;
  recordId: number;
  opCount: number;
  shouldCompact: boolean;
}

let dbPromise: Promise<IDBDatabase> | null = null;

function openDatabase(): Promise<IDBDatabase> {
  if (dbPromise !== null) {
    return dbPromise;
  }
  if (typeof indexedDB === 'undefined') {
    return Promise.reject(new Error('IndexedDB is not available in this environment'));
  }

  dbPromise = new Promise<IDBDatabase>((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, DB_VERSION);

    request.onupgradeneeded = () => {
      const db = request.result;
      if (!db.objectStoreNames.contains(STORE_OPS)) {
        const opsStore = db.createObjectStore(STORE_OPS, {
          keyPath: 'id',
          autoIncrement: true,
        });
        opsStore.createIndex(INDEX_BY_ROOM, 'roomId', { unique: false });
      }
      if (!db.objectStoreNames.contains(STORE_SNAPSHOTS)) { db.createObjectStore(STORE_SNAPSHOTS, { keyPath: 'roomId' }); } if (!db.objectStoreNames.contains(STORE_ROOM_STATS)) { const statsStore = db.createObjectStore(STORE_ROOM_STATS, { keyPath: 'roomId' }); const upgradeTx = request.transaction; if (db.objectStoreNames.contains(STORE_OPS) && upgradeTx) { const totals = new Map<string, number>(); const cursorRequest = upgradeTx.objectStore(STORE_OPS).openCursor(); cursorRequest.onsuccess = () => { const cursor = cursorRequest.result; if (cursor) { const record = cursor.value as OpRecord; totals.set(record.roomId, (totals.get(record.roomId) ?? 0) + record.bytes.byteLength); cursor.continue(); } else { totals.forEach((deltaBytes, roomId) => statsStore.put({ roomId, deltaBytes })); } }; } }
        
       };

    request.onsuccess = () => {
      const db = request.result;
      db.onversionchange = () => {
        db.close();
        dbPromise = null;
      };
      resolve(db);
    };

    request.onerror = () => {
      dbPromise = null;
      reject(request.error ?? new Error('Failed to open IndexedDB'));
    };
  });

  return dbPromise;
}

function requestToPromise<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error ?? new Error('IndexedDB request failed'));
  });
}

function transactionDone(tx: IDBTransaction): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(tx.error ?? new Error('IndexedDB transaction aborted'));
    tx.onerror = () => reject(tx.error ?? new Error('IndexedDB transaction failed'));
  });
}

function collectRoomOpKeysInTx(opsStore: IDBObjectStore, roomId: string): Promise<IDBValidKey[]> {
  return new Promise<IDBValidKey[]>((resolve, reject) => {
    const keys: IDBValidKey[] = [];
    const index = opsStore.index(INDEX_BY_ROOM);
    const cursorReq = index.openKeyCursor(IDBKeyRange.only(roomId));
    cursorReq.onsuccess = () => {
      const cursor = cursorReq.result;
      if (!cursor) {
        resolve(keys);
        return;
      }
      keys.push(cursor.primaryKey);
      cursor.continue();
    };
    cursorReq.onerror = () => {
      reject(cursorReq.error ?? new Error('Failed to iterate room ops'));
    };
  });
}

function deleteOpsForRoomInTx(opsStore: IDBObjectStore, roomId: string): Promise<void> {
  return collectRoomOpKeysInTx(opsStore, roomId).then((keys) => {
    for (const key of keys) {
      opsStore.delete(key);
    }
  });
}

export async function appendDelta(
  roomId: string,
  bytes: Uint8Array,
  cryptoKey?: CryptoKey | null,
thresholds: CompactionThresholds = {}, ): Promise<AppendDeltaResult> {
  if (bytes.byteLength === 0) {
    return { recordId: -1, opCount: 0, deltaBytes: 0, quota: null, shouldCompact: false };
  }
  if (cryptoKey === null) {
    throw new Error('Refusing to persist unencrypted delta without an active room key');
  }
  const storedBytes = cryptoKey ? await encryptFramePayload(cryptoKey, bytes) : bytes.slice();
  const db = await openDatabase();
  const tx = db.transaction([STORE_OPS, STORE_ROOM_STATS], 'readwrite'); const transactionPromise = transactionDone(tx); void transactionPromise.catch(() => undefined);
  const opsStore = tx.objectStore(STORE_OPS); const statsStore = tx.objectStore(STORE_ROOM_STATS);

  const record: OpRecord = {
    roomId,
    bytes: storedBytes,
    createdAt: Date.now(),
  };
  const addedKey = await requestToPromise(opsStore.add(record));
  const opCount = await requestToPromise(opsStore.index(INDEX_BY_ROOM).count(IDBKeyRange.only(roomId))); const existingStats = await requestToPromise(statsStore.get(roomId) as IDBRequest<RoomStatsRecord | undefined>); let deltaBytes: number; if (existingStats) { deltaBytes = existingStats.deltaBytes + storedBytes.byteLength; } else if (opCount > 1) { const roomOps = await requestToPromise(opsStore.index(INDEX_BY_ROOM).getAll(IDBKeyRange.only(roomId)) as IDBRequest<OpRecord[]>); deltaBytes = roomOps.reduce((total, op) => total + op.bytes.byteLength, 0); } else { deltaBytes = storedBytes.byteLength; } statsStore.put({ roomId, deltaBytes } satisfies RoomStatsRecord); const estimate = await getStorageQuota(thresholds.storage); const maxOps = thresholds.maxOps ?? COMPACTION_INTERVAL_OPS; const maxBytes = thresholds.maxBytes ?? COMPACTION_INTERVAL_BYTES; const quota = opCount % STORAGE_QUOTA_CHECK_INTERVAL_OPS === 0 || opCount >= maxOps || deltaBytes >= maxBytes ? estimate : null;
  await transactionPromise;

  return {
    recordId: typeof addedKey === 'number' ? addedKey : -1,
    opCount,
    deltaBytes, quota, shouldCompact: shouldCompactDelta(opCount, deltaBytes, estimate, thresholds),
  };
}

export async function loadRoomState(
  roomId: string,
  cryptoKey?: CryptoKey | null,
): Promise<RoomPersistedState> {
  const db = await openDatabase();
  const tx = db.transaction([STORE_SNAPSHOTS, STORE_OPS], 'readonly');
  const snapshotsStore = tx.objectStore(STORE_SNAPSHOTS);
  const opsStore = tx.objectStore(STORE_OPS);

  const [snapshotRec, opRecords] = await Promise.all([
    requestToPromise(snapshotsStore.get(roomId) as IDBRequest<SnapshotRecord | undefined>),
    requestToPromise(
      opsStore.index(INDEX_BY_ROOM).getAll(IDBKeyRange.only(roomId)) as IDBRequest<OpRecord[]>,
    ),
  ]);
  await transactionDone(tx);

  let decryptFailures = 0;
  if (cryptoKey === null) {
    const failedCount = (snapshotRec ? 1 : 0) + (snapshotRec?.undoBytes ? 1 : 0) + opRecords.length;
    return { snapshot: null, undoState: null, deltas: [], opIds: [], decryptFailures: failedCount };
  }
  let snapshot: Uint8Array | null = snapshotRec ? new Uint8Array(snapshotRec.bytes) : null;
  if (snapshot && cryptoKey) {
    const decSnap = await decryptFramePayload(cryptoKey, snapshot);
    if (!decSnap) {
      decryptFailures += 1;
    }
    snapshot = decSnap;
  }

  let undoState: Uint8Array | null = snapshotRec?.undoBytes ? new Uint8Array(snapshotRec.undoBytes) : null;
  if (undoState && cryptoKey) {
    const decUndo = await decryptFramePayload(cryptoKey, undoState);
    if (!decUndo) {
      decryptFailures += 1;
    }
    undoState = decUndo;
  }

  const deltas: Uint8Array[] = [];
  const opIds: number[] = [];
  for (const rec of opRecords) {
    if (typeof rec.id === 'number') {
      opIds.push(rec.id);
    }
    const raw = new Uint8Array(rec.bytes);
    if (cryptoKey) {
      const dec = await decryptFramePayload(cryptoKey, raw);
      if (dec) {
        deltas.push(dec);
      } else {
        decryptFailures += 1;
      }
    } else {
      deltas.push(raw);
    }
  }
  return { snapshot, undoState, deltas, opIds, decryptFailures };
}

export async function saveSnapshot(
  roomId: string,
  snapshotBytes: Uint8Array,
  cryptoKey?: CryptoKey | null,
  undoBytes?: Uint8Array,
  compactedOpIds?: ReadonlySet<number>,
): Promise<boolean> {
  if (cryptoKey === null) {
    throw new Error('Refusing to persist unencrypted snapshot without an active room key');
  }
  const storedBytes = cryptoKey ? await encryptFramePayload(cryptoKey, snapshotBytes) : snapshotBytes.slice();
  const storedUndo =
    undoBytes && undoBytes.byteLength > 0
      ? cryptoKey
        ? await encryptFramePayload(cryptoKey, undoBytes)
        : undoBytes.slice()
      : undefined;
  const db = await openDatabase();
  const tx = db.transaction([STORE_SNAPSHOTS, STORE_OPS, STORE_ROOM_STATS], 'readwrite');
  const snapshotsStore = tx.objectStore(STORE_SNAPSHOTS);
  const opsStore = tx.objectStore(STORE_OPS);

  const existingKeys = await collectRoomOpKeysInTx(opsStore, roomId);
  if (compactedOpIds) {
    for (const key of existingKeys) {
      if (typeof key !== 'number' || !compactedOpIds.has(key)) {
        await transactionDone(tx);
        return false;
      }
    }
  }

  const record: SnapshotRecord = {
    roomId,
    bytes: storedBytes,
    undoBytes: storedUndo,
    updatedAt: Date.now(),
  };
  tx.objectStore(STORE_ROOM_STATS).put({ roomId, deltaBytes: 0 } satisfies RoomStatsRecord); snapshotsStore.put(record);
  for (const key of existingKeys) {
    opsStore.delete(key);
  }
  await transactionDone(tx);
  return true;
}

export async function clearRoom(roomId: string): Promise<void> {
  const db = await openDatabase();
  const tx = db.transaction([STORE_SNAPSHOTS, STORE_OPS, STORE_ROOM_STATS], 'readwrite');
  const snapshotsStore = tx.objectStore(STORE_SNAPSHOTS);
  const opsStore = tx.objectStore(STORE_OPS);

  snapshotsStore.delete(roomId); tx.objectStore(STORE_ROOM_STATS).delete(roomId);
  await deleteOpsForRoomInTx(opsStore, roomId);
  await transactionDone(tx);
}

export async function listRooms(): Promise<string[]> {
  const db = await openDatabase();
  const tx = db.transaction([STORE_SNAPSHOTS, STORE_OPS], 'readonly');
  const snapshotsStore = tx.objectStore(STORE_SNAPSHOTS);
  const opsStore = tx.objectStore(STORE_OPS);
  const [snapKeys, opsRecords] = await Promise.all([
    requestToPromise<IDBValidKey[]>(snapshotsStore.getAllKeys()),
    requestToPromise<OpRecord[]>(opsStore.getAll()),
  ]);
  await transactionDone(tx);
  const rooms = new Set<string>();
  for (const key of snapKeys) {
    if (typeof key === 'string' && key) rooms.add(key);
  }
  for (const rec of opsRecords) {
    if (rec.roomId) rooms.add(rec.roomId);
  }
  return Array.from(rooms).sort();
}

export class PersistenceSession {
  private timer?: ReturnType<typeof setTimeout>;
  private closed = false;

  constructor(
    private readonly report: (message: string) => void,
    private readonly enqueue: (task: () => Promise<void>) => Promise<void>,
  ) {}

  async run(task: () => Promise<void>): Promise<void> {
    if (this.closed) return;
    try {
      await task();
    } catch (error) {
      if (this.closed) return;
      this.close();
      this.report(error instanceof DOMException && error.name === 'QuotaExceededError'
        ? 'Local storage is full. Edits will not be saved on this device.'
        : 'Local storage is unavailable. Edits will not be saved on this device.');
    }
  }

  scheduleSnapshot(write: () => Promise<void>): void {
    if (this.closed) return;
    clearTimeout(this.timer);
    const timer = setTimeout(() => {
      void this.enqueue(async () => {
        if (this.timer === timer) await this.run(write);
      });
    }, 500);
    this.timer = timer;
  }

  close(): void {
    this.closed = true;
    clearTimeout(this.timer);
  }
}
