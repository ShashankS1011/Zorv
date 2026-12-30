import test from 'node:test';
import assert from 'node:assert/strict';
import { classifyStorageQuota, formatStorageQuotaWarning, getStorageQuota, PersistenceSession, shouldCompactDelta, StorageQuotaMonitor } from '../.test-dist/worker/persistence.js'; test('storage quota levels use warning and critical thresholds', () => { assert.equal(classifyStorageQuota(79, 100).level, 'ok'); assert.equal(classifyStorageQuota(80, 100).level, 'warning'); assert.equal(classifyStorageQuota(95, 100).level, 'critical'); assert.equal(classifyStorageQuota(80, 100).shouldCompact, true); assert.match(formatStorageQuotaWarning(classifyStorageQuota(80, 100)), /80% full/); }); test('missing or invalid storage estimates stay unknown', async () => { assert.equal(classifyStorageQuota(undefined, 100).level, 'unknown'); assert.equal(classifyStorageQuota(10, 0).level, 'unknown'); assert.equal((await getStorageQuota(null)).level, 'unknown'); assert.equal((await getStorageQuota({ estimate: async () => { throw new Error('blocked'); } })).level, 'unknown'); }); test('delta compaction triggers on count bytes or quota', () => { const okQuota = classifyStorageQuota(10, 100); assert.equal(shouldCompactDelta(499, 10, okQuota), false); assert.equal(shouldCompactDelta(500, 10, okQuota), true); assert.equal(shouldCompactDelta(1, 1024, null, { maxBytes: 1024 }), true); assert.equal(shouldCompactDelta(1, 10, classifyStorageQuota(80, 100)), true); }); test('quota monitor reports each check and stops cleanly', async (t) => { t.mock.timers.enable({ apis: ['setInterval'] }); const levels = []; const monitor = new StorageQuotaMonitor((info) => levels.push(info.level), 1000, { estimate: async () => ({ usage: 90, quota: 100 }) }); monitor.start(); await new Promise((resolve) => setImmediate(resolve)); t.mock.timers.tick(1000); await new Promise((resolve) => setImmediate(resolve)); monitor.stop(); t.mock.timers.tick(1000); await Promise.resolve(); assert.deepEqual(levels, ['warning', 'warning']); });

test('rapid edits postpone the snapshot until the last edit settles', (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const writes = [];
  const session = new PersistenceSession(assert.fail, task => task());
  session.scheduleSnapshot(async () => writes.push(1));
  t.mock.timers.tick(200);
  session.scheduleSnapshot(async () => writes.push(2));
  t.mock.timers.tick(200);
  assert.deepEqual(writes, []);
  t.mock.timers.tick(300);
  assert.deepEqual(writes, [2]);
  session.scheduleSnapshot(async () => writes.push(3));
  session.close();
  t.mock.timers.tick(500);
  assert.deepEqual(writes, [2]);
});

for (const name of ['QuotaExceededError', 'NotFoundError']) {
  test(`${name} reports once and leaves the existing store untouched`, async (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const messages = [];
    const session = new PersistenceSession(message => messages.push(message), task => task());
    let writes = 0;
    session.scheduleSnapshot(async () => writes++);
    await session.run(async () => { throw new DOMException('failed', name); });
    await session.run(async () => writes++);
    t.mock.timers.tick(500);
    assert.equal(writes, 0);
    assert.equal(messages.length, 1);
    assert.match(messages[0], name === 'QuotaExceededError' ? /full/ : /unavailable/);
  });
}

test('a queued snapshot is skipped if another edit arrives before it runs', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const queued = [];
  const session = new PersistenceSession(assert.fail, async task => queued.push(task));
  const writes = [];
  session.scheduleSnapshot(async () => writes.push(1));
  t.mock.timers.tick(500);
  session.scheduleSnapshot(async () => writes.push(2));
  await queued.shift()();
  t.mock.timers.tick(500);
  await queued.shift()();
  assert.deepEqual(writes, [2]);
});
