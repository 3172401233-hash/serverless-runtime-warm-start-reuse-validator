import { test } from 'node:test';
import assert from 'node:assert/strict';
import { WarmPool, ACTION, VIOLATION } from '../src/warm-pool.js';

const baseRequest = { tenant: 'tenant-a', runtime: 'nodejs24', version: 'v1' };

function makePool() {
  const pool = new WarmPool();
  pool.addSandbox({
    id: 'sb-1',
    runtime: 'nodejs24',
    version: 'v1',
    tenant: 'tenant-a',
    globalState: { counter: 0 },
  });
  return pool;
}

test('全局变量残留：下一个请求复用前必须清理脏 key', () => {
  const pool = makePool();
  pool.acquire({ id: 'r1', ...baseRequest });
  pool.complete('r1', { globalWrites: { counter: 5, cacheToken: 'abc' } });

  assert.deepEqual(pool.polluted(), [
    { sandboxId: 'sb-1', dirtyGlobals: ['cacheToken', 'counter'], tmpFiles: [] },
  ]);

  const decision = pool.acquire({ id: 'r2', ...baseRequest });
  assert.equal(decision.action, ACTION.WARM_REUSE);
  assert.equal(decision.sandboxId, 'sb-1');
  assert.deepEqual(decision.cleanup.globalKeys, ['cacheToken', 'counter']);
  assert.deepEqual(pool.getSandbox('sb-1').globalState, { counter: 0 });
});

test('临时文件残留：复用时必须删除，未清理复用判定为 state-leak', () => {
  const pool = makePool();
  pool.acquire({ id: 'r1', ...baseRequest });
  pool.complete('r1', { tmpWrites: ['/tmp/upload-1', '/tmp/upload-2'] });

  const plan = pool.cleanupPlan('sb-1');
  assert.deepEqual(plan.tmpFiles, ['/tmp/upload-1', '/tmp/upload-2']);

  const violation = pool.forceAssign({ id: 'r2', ...baseRequest }, 'sb-1');
  assert.deepEqual(violation.problems, [VIOLATION.STATE_LEAK]);

  const decision = pool.acquire({ id: 'r3', ...baseRequest });
  assert.deepEqual(decision.cleanup.tmpFiles, ['/tmp/upload-1', '/tmp/upload-2']);
  assert.deepEqual(pool.getSandbox('sb-1').tmpFiles, []);
});

test('版本更新：旧版本实例必须全量重置后才能复用', () => {
  const pool = makePool();
  pool.acquire({ id: 'r1', ...baseRequest });
  pool.complete('r1', {
    globalWrites: { counter: 9 },
    tmpWrites: ['/tmp/stale'],
  });
  pool.updateVersion('v2');

  const decision = pool.acquire({ id: 'r2', ...baseRequest, version: 'v2' });
  assert.equal(decision.action, ACTION.RESET_REUSE);
  assert.equal(decision.cleanup.resetVersion, true);
  assert.deepEqual(decision.cleanup.globalKeys, ['counter']);
  assert.deepEqual(decision.cleanup.tmpFiles, ['/tmp/stale']);
  assert.equal(pool.getSandbox('sb-1').version, 'v2');
  assert.deepEqual(pool.getSandbox('sb-1').globalState, { counter: 0 });
});

test('版本不一致且未重置的复用判定为 stale-version', () => {
  const pool = makePool();
  pool.updateVersion('v2');
  const violation = pool.forceAssign({ id: 'r1', ...baseRequest, version: 'v2' }, 'sb-1');
  assert.deepEqual(violation.problems, [VIOLATION.STALE_VERSION]);
});

test('租户隔离：跨租户复用被拒绝并计入错误复用', () => {
  const pool = makePool();
  const violation = pool.forceAssign(
    { id: 'r1', tenant: 'tenant-b', runtime: 'nodejs24', version: 'v1' },
    'sb-1',
  );
  assert.deepEqual(violation.problems, [VIOLATION.TENANT_ISOLATION]);
  assert.equal(pool.getSandbox('sb-1').status, 'idle');

  const order = pool.recoveryOrder();
  assert.equal(order[0].sandboxId, 'sb-1');
  assert.equal(order[0].action, 'quarantine');
});

test('并发复用：busy 实例不会再次分配，强制分配判定为 concurrent-reuse', () => {
  const pool = makePool();
  pool.acquire({ id: 'r1', ...baseRequest });

  const second = pool.acquire({ id: 'r2', ...baseRequest });
  assert.equal(second.action, ACTION.COLD_START);
  assert.notEqual(second.sandboxId, 'sb-1');

  const violation = pool.forceAssign({ id: 'r3', ...baseRequest }, 'sb-1');
  assert.deepEqual(violation.problems, [VIOLATION.CONCURRENT_REUSE]);
});

test('runtime 不匹配判定为 runtime-mismatch', () => {
  const pool = makePool();
  const violation = pool.forceAssign(
    { id: 'r1', tenant: 'tenant-a', runtime: 'python3.13', version: 'v1' },
    'sb-1',
  );
  assert.deepEqual(violation.problems, [VIOLATION.RUNTIME_MISMATCH]);
});

test('恢复顺序：隔离违规优先，其次版本重置，最后状态清理', () => {
  const pool = new WarmPool();
  pool.addSandbox({ id: 'sb-polluted', runtime: 'nodejs24', version: 'v1', tenant: 't1' });
  pool.addSandbox({ id: 'sb-stale', runtime: 'nodejs24', version: 'v1', tenant: 't1' });
  pool.addSandbox({ id: 'sb-breach', runtime: 'nodejs24', version: 'v1', tenant: 't1' });

  pool.acquire({ id: 'r1', tenant: 't1', runtime: 'nodejs24', version: 'v1' });
  pool.complete('r1', { globalWrites: { a: 1, b: 2 }, tmpWrites: ['/tmp/x'] });

  pool.forceAssign({ id: 'r2', tenant: 't2', runtime: 'nodejs24', version: 'v1' }, 'sb-breach');
  pool.updateVersion('v2');

  const order = pool.recoveryOrder();
  assert.deepEqual(
    order.map((item) => [item.sandboxId, item.action]),
    [
      ['sb-breach', 'quarantine'],
      ['sb-polluted', 'reset-version'],
      ['sb-stale', 'reset-version'],
    ],
  );

  pool.recover();
  assert.equal(pool.getSandbox('sb-breach').status, 'quarantined');
  assert.equal(pool.getSandbox('sb-stale').version, 'v2');
  assert.deepEqual(pool.polluted(), []);
});

test('事件模拟：输出污染实例、错误复用和恢复顺序', () => {
  const pool = new WarmPool();
  const report = pool.simulate([
    { type: 'sandbox', id: 'sb-1', runtime: 'nodejs24', version: 'v1', tenant: 't1' },
    { type: 'request_start', id: 'r1', tenant: 't1', runtime: 'nodejs24', version: 'v1' },
    {
      type: 'request_end',
      id: 'r1',
      globalWrites: { session: 'leaked' },
      tmpWrites: ['/tmp/leak'],
    },
    {
      type: 'force_assign',
      request: { id: 'r2', tenant: 't2', runtime: 'nodejs24', version: 'v1' },
      sandboxId: 'sb-1',
    },
    { type: 'version_update', version: 'v2' },
    { type: 'request_start', id: 'r3', tenant: 't1', runtime: 'nodejs24', version: 'v2' },
  ]);

  assert.equal(report.decisions.at(-1).action, ACTION.RESET_REUSE);
  assert.equal(report.wrongReuse.length, 1);
  assert.deepEqual(report.wrongReuse[0].problems, [VIOLATION.TENANT_ISOLATION]);
  assert.deepEqual(report.polluted, []);
  assert.deepEqual(report.recoveryOrder, [
    { sandboxId: 'sb-1', action: 'quarantine', priority: 0, pollution: 0 },
  ]);
});
