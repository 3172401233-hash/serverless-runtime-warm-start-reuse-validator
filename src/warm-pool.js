export const VIOLATION = Object.freeze({
  CONCURRENT_REUSE: 'concurrent-reuse',
  TENANT_ISOLATION: 'tenant-isolation',
  RUNTIME_MISMATCH: 'runtime-mismatch',
  STALE_VERSION: 'stale-version',
  STATE_LEAK: 'state-leak',
});

export const ACTION = Object.freeze({
  WARM_REUSE: 'warm-reuse',
  RESET_REUSE: 'reset-reuse',
  COLD_START: 'cold-start',
  FORCED_REUSE: 'forced-reuse',
});

function diffGlobals(baseline, current) {
  const keys = new Set([...Object.keys(baseline), ...Object.keys(current)]);
  const dirty = [];
  for (const key of keys) {
    if (!Object.is(baseline[key], current[key])) dirty.push(key);
  }
  return dirty.sort();
}

export class WarmPool {
  #sandboxes = new Map();
  #violations = [];
  #decisions = [];
  #currentVersion = null;
  #coldSeq = 0;

  addSandbox({ id, runtime, version, tenant, globalState = {}, tmpFiles = [] }) {
    if (this.#sandboxes.has(id)) throw new Error(`duplicate sandbox: ${id}`);
    this.#sandboxes.set(id, {
      id,
      runtime,
      version,
      tenant,
      status: 'idle',
      baseline: { ...globalState },
      globalState: { ...globalState },
      tmpFiles: [...tmpFiles],
      activeRequest: null,
    });
    if (this.#currentVersion === null) this.#currentVersion = version;
    return id;
  }

  updateVersion(version) {
    this.#currentVersion = version;
    return { type: 'version_update', version };
  }

  get currentVersion() {
    return this.#currentVersion;
  }

  getSandbox(id) {
    const sandbox = this.#sandboxes.get(id);
    if (!sandbox) throw new Error(`unknown sandbox: ${id}`);
    return sandbox;
  }

  cleanupPlan(sandboxId, targetVersion) {
    const sandbox = this.getSandbox(sandboxId);
    return {
      sandboxId,
      globalKeys: diffGlobals(sandbox.baseline, sandbox.globalState),
      tmpFiles: [...sandbox.tmpFiles],
      resetVersion: targetVersion !== undefined && sandbox.version !== targetVersion,
    };
  }

  isPolluted(sandboxId) {
    const plan = this.cleanupPlan(sandboxId);
    return plan.globalKeys.length > 0 || plan.tmpFiles.length > 0;
  }

  validate(sandboxId, request) {
    const sandbox = this.getSandbox(sandboxId);
    const problems = [];
    if (sandbox.status === 'busy') problems.push(VIOLATION.CONCURRENT_REUSE);
    if (sandbox.status === 'quarantined') problems.push(VIOLATION.TENANT_ISOLATION);
    if (sandbox.tenant !== request.tenant) problems.push(VIOLATION.TENANT_ISOLATION);
    if (sandbox.runtime !== request.runtime) problems.push(VIOLATION.RUNTIME_MISMATCH);
    if (sandbox.version !== request.version) problems.push(VIOLATION.STALE_VERSION);
    if (problems.length === 0 && this.isPolluted(sandboxId)) problems.push(VIOLATION.STATE_LEAK);
    return problems;
  }

  acquire(request) {
    const version = request.version ?? this.#currentVersion;
    const candidates = [...this.#sandboxes.values()].filter(
      (sandbox) =>
        sandbox.status === 'idle' &&
        sandbox.tenant === request.tenant &&
        sandbox.runtime === request.runtime,
    );
    const exact = candidates.find((sandbox) => sandbox.version === version);
    if (exact) return this.#reuse(exact, request, version, ACTION.WARM_REUSE);
    if (candidates.length > 0) return this.#reuse(candidates[0], request, version, ACTION.RESET_REUSE);
    return this.#coldStart(request, version);
  }

  #reuse(sandbox, request, version, action) {
    const cleanup = this.cleanupPlan(sandbox.id, version);
    sandbox.globalState = { ...sandbox.baseline };
    sandbox.tmpFiles = [];
    sandbox.version = version;
    sandbox.status = 'busy';
    sandbox.activeRequest = request.id;
    const decision = { requestId: request.id, sandboxId: sandbox.id, action, cleanup };
    this.#decisions.push(decision);
    return decision;
  }

  #coldStart(request, version) {
    const id = `cold-${++this.#coldSeq}`;
    this.addSandbox({
      id,
      runtime: request.runtime,
      version,
      tenant: request.tenant,
    });
    const sandbox = this.getSandbox(id);
    sandbox.status = 'busy';
    sandbox.activeRequest = request.id;
    const decision = {
      requestId: request.id,
      sandboxId: id,
      action: ACTION.COLD_START,
      cleanup: { sandboxId: id, globalKeys: [], tmpFiles: [], resetVersion: false },
    };
    this.#decisions.push(decision);
    return decision;
  }

  forceAssign(request, sandboxId) {
    const version = request.version ?? this.#currentVersion;
    const problems = this.validate(sandboxId, { ...request, version });
    if (problems.length > 0) {
      const violation = { requestId: request.id, sandboxId, problems };
      this.#violations.push(violation);
      return violation;
    }
    const sandbox = this.getSandbox(sandboxId);
    sandbox.status = 'busy';
    sandbox.activeRequest = request.id;
    const decision = {
      requestId: request.id,
      sandboxId,
      action: ACTION.FORCED_REUSE,
      cleanup: this.cleanupPlan(sandboxId, version),
    };
    this.#decisions.push(decision);
    return decision;
  }

  complete(requestId, { globalWrites = {}, tmpWrites = [] } = {}) {
    const sandbox = [...this.#sandboxes.values()].find(
      (entry) => entry.activeRequest === requestId,
    );
    if (!sandbox) throw new Error(`no active request: ${requestId}`);
    Object.assign(sandbox.globalState, globalWrites);
    sandbox.tmpFiles.push(...tmpWrites);
    sandbox.status = 'idle';
    sandbox.activeRequest = null;
    return sandbox.id;
  }

  polluted() {
    return [...this.#sandboxes.values()]
      .filter((sandbox) => this.isPolluted(sandbox.id))
      .map((sandbox) => ({
        sandboxId: sandbox.id,
        dirtyGlobals: diffGlobals(sandbox.baseline, sandbox.globalState),
        tmpFiles: [...sandbox.tmpFiles],
      }));
  }

  recoveryOrder() {
    const items = [];
    for (const sandbox of this.#sandboxes.values()) {
      const tenantBreach =
        sandbox.status === 'quarantined' ||
        this.#violations.some(
          (violation) =>
            violation.sandboxId === sandbox.id &&
            violation.problems.includes(VIOLATION.TENANT_ISOLATION),
        );
      const staleVersion = sandbox.version !== this.#currentVersion;
      const plan = this.cleanupPlan(sandbox.id);
      const pollution = plan.globalKeys.length + plan.tmpFiles.length;
      if (!tenantBreach && !staleVersion && pollution === 0) continue;
      const priority = tenantBreach ? 0 : staleVersion ? 1 : 2;
      const action = tenantBreach ? 'quarantine' : staleVersion ? 'reset-version' : 'clean-state';
      items.push({ sandboxId: sandbox.id, action, priority, pollution });
    }
    return items.sort(
      (a, b) =>
        a.priority - b.priority ||
        b.pollution - a.pollution ||
        (a.sandboxId < b.sandboxId ? -1 : 1),
    );
  }

  recover() {
    const order = this.recoveryOrder();
    for (const item of order) {
      const sandbox = this.getSandbox(item.sandboxId);
      if (item.action === 'quarantine') {
        sandbox.status = 'quarantined';
      } else {
        sandbox.globalState = { ...sandbox.baseline };
        sandbox.tmpFiles = [];
        if (item.action === 'reset-version') sandbox.version = this.#currentVersion;
      }
    }
    return order;
  }

  decisions() {
    return this.#decisions.map((decision) => ({ ...decision }));
  }

  violations() {
    return this.#violations.map((violation) => ({ ...violation }));
  }

  simulate(events) {
    for (const event of events) {
      switch (event.type) {
        case 'sandbox':
          this.addSandbox(event);
          break;
        case 'version_update':
          this.updateVersion(event.version);
          break;
        case 'request_start':
          this.acquire(event);
          break;
        case 'request_end':
          this.complete(event.id, event);
          break;
        case 'force_assign':
          this.forceAssign(event.request, event.sandboxId);
          break;
        default:
          throw new Error(`unknown event type: ${event.type}`);
      }
    }
    return this.report();
  }

  report() {
    return {
      decisions: this.decisions(),
      wrongReuse: this.violations(),
      polluted: this.polluted(),
      recoveryOrder: this.recoveryOrder(),
    };
  }
}
