/**
 * SafeAgenda wraps the real `agenda` package to guard against handles that
 * survive agenda.stop(). Two distinct leaks are addressed:
 *
 * 1. JobProcessor reprocess timer (agenda/agenda#1786). In
 *    node_modules/agenda/dist/JobProcessor.js, jobProcessing() arms a bare
 *    `setTimeout(() => this.jobProcessing(), runIn)` whenever a job's
 *    nextRunAt falls within `processEvery` of now (e.g. any job with a
 *    repeat interval <= processEvery, the default being ~5s). The return
 *    value is never stored anywhere, never unref()'d, and neither stop() nor
 *    drain() clears it -- it will keep the process alive until it fires on
 *    its own. SafeAgenda tracks every setTimeout created from inside
 *    node_modules/agenda while running and clearTimeout()s them in stop().
 *    This only *tracks* (never unrefs) during normal operation, so timer
 *    behavior while the service is actually running is unchanged -- they are
 *    only ever cancelled once stop() has been explicitly called, which is
 *    exactly when "don't reprocess later" becomes the correct behavior.
 *
 * 2. MongoDB driver sockets. Repeatedly calling agenda.now()+drain() and
 *    then a final stop(true) leaves a few raw sockets open even after
 *    MongoClient.close() has run (confirmed with
 *    process.getActiveResourcesInfo() -- these come from the `mongodb`
 *    package's own topology/monitor internals in
 *    node_modules/mongodb/lib/sdam/{monitor,topology}.js). SafeAgenda
 *    snapshots handles around stop() and unref()s (not destroys) anything
 *    that survived, so a leftover socket can no longer keep the event loop
 *    alive on its own.
 *
 * What's still NOT fully eliminated: the mongodb driver also schedules a
 * couple of internal `Timeout` objects (server-selection timeout, monitor
 * reschedule) via a direct reference to the `timers` module that
 * process._getActiveHandles() cannot see or unref, and the monitor can open
 * one more replacement socket several seconds after stop() returns.
 * Globally intercepting *all* timer/socket creation to catch those was
 * tried and rejected -- unref-ing indiscriminately at creation time can
 * unref a handle a live in-flight operation still needs, causing the
 * process to exit mid-operation (reproduced during development). That risk
 * is worse than the leak, which is why fix #1 above only ever tracks (never
 * unrefs) until an explicit stop(), and fix #2 only acts on handles that
 * already existed when stop() was called. In production this residual gap
 * is moot anyway since gracefulShutdown() calls process.exit() right after
 * stop(). Test suites still need --forceExit for those last couple of
 * driver-internal handles.
 *
 * Any method/property not explicitly defined here (e.g. now, drain,
 * queryJobs, definitions, on) is transparently forwarded to the underlying
 * Agenda instance once it exists.
 */
class SafeAgenda {
  constructor(config = {}) {
    this._config = config;
    this.agenda = null;
    this._stats = {
      startCount: 0,
      stopCount: 0,
      handlesUnrefed: 0,
      reprocessTimersCleared: 0,
    };
    this._reprocessTimers = new Set();
    this._originalGlobalSetTimeout = null;

    return new Proxy(this, {
      get(target, prop, receiver) {
        if (prop in target || typeof prop === 'symbol') {
          return Reflect.get(target, prop, receiver);
        }
        if (target.agenda && prop in target.agenda) {
          const value = target.agenda[prop];
          return typeof value === 'function' ? value.bind(target.agenda) : value;
        }
        return undefined;
      },
    });
  }

  /**
   * Dynamically import Agenda (ESM-only) and construct the real instance.
   */
  async initialize() {
    const { Agenda } = await import('agenda');
    this.agenda = new Agenda(this._config);
    this._log('SafeAgenda initialized');
  }

  async start() {
    if (!this.agenda) {
      await this.initialize();
    }
    this._installReprocessTimerTracking();
    await this.agenda.start();
    this._stats.startCount++;
    this._log('Agenda started');
    return this;
  }

  /**
   * Track every setTimeout created from inside node_modules/agenda while
   * we're running, so the reprocess timer from agenda/agenda#1786 can be
   * cancelled in stop(). This only records the handle -- it never calls
   * unref() here, so timer behavior during normal operation is completely
   * unchanged (a real reprocessing timer still correctly keeps the process
   * alive while jobs may still need to run).
   */
  _installReprocessTimerTracking() {
    if (this._originalGlobalSetTimeout) {
      return; // already installed
    }
    const original = global.setTimeout;
    this._originalGlobalSetTimeout = original;
    const timers = this._reprocessTimers;

    global.setTimeout = (...args) => {
      const timer = original(...args);
      if (timer && typeof timer.unref === 'function') {
        const stack = new Error().stack || '';
        if (stack.includes('node_modules\\agenda\\') || stack.includes('node_modules/agenda/')) {
          timers.add(timer);
        }
      }
      return timer;
    };
  }

  _uninstallReprocessTimerTracking() {
    if (this._originalGlobalSetTimeout) {
      global.setTimeout = this._originalGlobalSetTimeout;
      this._originalGlobalSetTimeout = null;
    }
  }

  /**
   * Stop the agenda, cancel any pending JobProcessor reprocess timers
   * (agenda/agenda#1786), then unref any handles that were open when stop()
   * was called but are still alive once it resolves. unref() (not destroy())
   * because the goal is only to stop these from blocking process exit --
   * forcibly destroying a socket the driver still believes is usable could
   * surface spurious errors elsewhere.
   */
  async stop(closeConnection = true) {
    if (!this.agenda) {
      this._warn('Agenda not initialized');
      return this;
    }

    const beforeStop = new Set(process._getActiveHandles());

    try {
      await this.agenda.stop(closeConnection);
    } catch (err) {
      this._error('Error during stop:', err);
    }

    let clearedReprocessTimers = 0;
    for (const timer of this._reprocessTimers) {
      clearTimeout(timer);
      clearedReprocessTimers++;
    }
    this._reprocessTimers.clear();
    this._uninstallReprocessTimerTracking();

    if (clearedReprocessTimers > 0) {
      this._stats.reprocessTimersCleared += clearedReprocessTimers;
      this._warn(`${clearedReprocessTimers} JobProcessor reprocess timer(s) cleared (agenda/agenda#1786)`);
    }

    // Let any in-flight async close() teardown settle a tick before checking.
    await new Promise((resolve) => setImmediate(resolve));

    let unrefed = 0;
    for (const handle of process._getActiveHandles()) {
      if (beforeStop.has(handle) && typeof handle.unref === 'function') {
        handle.unref();
        unrefed++;
      }
    }

    if (unrefed > 0) {
      this._stats.handlesUnrefed += unrefed;
      this._warn(`${unrefed} handle(s) survived agenda.stop() and were unref'd so they can't block process exit`);
    }

    this._stats.stopCount++;
    this._log(`Stopped cleanly. Stats: ${JSON.stringify(this._stats)}`);
    return this;
  }

  getStats() {
    return { ...this._stats };
  }

  _log(message) {
    if (this._config.verbose !== false) {
      console.log(`[SafeAgenda] ${message}`);
    }
  }

  _warn(message) {
    console.warn(`[SafeAgenda] ⚠️  ${message}`);
  }

  _error(message, error) {
    console.error(`[SafeAgenda] ❌ ${message}`, error || '');
  }
}

module.exports = SafeAgenda;
