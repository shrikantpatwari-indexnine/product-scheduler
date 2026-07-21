// Integration tests exercising the REAL Agenda scheduler, the REAL mongoose
// Product model, the REAL axios client, and a REAL MongoDB instance.
//
// No modules are mocked. Requires a running MongoDB reachable at
// process.env.MONGODB_URI (falls back to mongodb://127.0.0.1:27017/product_db).

const mongoose = require('mongoose');
const axios = require('axios');
const Product = require('./Product.js');
const agendaPromise = require('./scheduler.js'); // real Agenda, wrapped by SafeAgenda
const { syncProducts, bootstrap, gracefulShutdown } = require('./index.js');
const SafeAgenda = require('./lib/SafeAgenda.js');

const MONGO_URI = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/product_db';

// Poll a predicate until it returns true or the timeout elapses.
async function waitFor(predicate, timeoutMs = 8000, intervalMs = 100) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await predicate()) return;
    await new Promise(r => setTimeout(r, intervalMs));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

let agenda;

beforeAll(async () => {
  await mongoose.connect(MONGO_URI);
  agenda = await agendaPromise; // real Agenda instance (already connected)
});

afterAll(async () => {
  // stop(true) stops the processor and closes Agenda's own (owned) Mongo
  // connection. The graceful-shutdown test may have already stopped Agenda, so
  // this can be a no-op — hence the try/catch.
  try {
    await agenda.stop(true);
  } catch (e) {
    // already stopped / connection already closed
  }
  try {
    await mongoose.connection.close();
  } catch (e) {
    // already closed
  }
  // NOTE: even after mongoose and agenda.stop(true) (which closes Agenda's
  // owned MongoClient) resolve cleanly, the `mongodb` driver's own topology
  // monitor (node_modules/mongodb/lib/sdam/{monitor,topology}.js) can leave a
  // couple of internal Timeout handles alive, and briefly reopen one more
  // socket several seconds later during its heartbeat. SafeAgenda (lib/SafeAgenda.js)
  // unrefs every socket it can still see immediately after stop() -- see the
  // assertion below -- but those specific Timeouts are scheduled via a direct
  // reference to the `timers` module that isn't reachable/unref-able from
  // application code without globally monkey-patching timer/socket creation,
  // which was tried and rejected: it can unref a handle a live in-flight
  // operation still needs, causing the process to exit mid-operation. That's
  // strictly worse than a couple of harmless idle handles, so the test script
  // still runs Jest with --forceExit to terminate past them.
});

beforeEach(async () => {
  // Start each test from a clean slate so counts are deterministic
  await Product.deleteMany({});
});

afterEach(async () => {
  // Remove any scheduled/running jobs so tests stay isolated
  await agenda.cancel({});
});

describe('Product Sync Scheduler (real MongoDB + real Agenda)', () => {
  it('should fetch products from the API and upsert them into MongoDB', async () => {
    const before = await Product.countDocuments();

    const result = await syncProducts();

    expect(result.upsertedCount).toBeGreaterThanOrEqual(1);

    const after = await Product.countDocuments();
    expect(after).toBe(before + result.upsertedCount);

    const sample = await Product.findOne({ productId: 1 });
    expect(sample).not.toBeNull();
    expect(sample.title).toBeTruthy();
  });

  it('should handle an empty product list gracefully', async () => {
    // Force an empty response using a real axios response interceptor
    const interceptorId = axios.interceptors.response.use(() => ({ data: [] }));

    const before = await Product.countDocuments();
    const result = await syncProducts();

    axios.interceptors.response.eject(interceptorId);

    expect(result).toEqual({ matchedCount: 0, upsertedCount: 0, modifiedCount: 0 });
    expect(await Product.countDocuments()).toBe(before);
  });

  it('should propagate errors from the API call', async () => {
    // Force a network failure using a real axios request interceptor
    const interceptorId = axios.interceptors.request.use(() => {
      throw new Error('Network Error');
    });

    await expect(syncProducts()).rejects.toThrow('Network Error');

    axios.interceptors.request.eject(interceptorId);
  });

  describe('SafeAgenda handle cleanup', () => {
    // Runs before "Bootstrap and Scheduling Lifecycle" below closes the
    // shared mongoose connection via gracefulShutdown(). Uses its own
    // SafeAgenda instance (separate collection) rather than the shared
    // `agenda`, so it isn't coupled to that instance's start/stop history.
    it('unrefs sockets left open after stop() so they cannot block process exit', async () => {
      const { MongoBackend } = await import('@agendajs/mongo-backend');
      const testAgenda = new SafeAgenda({
        backend: new MongoBackend({ address: MONGO_URI, collection: 'agendaJobs_safeagenda_test' }),
        verbose: false
      });

      await testAgenda.initialize();
      testAgenda.define('noop', async () => { });
      await testAgenda.start();
      await testAgenda.every('1 minute', 'noop');

      // Reproduces the pattern that leaves MongoDB driver sockets open: a few
      // now() + drain() cycles, the same shape bootstrap()'s tests exercise below.
      for (let i = 0; i < 3; i++) {
        await testAgenda.now('noop');
        await testAgenda.drain({ closeConnection: false });
      }

      const socketsBeforeStop = process._getActiveHandles()
        .filter(h => h.constructor.name === 'Socket');
      expect(socketsBeforeStop.length).toBeGreaterThan(0);

      await testAgenda.stop(true);

      // Any socket still alive post-stop must be unref'd -- it can no longer
      // hold the process open on its own, which is the actual bug this fixes.
      const socketsAfterStop = process._getActiveHandles()
        .filter(h => h.constructor.name === 'Socket' && !h.destroyed);
      for (const socket of socketsAfterStop) {
        expect(socket.hasRef()).toBe(false);
      }

      expect(testAgenda.getStats().handlesUnrefed).toBeGreaterThan(0);
    });

    // Reproduces https://github.com/agenda/agenda/issues/1786: JobProcessor's
    // jobProcessing()/checkIfJobIsStillAlive() arm bare setTimeout()s (never
    // stored, never unref'd, never cleared by stop()/drain()) whenever a job's
    // repeat interval is within/around processEvery (default ~5s). A 1-second
    // recurring job hits this reliably within a few seconds of running.
    it('clears JobProcessor reprocess timers left behind by agenda/agenda#1786', async () => {
      const { MongoBackend } = await import('@agendajs/mongo-backend');
      const testAgenda = new SafeAgenda({
        backend: new MongoBackend({ address: MONGO_URI, collection: 'agendaJobs_safeagenda_test_2' }),
        verbose: false
      });

      await testAgenda.initialize();
      testAgenda.define('tick', async () => { });
      await testAgenda.start();
      await testAgenda.every('1 second', 'tick');

      // Give the 1s-interval job a few run cycles to land in the race window
      // (nextRunAt within processEvery of "now") that arms the leaked timer.
      await new Promise(r => setTimeout(r, 6000));

      await testAgenda.cancel({});
      await testAgenda.stop(true);

      expect(testAgenda.getStats().reprocessTimersCleared).toBeGreaterThan(0);
    }, 15000);
  });

  describe('Bootstrap and Scheduling Lifecycle', () => {
    let originalExit;
    let consoleLogSpy;
    let consoleErrorSpy;

    beforeAll(() => {
      originalExit = process.exit;
      // Prevent the test runner process from actually exiting when the
      // application code calls process.exit during shutdown tests.
      process.exit = jest.fn();
      consoleLogSpy = jest.spyOn(console, 'log').mockImplementation(() => { });
      consoleErrorSpy = jest.spyOn(console, 'error').mockImplementation(() => { });
    });

    afterAll(() => {
      process.exit = originalExit;
      consoleLogSpy.mockRestore();
      consoleErrorSpy.mockRestore();
    });

    beforeEach(() => {
      process.exit.mockClear();
    });

    afterEach(async () => {
      // bootstrap() starts the Agenda processor and fires a fire-and-forget
      // `agenda.now('sync-products-job')` run. If we don't wait for that
      // background job here, it finishes after the test body resolves — Jest
      // then reports "Cannot log after tests are done", and once afterAll
      // closes Mongo the in-flight bulkWrite throws "Client must be connected".
      // drain() waits for all running jobs to complete, then halts the
      // processor. Keep the shared Mongo connection open for later tests.
      try {
        await agenda.drain({ closeConnection: false });
      } catch (e) {
        // processor already stopped (e.g. by the graceful-shutdown test)
      }
    });

    it('should bootstrap agenda, define and schedule the sync job', async () => {
      await bootstrap();

      // The job is registered on the real Agenda instance
      expect(agenda.definitions['sync-products-job']).toBeDefined();

      // The recurring job is persisted in the real MongoDB
      const scheduled = await agenda.queryJobs({ name: 'sync-products-job' });
      expect(scheduled.jobs.length).toBeGreaterThan(0);

      // The immediate `now` run executes asynchronously; wait for it to write.
      await waitFor(async () => (await Product.countDocuments()) > 0, 8000);
      expect(await Product.countDocuments()).toBeGreaterThan(0);
    });

    it('should define a job that invokes syncProducts and handles errors', async () => {
      await bootstrap();

      const def = agenda.definitions['sync-products-job'];
      expect(def).toBeDefined();
      const jobCallback = def.fn;

      // Successful run
      await jobCallback({});
      expect(await Product.countDocuments()).toBeGreaterThan(0);

      // Error path inside the job callback
      const interceptorId = axios.interceptors.request.use(() => {
        throw new Error('Sync failed');
      });
      await expect(jobCallback({})).rejects.toThrow('Sync failed');
      axios.interceptors.request.eject(interceptorId);
    });

    it('should match the snapshot of the scheduled sync-products-job', async () => {
      // Start from a clean schedule so the snapshot is deterministic (only the
      // recurring job created by `every`, not the one-off `now` runs).
      await agenda.cancel({});
      await bootstrap();

      // Snapshot the *schedule* (recurring job definition) rather than raw
      // persisted documents, which contain volatile fields (_id, nextRunAt,
      // lockedAt, timestamps). We keep only jobs that have a repeatInterval
      // (the schedule) and project deterministic fields.
      const { jobs } = await agenda.queryJobs({ name: 'sync-products-job' });

      const schedule = jobs
        .filter(j => j.repeatInterval)
        .map(j => ({
          name: j.name,
          type: j.type,
          repeatInterval: j.repeatInterval ?? null,
          repeatTime: j.repeatTime ?? null,
          priority: j.priority,
          data: j.data
        }))
        .sort((a, b) => String(a.repeatInterval).localeCompare(String(b.repeatInterval)));

      expect(schedule).toMatchSnapshot();
    });

    it('should perform graceful shutdown successfully', async () => {
      await bootstrap(); // ensure the scheduler is started first

      await gracefulShutdown();

      expect(process.exit).toHaveBeenCalledWith(0);
    });
  });
});
