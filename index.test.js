// Integration tests exercising the REAL Agenda scheduler, the REAL mongoose
// Product model, the REAL axios client, and a REAL MongoDB instance.
//
// No modules are mocked. Requires a running MongoDB reachable at
// process.env.MONGODB_URI (falls back to mongodb://127.0.0.1:27017/product_db).

const mongoose = require('mongoose');
const axios = require('axios');
const Product = require('./Product.js');
const agendaPromise = require('./scheduler.js'); // real Agenda
const { syncProducts, bootstrap, gracefulShutdown } = require('./index.js');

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
  // NOTE: agenda@6 + @agendajs/mongo-backend leak internal timers/sockets across
  // repeated agenda.start() cycles (each bootstrap() call spins up a new
  // JobProcessor); those handles survive stop(true). The test script therefore
  // runs Jest with --forceExit so the run terminates instead of hanging.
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
