jest.mock('axios');
jest.mock('./Product.js', () => ({
  countDocuments: jest.fn(),
  bulkWrite: jest.fn()
}));
jest.mock('mongoose', () => {
  const mockSchema = jest.fn();
  return {
    connect: jest.fn().mockResolvedValue(true),
    connection: {
      close: jest.fn().mockResolvedValue()
    },
    Schema: mockSchema,
    model: jest.fn(() => ({
      bulkWrite: jest.fn()
    }))
  };
});

// NOTE: ./scheduler.js is NOT mocked here. We use the real Agenda instance
// connected to an in-memory MongoDB so the scheduler behavior is exercised
// end-to-end. This makes these tests integration tests, not pure unit tests.

const { MongoMemoryServer } = require('mongodb-memory-server');

let mongoServer;

let axios;
let Product;
let mongoose;
let agendaPromise;
let syncProducts;
let bootstrap;
let gracefulShutdown;
let agenda;

let defineSpy;
let startSpy;
let everySpy;
let nowSpy;
let stopSpy;

beforeAll(async () => {
  // 1. Start an in-memory MongoDB
  mongoServer = await MongoMemoryServer.create();
  process.env.MONGODB_URI = mongoServer.getUri();

  // 2. Reset the module registry so the real scheduler connects to the
  //    in-memory DB (MONGODB_URI must be set before scheduler.js is required).
  jest.resetModules();

  axios = require('axios');
  Product = require('./Product.js');
  mongoose = require('mongoose');
  agendaPromise = require('./scheduler.js'); // real Agenda
  ({ syncProducts, bootstrap, gracefulShutdown } = require('./index.js'));

  // 3. Get the real Agenda instance and spy on the methods we want to assert on
  agenda = await agendaPromise;
  defineSpy = jest.spyOn(agenda, 'define');
  startSpy = jest.spyOn(agenda, 'start');
  everySpy = jest.spyOn(agenda, 'every');
  nowSpy = jest.spyOn(agenda, 'now');
  stopSpy = jest.spyOn(agenda, 'stop');
});

afterAll(async () => {
  try {
    await agenda.stop();
  } catch (e) {
    // ignore
  }
  if (mongoServer) {
    await mongoServer.stop();
  }
});

afterEach(async () => {
  // Remove any scheduled/running jobs so tests stay isolated
  await agenda.cancel({});
});

describe('Product Sync Scheduler Tests (real Agenda)', () => {
  beforeEach(() => {
    jest.clearAllMocks();

    // Safe defaults so the real Agenda job runner never throws unexpectedly.
    // Individual tests override these with *Once variants.
    Product.countDocuments.mockResolvedValue(0);
    axios.get.mockResolvedValue({ data: [] });
  });

  it('should fetch products and perform bulk upsert successfully', async () => {
    const mockProducts = [
      {
        id: 1,
        title: 'Mock Product 1',
        price: 29.99,
        description: 'Test Description 1',
        category: 'Test Category 1',
        image: 'https://example.com/image1.png',
        rating: { rate: 4.5, count: 10 }
      },
      {
        id: 2,
        title: 'Mock Product 2',
        price: 39.99,
        description: 'Test Description 2',
        category: 'Test Category 2',
        image: 'https://example.com/image2.png',
        rating: { rate: 3.8, count: 5 }
      }
    ];

    Product.countDocuments.mockResolvedValueOnce(2);
    axios.get.mockResolvedValueOnce({ data: mockProducts });

    Product.bulkWrite.mockResolvedValueOnce({
      matchedCount: 0,
      upsertedCount: 2,
      modifiedCount: 0
    });

    const result = await syncProducts();

    expect(axios.get).toHaveBeenCalledWith('https://fakestoreapi.com/products', {
      params: { limit: 3 }
    });
    expect(Product.bulkWrite).toHaveBeenCalledTimes(1);
    const bulkOps = Product.bulkWrite.mock.calls[0][0];
    expect(bulkOps).toHaveLength(2);

    expect(bulkOps[0].updateOne.filter).toEqual({ productId: 1 });
    expect(bulkOps[0].updateOne.update.$set.title).toBe('Mock Product 1');
    expect(bulkOps[0].updateOne.update.$set.price).toBe(29.99);
    expect(bulkOps[0].updateOne.upsert).toBe(true);

    expect(bulkOps[1].updateOne.filter).toEqual({ productId: 2 });
    expect(bulkOps[1].updateOne.update.$set.title).toBe('Mock Product 2');
    expect(bulkOps[1].updateOne.upsert).toBe(true);

    expect(result).toEqual({
      matchedCount: 0,
      upsertedCount: 2,
      modifiedCount: 0
    });
  });

  it('should handle empty product list gracefully', async () => {
    Product.countDocuments.mockResolvedValueOnce(0);
    axios.get.mockResolvedValueOnce({ data: [] });

    const result = await syncProducts();

    expect(axios.get).toHaveBeenCalledWith('https://fakestoreapi.com/products', {
      params: { limit: 1 }
    });
    expect(Product.bulkWrite).not.toHaveBeenCalled();
    expect(result).toEqual({
      matchedCount: 0,
      upsertedCount: 0,
      modifiedCount: 0
    });
  });

  it('should propagate errors from API call', async () => {
    const mockError = new Error('Network Error');
    Product.countDocuments.mockResolvedValueOnce(0);
    axios.get.mockRejectedValueOnce(mockError);

    await expect(syncProducts()).rejects.toThrow('Network Error');
    expect(Product.bulkWrite).not.toHaveBeenCalled();
  });

  describe('Bootstrap and Scheduling Lifecycle', () => {
    let originalExit;
    let consoleLogSpy;
    let consoleErrorSpy;

    beforeAll(() => {
      originalExit = process.exit;
      process.exit = jest.fn();
      consoleLogSpy = jest.spyOn(console, 'log').mockImplementation(() => {});
      consoleErrorSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
    });

    afterAll(() => {
      process.exit = originalExit;
      consoleLogSpy.mockRestore();
      consoleErrorSpy.mockRestore();
    });

    beforeEach(() => {
      process.exit.mockClear();
    });

    it('should bootstrap agenda scheduler and define the sync job', async () => {
      mongoose.connect.mockResolvedValueOnce(true);

      await bootstrap();

      expect(mongoose.connect).toHaveBeenCalledWith(
        process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/product_db'
      );
      expect(defineSpy).toHaveBeenCalledWith('sync-products-job', expect.any(Function));
      expect(startSpy).toHaveBeenCalledTimes(1);
      expect(everySpy).toHaveBeenCalledWith('1 minutes', 'sync-products-job');
      expect(nowSpy).toHaveBeenCalledWith('sync-products-job');

      // The job is actually registered on the real Agenda instance
      expect(agenda.definitions['sync-products-job']).toBeDefined();
      // The recurring job is persisted in the DB
      const scheduled = await agenda.queryJobs({ name: 'sync-products-job' });
      expect(scheduled.jobs.length).toBeGreaterThan(0);
    });

    it('should handle bootstrap connection failures and exit process', async () => {
      const mockError = new Error('DB Connection Failed');
      mongoose.connect.mockRejectedValueOnce(mockError);

      await bootstrap();

      expect(mongoose.connect).toHaveBeenCalled();
      expect(process.exit).toHaveBeenCalledWith(1);
    });

    it('should define a job that invokes syncProducts and handles errors', async () => {
      mongoose.connect.mockResolvedValueOnce(true);

      await bootstrap();

      // The callback captured by the real agenda.define call
      const defineCall = defineSpy.mock.calls.find(call => call[0] === 'sync-products-job');
      expect(defineCall).toBeDefined();
      const jobCallback = defineCall[1];

      // Test successful job run
      Product.countDocuments.mockResolvedValueOnce(0);
      axios.get.mockResolvedValueOnce({ data: [] });
      await jobCallback({});

      expect(axios.get).toHaveBeenCalledWith('https://fakestoreapi.com/products', {
        params: { limit: 1 }
      });

      // Test error path inside the job callback
      const syncError = new Error('Sync failed');
      Product.countDocuments.mockResolvedValueOnce(0);
      axios.get.mockRejectedValueOnce(syncError);

      await expect(jobCallback({})).rejects.toThrow('Sync failed');
    });

    it('should perform graceful shutdown successfully', async () => {
      await gracefulShutdown();

      expect(stopSpy).toHaveBeenCalledTimes(1);
      expect(mongoose.connection.close).toHaveBeenCalledTimes(1);
      expect(process.exit).toHaveBeenCalledWith(0);
    });

    it('should handle errors during graceful shutdown and exit with code 1', async () => {
      const shutdownError = new Error('Stop failed');
      stopSpy.mockRejectedValueOnce(shutdownError);

      await gracefulShutdown();

      expect(stopSpy).toHaveBeenCalledTimes(1);
      expect(process.exit).toHaveBeenCalledWith(1);
    });
  });
});
