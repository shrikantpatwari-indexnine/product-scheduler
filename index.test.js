jest.mock('axios');
jest.mock('./Product.js', () => ({
  countDocuments: jest.fn(),
  bulkWrite: jest.fn()
}));
jest.mock('./scheduler.js', () => {
  return Promise.resolve({
    define: jest.fn(),
    start: jest.fn(),
    every: jest.fn(),
    now: jest.fn(),
    on: jest.fn(),
    stop: jest.fn()
  });
});
jest.mock('mongoose', () => {
  const mockSchema = jest.fn();
  return {
    connect: jest.fn(),
    connection: {
      close: jest.fn()
    },
    Schema: mockSchema,
    model: jest.fn(() => ({
      bulkWrite: jest.fn()
    }))
  };
});

const axios = require('axios');
const Product = require('./Product.js');
const mongoose = require('mongoose');
const agendaPromise = require('./scheduler.js');
const { syncProducts, bootstrap, gracefulShutdown } = require('./index.js');

describe('Product Sync Scheduler Unit Tests', () => {
  beforeEach(() => {
    jest.clearAllMocks();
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
      const agenda = await agendaPromise;

      await bootstrap();

      expect(mongoose.connect).toHaveBeenCalledWith(
        process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/product_db'
      );
      expect(agenda.define).toHaveBeenCalledWith('sync-products-job', expect.any(Function));
      expect(agenda.start).toHaveBeenCalledTimes(1);
      expect(agenda.every).toHaveBeenCalledWith('1 minutes', 'sync-products-job');
      expect(agenda.now).toHaveBeenCalledWith('sync-products-job');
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
      const agenda = await agendaPromise;

      await bootstrap();

      // Find the callback passed to agenda.define
      const defineCall = agenda.define.mock.calls.find(call => call[0] === 'sync-products-job');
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
      const agenda = await agendaPromise;
      agenda.stop.mockResolvedValueOnce();
      mongoose.connection.close.mockResolvedValueOnce();

      await gracefulShutdown();

      expect(agenda.stop).toHaveBeenCalledTimes(1);
      expect(mongoose.connection.close).toHaveBeenCalledTimes(1);
      expect(process.exit).toHaveBeenCalledWith(0);
    });

    it('should handle errors during graceful shutdown and exit with code 1', async () => {
      const agenda = await agendaPromise;
      const shutdownError = new Error('Stop failed');
      agenda.stop.mockRejectedValueOnce(shutdownError);

      await gracefulShutdown();

      expect(agenda.stop).toHaveBeenCalledTimes(1);
      expect(process.exit).toHaveBeenCalledWith(1);
    });
  });
});
