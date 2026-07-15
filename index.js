const dotenv = require('dotenv');
dotenv.config();
const mongoose = require('mongoose');
const axios = require('axios');
const agendaPromise = require('./scheduler.js');
const Product = require('./Product.js');

const MONGO_URI = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/product_db';
const PRODUCTS_API_URL = process.env.PRODUCTS_API_URL || 'https://fakestoreapi.com/products';
const PRODUCTS_BATCH_LIMIT = parseInt(process.env.PRODUCTS_BATCH_LIMIT, 10) || 1;

// 1. Connect Mongoose to the database
async function connectDB() {
  try {
    await mongoose.connect(MONGO_URI);
    console.log('🔌 MongoDB connection via Mongoose successful.');
  } catch (error) {
    console.error('❌ MongoDB Mongoose connection failed:', error);
    process.exit(1);
  }
}

// 2. Core product sync function (exported for testing)
async function syncProducts() {
  // Determine the next batch offset based on how many products are already stored.
  // This ensures every run fetches the next `PRODUCTS_BATCH_LIMIT` products and
  // resumes correctly even after a restart.
  const skip = await Product.countDocuments();
  const limit = PRODUCTS_BATCH_LIMIT;

  console.log(`🔎 Requesting products with limit=${skip + limit}...`);

  const response = await axios.get(PRODUCTS_API_URL, {
    params: { limit: skip + limit }
  });
  const productsData = Array.isArray(response.data) ? response.data : (response.data.products || []);

  if (!productsData || productsData.length === 0) {
    console.log('⚠️ No products found in API response.');
    return { matchedCount: 0, upsertedCount: 0, modifiedCount: 0 };
  }

  console.log(`📥 Fetched ${productsData.length} products. Performing bulk upsert...`);

  const operations = productsData.map(prod => {
    const mappedProduct = {
      productId: prod.id,
      title: prod.title,
      price: prod.price,
      description: prod.description,
      category: prod.category,
      image: prod.image || prod.thumbnail,
      rating: prod.rating || { rate: 0, count: 0 },
      lastSynced: new Date()
    };

    return {
      updateOne: {
        filter: { productId: prod.id },
        update: { $set: mappedProduct },
        upsert: true
      }
    };
  });

  const result = await Product.bulkWrite(operations);
  console.log(`✅ Bulk upsert complete. Matched: ${result.matchedCount}, Upserted: ${result.upsertedCount}, Modified: ${result.modifiedCount}`);
  return result;
}

// 4. Initialize and start the application
async function bootstrap() {
  await connectDB();

  const agenda = await agendaPromise;

  // 3. Define the product synchronization agenda job
  agenda.define('sync-products-job', async (job) => {
    console.log('🔄 Executing product sync job...', job);
    try {
      await syncProducts();
    } catch (error) {
      console.error('❌ Error during product synchronization:', error.message);
      throw error;
    }
  });

  // Start agenda
  await agenda.start();
  console.log('🚀 Agenda scheduler started.');

  // Schedule the job to run every 10 minutes
  await agenda.every('1 minutes', 'sync-products-job');
  console.log('⏰ Job "sync-products-job" scheduled to run every 1 minutes.');

  // Run the sync job immediately on start
  console.log('⚡ Triggering initial immediate synchronization run...');
  await agenda.now('sync-products-job');
}

// 5. Handle graceful shutdown
async function gracefulShutdown() {
  console.log('\n🛑 Graceful shutdown initiated...');
  try {
    const agenda = await agendaPromise;
    await agenda.stop();
    console.log('📅 Agenda scheduler stopped.');
    await mongoose.connection.close();
    console.log('🔌 MongoDB connection closed.');
    process.exit(0);
  } catch (err) {
    console.error('❌ Error during graceful shutdown:', err);
    process.exit(1);
  }
}

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);

// Run bootstrap only if run directly as the entry point
const isMain = require.main === module;

if (isMain) {
  bootstrap().catch(err => {
    console.error('💥 Fatal error bootstrapping service:', err);
    process.exit(1);
  });
}

module.exports = {
  syncProducts,
  bootstrap,
  gracefulShutdown
};
