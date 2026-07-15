#!/bin/bash
echo "🚀 Initializing Product Scheduler workspace..."
npm init -y
npm install agenda mongoose axios dotenv

# Create default .env file if it does not exist
if [ ! -f .env ]; then
  echo "MONGODB_URI=mongodb://127.0.0.1:27017/product_db" > .env
  echo "📄 Generated default .env file configuration."
fi
