const dotenv = require('dotenv');
dotenv.config();

const mongoUri = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/product_db';

const agendaPromise = (async () => {
  const { Agenda } = await import('agenda');
  const { MongoBackend } = await import('@agendajs/mongo-backend');

  const agenda = new Agenda({
    backend: new MongoBackend({
      address: mongoUri,
      collection: 'agendaJobs'
    })
  });

  agenda.on('ready', () => console.log('📅 Agenda connection established.'));
  agenda.on('error', (err) => console.error('❌ Agenda connection error:', err));

  return agenda;
})();

module.exports = agendaPromise;
