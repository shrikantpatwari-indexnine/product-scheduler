const dotenv = require('dotenv');
dotenv.config();
const SafeAgenda = require('./lib/SafeAgenda.js');

const mongoUri = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/product_db';

const agendaPromise = (async () => {
  const { MongoBackend } = await import('@agendajs/mongo-backend');

  const agenda = new SafeAgenda({
    backend: new MongoBackend({
      address: mongoUri,
      collection: 'agendaJobs'
    })
  });

  // Construct the underlying Agenda instance now so agenda.on()/.define()
  // work immediately, same as before -- start() happens later in bootstrap().
  await agenda.initialize();

  agenda.on('ready', () => console.log('📅 Agenda connection established.'));
  agenda.on('error', (err) => console.error('❌ Agenda connection error:', err));

  return agenda;
})();

module.exports = agendaPromise;
