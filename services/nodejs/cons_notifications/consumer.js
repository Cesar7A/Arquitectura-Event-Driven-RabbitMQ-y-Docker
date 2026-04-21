const amqp = require('amqplib');

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || 'localhost';
const RABBITMQ_PORT = process.env.RABBITMQ_PORT || '5672';
const RABBITMQ_USER = process.env.RABBITMQ_USER || 'guest';
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || 'guest';
const EXCHANGE      = 'topic_exchange';   // Tipo: topic
const QUEUE_NAME    = 'notifications_queue';
const BINDING_KEY   = 'notifications.*';  // Wildcard: cualquier sub-clave de notifications

const stats = { total: 0, EMAIL: 0, SMS: 0, PUSH: 0, WHATSAPP: 0 };

async function connectAndConsume() {
  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:${RABBITMQ_PORT}`;
  console.log(`[cons_notifications | Node.js] Conectando a RabbitMQ en ${RABBITMQ_HOST}:${RABBITMQ_PORT}...`);

  const conn    = await amqp.connect(url);
  const channel = await conn.createChannel();

  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
  await channel.assertQueue(QUEUE_NAME, { durable: true });
  await channel.bindQueue(QUEUE_NAME, EXCHANGE, BINDING_KEY);
  await channel.prefetch(1);

  console.log(`[cons_notifications | Node.js] Esperando en '${QUEUE_NAME}' | Exchange: topic | binding='${BINDING_KEY}'`);

  channel.consume(QUEUE_NAME, (msg) => {
    if (!msg) return;
    try {
      const data = JSON.parse(msg.content.toString());
      stats.total++;
      const tipo = data.type || 'OTHER';
      if (stats[tipo] !== undefined) stats[tipo]++;

      const time = new Date().toLocaleTimeString('es-CO');
      console.log(`\n[cons_notifications | Node.js] Notificacion recibida a las ${time}`);
      console.log(`  Event ID : ${data.event_id  || 'N/A'}`);
      console.log(`  Tipo     : ${data.type       || 'N/A'}`);
      console.log(`  Usuario  : ${data.user_id    || 'N/A'}`);
      console.log(`  Destino  : ${data.recipient  || 'N/A'}`);
      console.log(`  Plantilla: ${data.template   || 'N/A'}`);
      console.log(`  Prioridad: ${data.priority   || 'N/A'}`);
      console.log(`  Productor: ${data.producer   || 'N/A'}`);
      console.log(`  Estadisticas -> Total: ${stats.total} | EMAIL: ${stats.EMAIL} | SMS: ${stats.SMS} | PUSH: ${stats.PUSH} | WA: ${stats.WHATSAPP}`);

      channel.ack(msg);
    } catch (err) {
      console.error('[cons_notifications] Error procesando mensaje:', err.message);
      channel.nack(msg, false, false);
    }
  });

  conn.on('error', (err) => { console.error('[cons_notifications] Error:', err.message); });
  await new Promise((_, reject) => conn.on('close', () => reject(new Error('closed'))));
}

async function main() {
  while (true) {
    try {
      await connectAndConsume();
    } catch (err) {
      console.error(`[cons_notifications] ERROR: ${err.message}. Reintentando en 5s...`);
      await new Promise(resolve => setTimeout(resolve, 5000));
    }
  }
}

main();
