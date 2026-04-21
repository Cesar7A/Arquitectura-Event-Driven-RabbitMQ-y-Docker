const amqp = require('amqplib');

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || 'localhost';
const RABBITMQ_PORT = process.env.RABBITMQ_PORT || '5672';
const RABBITMQ_USER = process.env.RABBITMQ_USER || 'guest';
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || 'guest';
const EXCHANGE      = 'direct_exchange';  // Tipo: direct
const QUEUE_NAME    = 'payments_queue';
const BINDING_KEY   = 'payments';         // Coincidencia exacta en direct exchange

let totalProcessed = 0;
let totalAmount    = 0;

async function connectAndConsume() {
  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:${RABBITMQ_PORT}`;
  console.log(`[cons_payments | Node.js] Conectando a RabbitMQ en ${RABBITMQ_HOST}:${RABBITMQ_PORT}...`);

  const conn    = await amqp.connect(url);
  const channel = await conn.createChannel();

  await channel.assertExchange(EXCHANGE, 'direct', { durable: true });
  await channel.assertQueue(QUEUE_NAME, { durable: true });
  await channel.bindQueue(QUEUE_NAME, EXCHANGE, BINDING_KEY);
  await channel.prefetch(1);

  console.log(`[cons_payments | Node.js] Esperando en '${QUEUE_NAME}' | Exchange: direct | binding='${BINDING_KEY}'`);

  channel.consume(QUEUE_NAME, (msg) => {
    if (!msg) return;
    try {
      const data = JSON.parse(msg.content.toString());
      totalProcessed++;
      totalAmount += (data.amount || 0);

      const time = new Date().toLocaleTimeString('es-CO');
      console.log(`\n[cons_payments | Node.js] Pago recibido a las ${time}`);
      console.log(`  TXN ID   : ${data.txn_id     || 'N/A'}`);
      console.log(`  Orden    : ${data.order_ref   || 'N/A'}`);
      console.log(`  Metodo   : ${data.method      || 'N/A'}`);
      console.log(`  Monto    : ${data.amount      || 0} ${data.currency || ''}`);
      console.log(`  Estado   : ${data.status      || 'N/A'}`);
      console.log(`  Gateway  : ${data.gateway     || 'N/A'}`);
      console.log(`  Productor: ${data.producer    || 'N/A'}`);
      console.log(`  Total procesados: ${totalProcessed} | Monto acumulado: ${totalAmount.toFixed(2)}`);

      channel.ack(msg);
    } catch (err) {
      console.error('[cons_payments] Error procesando mensaje:', err.message);
      channel.nack(msg, false, false);
    }
  });

  conn.on('error', (err) => { console.error('[cons_payments] Conexion error:', err.message); });
  conn.on('close', ()    => { throw new Error('Conexion cerrada'); });

  // Keep alive
  await new Promise((_, reject) => conn.on('close', () => reject(new Error('closed'))));
}

async function main() {
  while (true) {
    try {
      await connectAndConsume();
    } catch (err) {
      console.error(`[cons_payments] ERROR: ${err.message}. Reintentando en 5s...`);
      await new Promise(resolve => setTimeout(resolve, 5000));
    }
  }
}

main();
