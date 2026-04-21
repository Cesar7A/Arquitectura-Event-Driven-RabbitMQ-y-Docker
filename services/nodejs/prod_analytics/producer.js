const amqp = require('amqplib');

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || 'localhost';
const RABBITMQ_PORT = process.env.RABBITMQ_PORT || '5672';
const RABBITMQ_USER = process.env.RABBITMQ_USER || 'guest';
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || 'guest';
const EXCHANGE      = 'topic_exchange';   // Tipo: topic
const ROUTING_KEY   = 'analytics.track';

const EVENT_TYPES  = ['PAGE_VIEW', 'CLICK', 'PURCHASE', 'SEARCH', 'LOGIN', 'LOGOUT', 'ADD_TO_CART'];
const PLATFORMS    = ['WEB', 'ANDROID', 'IOS', 'DESKTOP'];
const PAGES        = ['/home', '/products', '/cart', '/checkout', '/profile', '/search'];

let eventId = 1;

async function connectAndProduce() {
  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:${RABBITMQ_PORT}`;
  console.log(`[prod_analytics | Node.js] Conectando a RabbitMQ en ${RABBITMQ_HOST}:${RABBITMQ_PORT}...`);

  const conn    = await amqp.connect(url);
  const channel = await conn.createChannel();

  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
  console.log(`[prod_analytics | Node.js] Conectado. Exchange: topic | routing_key='${ROUTING_KEY}'`);

  conn.on('error', (err) => { console.error('[prod_analytics] Conexion error:', err.message); });
  conn.on('close', ()    => { console.log('[prod_analytics] Conexion cerrada, reconectando...'); });

  const interval = setInterval(async () => {
    try {
      const eventType = EVENT_TYPES[Math.floor(Math.random() * EVENT_TYPES.length)];
      const platform  = PLATFORMS[Math.floor(Math.random() * PLATFORMS.length)];
      const page      = PAGES[Math.floor(Math.random() * PAGES.length)];
      const userId    = Math.floor(Math.random() * 5000) + 1;
      const sessionMs = Math.floor(Math.random() * 300000);

      const msg = {
        event_id:    `EVT-${String(eventId).padStart(6, '0')}`,
        event_type:  eventType,
        user_id:     userId,
        session_id:  `sess_${Math.random().toString(36).substring(2, 10)}`,
        platform:    platform,
        page:        page,
        action:      eventType.toLowerCase(),
        session_ms:  sessionMs,
        ip:          `192.168.${Math.floor(Math.random()*255)}.${Math.floor(Math.random()*255)}`,
        timestamp:   new Date().toISOString(),
        producer:    'prod_analytics (Node.js)'
      };

      const body = Buffer.from(JSON.stringify(msg));
      channel.publish(EXCHANGE, ROUTING_KEY, body, {
        persistent: true,
        contentType: 'application/json'
      });

      console.log(`  [SENT] Analytics #${msg.event_id} | ${eventType} | User: ${userId} | ${platform} | ${page}`);
      eventId++;
    } catch (err) {
      console.error('[prod_analytics] Error al publicar:', err.message);
      clearInterval(interval);
    }
  }, 2000);
}

async function main() {
  while (true) {
    try {
      await connectAndProduce();
      // Wait indefinitely (interval keeps running)
      await new Promise(resolve => setTimeout(resolve, 1000 * 60 * 60 * 24));
    } catch (err) {
      console.error(`[prod_analytics] ERROR: ${err.message}. Reintentando en 5s...`);
      await new Promise(resolve => setTimeout(resolve, 5000));
    }
  }
}

main();
