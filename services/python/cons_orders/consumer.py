import pika, json, os
from datetime import datetime

RABBITMQ_HOST = os.environ.get('RABBITMQ_HOST', 'localhost')
RABBITMQ_PORT = int(os.environ.get('RABBITMQ_PORT', '5672'))
RABBITMQ_USER = os.environ.get('RABBITMQ_USER', 'guest')
RABBITMQ_PASS = os.environ.get('RABBITMQ_PASS', 'guest')
EXCHANGE      = 'direct_exchange'   # Tipo: direct
QUEUE_NAME    = 'orders_queue'
BINDING_KEY   = 'orders'            # Coincidencia exacta en direct exchange

def on_message(ch, method, properties, body):
    try:
        msg = json.loads(body)
        print(f"\n[cons_orders | Python] Mensaje recibido a las {datetime.now().strftime('%H:%M:%S')}")
        print(f"  Order ID  : {msg.get('order_id', 'N/A')}")
        print(f"  Cliente   : {msg.get('customer', 'N/A')}")
        print(f"  Producto  : {msg.get('product', 'N/A')} x{msg.get('quantity', 0)}")
        print(f"  Total     : ${msg.get('total_usd', 0)}")
        print(f"  Productor : {msg.get('producer', 'N/A')}")
        print(f"  Timestamp : {msg.get('timestamp', 'N/A')}")
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        print(f"[cons_orders] ERROR procesando mensaje: {e}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

def main():
    import time
    print(f"[cons_orders | Python] Conectando a RabbitMQ en {RABBITMQ_HOST}:{RABBITMQ_PORT}...")
    while True:
        try:
            credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
            conn = pika.BlockingConnection(pika.ConnectionParameters(
                host=RABBITMQ_HOST, port=RABBITMQ_PORT,
                credentials=credentials, heartbeat=600,
                blocked_connection_timeout=300
            ))
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type='direct', durable=True)
            ch.queue_declare(queue=QUEUE_NAME, durable=True)
            ch.queue_bind(exchange=EXCHANGE, queue=QUEUE_NAME, routing_key=BINDING_KEY)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=QUEUE_NAME, on_message_callback=on_message)
            print(f"[cons_orders | Python] Esperando en '{QUEUE_NAME}' | Exchange: direct | binding='{BINDING_KEY}'")
            ch.start_consuming()
        except Exception as e:
            print(f"[cons_orders] ERROR: {e}. Reintentando en 5s...")
            time.sleep(5)

if __name__ == '__main__':
    main()
