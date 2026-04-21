import pika, json, os
from datetime import datetime

RABBITMQ_HOST = os.environ.get('RABBITMQ_HOST', 'localhost')
RABBITMQ_PORT = int(os.environ.get('RABBITMQ_PORT', '5672'))
RABBITMQ_USER = os.environ.get('RABBITMQ_USER', 'guest')
RABBITMQ_PASS = os.environ.get('RABBITMQ_PASS', 'guest')
EXCHANGE      = 'topic_exchange'    # Tipo: topic
QUEUE_NAME    = 'analytics_queue'
BINDING_KEY   = 'analytics.*'       # Wildcard: cualquier sub-clave de analytics

events_count = 0

def on_message(ch, method, properties, body):
    global events_count
    try:
        msg = json.loads(body)
        events_count += 1
        print(f"\n[cons_analytics | Python] Evento #{events_count} recibido a las {datetime.now().strftime('%H:%M:%S')}")
        print(f"  Event ID  : {msg.get('event_id', 'N/A')}")
        print(f"  Tipo      : {msg.get('event_type', 'N/A')}")
        print(f"  Usuario   : {msg.get('user_id', 'N/A')}")
        print(f"  Accion    : {msg.get('action', 'N/A')}")
        print(f"  Plataforma: {msg.get('platform', 'N/A')}")
        print(f"  Productor : {msg.get('producer', 'N/A')}")
        print(f"  Total procesados: {events_count}")
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        print(f"[cons_analytics] ERROR: {e}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

def main():
    import time
    print(f"[cons_analytics | Python] Conectando a RabbitMQ en {RABBITMQ_HOST}:{RABBITMQ_PORT}...")
    while True:
        try:
            credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
            conn = pika.BlockingConnection(pika.ConnectionParameters(
                host=RABBITMQ_HOST, port=RABBITMQ_PORT,
                credentials=credentials, heartbeat=600,
                blocked_connection_timeout=300
            ))
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type='topic', durable=True)
            ch.queue_declare(queue=QUEUE_NAME, durable=True)
            ch.queue_bind(exchange=EXCHANGE, queue=QUEUE_NAME, routing_key=BINDING_KEY)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=QUEUE_NAME, on_message_callback=on_message)
            print(f"[cons_analytics | Python] Esperando en '{QUEUE_NAME}' | Exchange: topic | binding='{BINDING_KEY}'")
            ch.start_consuming()
        except Exception as e:
            print(f"[cons_analytics] ERROR: {e}. Reintentando en 5s...")
            time.sleep(5)

if __name__ == '__main__':
    main()
