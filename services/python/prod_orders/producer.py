import pika, json, time, random, os
from datetime import datetime

RABBITMQ_HOST = os.environ.get('RABBITMQ_HOST', 'localhost')
RABBITMQ_PORT = int(os.environ.get('RABBITMQ_PORT', '5672'))
RABBITMQ_USER = os.environ.get('RABBITMQ_USER', 'guest')
RABBITMQ_PASS = os.environ.get('RABBITMQ_PASS', 'guest')
EXCHANGE      = 'direct_exchange'   # Tipo: direct (routing key exacta)
ROUTING_KEY   = 'orders'

def connect():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=RABBITMQ_HOST, port=RABBITMQ_PORT,
        credentials=credentials, heartbeat=600,
        blocked_connection_timeout=300
    ))

def main():
    print(f"[prod_orders | Python] Conectando a RabbitMQ en {RABBITMQ_HOST}:{RABBITMQ_PORT}...")
    order_id = 1
    while True:
        try:
            conn = connect()
            ch   = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type='direct', durable=True)
            print(f"[prod_orders | Python] Conectado. Exchange: direct | routing_key='{ROUTING_KEY}'")
            while True:
                msg = {
                    "order_id":  f"ORD-{order_id:05d}",
                    "customer":  f"Cliente_{random.randint(1, 200)}",
                    "product":   random.choice(["Laptop", "Telefono", "Tablet", "Monitor", "Teclado"]),
                    "quantity":  random.randint(1, 10),
                    "total_usd": round(random.uniform(50.0, 2000.0), 2),
                    "status":    "NUEVO",
                    "timestamp": datetime.now().isoformat(),
                    "producer":  "prod_orders (Python)"
                }
                ch.basic_publish(
                    exchange=EXCHANGE, routing_key=ROUTING_KEY,
                    body=json.dumps(msg),
                    properties=pika.BasicProperties(delivery_mode=2, content_type='application/json')
                )
                print(f"  [SENT] Orden #{msg['order_id']} | {msg['product']} x{msg['quantity']} = ${msg['total_usd']}")
                order_id += 1
                time.sleep(3)
        except Exception as e:
            print(f"[prod_orders] ERROR: {e}. Reintentando en 5s...")
            time.sleep(5)

if __name__ == '__main__':
    main()
