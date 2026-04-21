import pika, json, time, random, os
from datetime import datetime

RABBITMQ_HOST = os.environ.get('RABBITMQ_HOST', 'localhost')
RABBITMQ_PORT = int(os.environ.get('RABBITMQ_PORT', '5672'))
RABBITMQ_USER = os.environ.get('RABBITMQ_USER', 'guest')
RABBITMQ_PASS = os.environ.get('RABBITMQ_PASS', 'guest')
EXCHANGE      = 'topic_exchange'    # Tipo: topic (routing key con wildcards)
ROUTING_KEY   = 'inventory.update'

PRODUCTS = ["Laptop-Pro", "Phone-X", "Tablet-S", "Monitor-4K", "Teclado-Mec", "Mouse-Ergo"]

def connect():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=RABBITMQ_HOST, port=RABBITMQ_PORT,
        credentials=credentials, heartbeat=600,
        blocked_connection_timeout=300
    ))

def main():
    print(f"[prod_inventory | Python] Conectando a RabbitMQ en {RABBITMQ_HOST}:{RABBITMQ_PORT}...")
    event_id = 1
    while True:
        try:
            conn = connect()
            ch   = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type='topic', durable=True)
            print(f"[prod_inventory | Python] Conectado. Exchange: topic | routing_key='{ROUTING_KEY}'")
            while True:
                product = random.choice(PRODUCTS)
                stock_before = random.randint(10, 500)
                change       = random.randint(-50, 100)
                msg = {
                    "event_id":     f"INV-{event_id:05d}",
                    "product_sku":  product,
                    "warehouse":    f"Bodega_{random.choice(['A', 'B', 'C'])}",
                    "stock_before": stock_before,
                    "change":       change,
                    "stock_after":  max(0, stock_before + change),
                    "action":       "ENTRADA" if change >= 0 else "SALIDA",
                    "timestamp":    datetime.now().isoformat(),
                    "producer":     "prod_inventory (Python)"
                }
                ch.basic_publish(
                    exchange=EXCHANGE, routing_key=ROUTING_KEY,
                    body=json.dumps(msg),
                    properties=pika.BasicProperties(delivery_mode=2, content_type='application/json')
                )
                print(f"  [SENT] Inventario #{msg['event_id']} | {product} {msg['action']} {abs(change)} uds -> Stock: {msg['stock_after']}")
                event_id += 1
                time.sleep(4)
        except Exception as e:
            print(f"[prod_inventory] ERROR: {e}. Reintentando en 5s...")
            time.sleep(5)

if __name__ == '__main__':
    main()
