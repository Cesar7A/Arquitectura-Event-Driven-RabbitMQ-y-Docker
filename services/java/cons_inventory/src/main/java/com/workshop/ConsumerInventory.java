package com.workshop;

import com.rabbitmq.client.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.atomic.AtomicInteger;

public class ConsumerInventory {

    private static final String EXCHANGE    = "topic_exchange";    // Tipo: topic
    private static final String QUEUE_NAME  = "inventory_queue";
    private static final String BINDING_KEY = "inventory.*";       // Wildcard: cualquier sub-clave

    public static void main(String[] args) throws Exception {
        String host     = System.getenv().getOrDefault("RABBITMQ_HOST", "localhost");
        int    port     = Integer.parseInt(System.getenv().getOrDefault("RABBITMQ_PORT", "5672"));
        String user     = System.getenv().getOrDefault("RABBITMQ_USER", "guest");
        String password = System.getenv().getOrDefault("RABBITMQ_PASS", "guest");

        System.out.printf("[cons_inventory | Java] Conectando a RabbitMQ en %s:%d...%n", host, port);

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(port);
        factory.setUsername(user);
        factory.setPassword(password);
        factory.setRequestedHeartbeat(600);

        AtomicInteger counter = new AtomicInteger(0);
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern("HH:mm:ss");

        while (true) {
            try {
                Connection conn    = factory.newConnection();
                Channel    channel = conn.createChannel();

                channel.exchangeDeclare(EXCHANGE, "topic", true);
                channel.queueDeclare(QUEUE_NAME, true, false, false, null);
                channel.queueBind(QUEUE_NAME, EXCHANGE, BINDING_KEY);
                channel.basicQos(1);

                System.out.printf("[cons_inventory | Java] Esperando en '%s' | Exchange: topic | binding='%s'%n",
                    QUEUE_NAME, BINDING_KEY);

                DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                    String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    int count   = counter.incrementAndGet();
                    System.out.printf("%n[cons_inventory | Java] Mensaje #%d recibido a las %s%n",
                        count, LocalDateTime.now().format(fmt));
                    System.out.println("  Payload: " + body);

                    // Parse key fields manually (no external JSON lib)
                    System.out.println("  Procesado: evento de inventario registrado en sistema WMS");
                    System.out.println("  Total procesados: " + count);
                    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                };

                channel.basicConsume(QUEUE_NAME, false, deliverCallback, consumerTag -> {});
                // Block forever (connection keeps alive)
                synchronized (ConsumerInventory.class) {
                    ConsumerInventory.class.wait();
                }
            } catch (Exception e) {
                System.err.printf("[cons_inventory] ERROR: %s. Reintentando en 5s...%n", e.getMessage());
                Thread.sleep(5000);
            }
        }
    }
}
