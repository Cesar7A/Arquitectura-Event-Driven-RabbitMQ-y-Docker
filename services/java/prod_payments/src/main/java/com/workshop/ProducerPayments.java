package com.workshop;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.MessageProperties;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;

public class ProducerPayments {

    private static final String EXCHANGE    = "direct_exchange";   // Tipo: direct
    private static final String ROUTING_KEY = "payments";
    private static final String[] METHODS   = {"CREDIT_CARD", "DEBIT_CARD", "PSE", "NEQUI", "DAVIPLATA"};
    private static final String[] CURRENCIES = {"COP", "USD", "EUR"};
    private static final String[] STATUSES   = {"APROBADO", "PENDIENTE", "APROBADO", "APROBADO"};

    public static void main(String[] args) throws Exception {
        String host     = System.getenv().getOrDefault("RABBITMQ_HOST", "localhost");
        int    port     = Integer.parseInt(System.getenv().getOrDefault("RABBITMQ_PORT", "5672"));
        String user     = System.getenv().getOrDefault("RABBITMQ_USER", "guest");
        String password = System.getenv().getOrDefault("RABBITMQ_PASS", "guest");

        System.out.printf("[prod_payments | Java] Conectando a RabbitMQ en %s:%d...%n", host, port);

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(port);
        factory.setUsername(user);
        factory.setPassword(password);
        factory.setRequestedHeartbeat(600);

        Random rnd     = new Random();
        int    txnId   = 1;
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

        while (true) {
            try (Connection conn = factory.newConnection();
                 Channel    ch   = conn.createChannel()) {

                ch.exchangeDeclare(EXCHANGE, "direct", true);
                System.out.printf("[prod_payments | Java] Conectado. Exchange: direct | routing_key='%s'%n", ROUTING_KEY);

                while (true) {
                    String method   = METHODS[rnd.nextInt(METHODS.length)];
                    String currency = CURRENCIES[rnd.nextInt(CURRENCIES.length)];
                    String status   = STATUSES[rnd.nextInt(STATUSES.length)];
                    double amount   = Math.round((rnd.nextDouble() * 4950 + 50) * 100.0) / 100.0;
                    String timestamp = LocalDateTime.now().format(fmt);

                    String json = String.format(
                        "{\"txn_id\":\"TXN-%06d\",\"order_ref\":\"ORD-%05d\",\"method\":\"%s\"," +
                        "\"amount\":%.2f,\"currency\":\"%s\",\"status\":\"%s\"," +
                        "\"gateway\":\"PayGateway_v2\",\"timestamp\":\"%s\"," +
                        "\"producer\":\"prod_payments (Java)\"}",
                        txnId, rnd.nextInt(99999) + 1, method, amount, currency, status, timestamp
                    );

                    ch.basicPublish(EXCHANGE, ROUTING_KEY,
                        MessageProperties.PERSISTENT_TEXT_PLAIN, json.getBytes("UTF-8"));

                    System.out.printf("  [SENT] Pago #TXN-%06d | %s | %.2f %s | Estado: %s%n",
                        txnId, method, amount, currency, status);
                    txnId++;
                    Thread.sleep(5000);
                }
            } catch (Exception e) {
                System.err.printf("[prod_payments] ERROR: %s. Reintentando en 5s...%n", e.getMessage());
                Thread.sleep(5000);
            }
        }
    }
}
