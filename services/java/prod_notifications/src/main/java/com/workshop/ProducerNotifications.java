package com.workshop;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.MessageProperties;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;

public class ProducerNotifications {

    private static final String EXCHANGE      = "topic_exchange";    // Tipo: topic
    private static final String ROUTING_KEY   = "notifications.send";
    private static final String[] TYPES       = {"EMAIL", "SMS", "PUSH", "WHATSAPP"};
    private static final String[] TEMPLATES   = {
        "Bienvenido al sistema", "Su pedido fue confirmado",
        "Pago procesado exitosamente", "Envio en camino",
        "Promo especial disponible", "Recordatorio de cita"
    };

    public static void main(String[] args) throws Exception {
        String host     = System.getenv().getOrDefault("RABBITMQ_HOST", "localhost");
        int    port     = Integer.parseInt(System.getenv().getOrDefault("RABBITMQ_PORT", "5672"));
        String user     = System.getenv().getOrDefault("RABBITMQ_USER", "guest");
        String password = System.getenv().getOrDefault("RABBITMQ_PASS", "guest");

        System.out.printf("[prod_notifications | Java] Conectando a RabbitMQ en %s:%d...%n", host, port);

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(port);
        factory.setUsername(user);
        factory.setPassword(password);
        factory.setRequestedHeartbeat(600);

        Random rnd      = new Random();
        int    eventId  = 1;
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

        while (true) {
            try (Connection conn = factory.newConnection();
                 Channel    ch   = conn.createChannel()) {

                ch.exchangeDeclare(EXCHANGE, "topic", true);
                System.out.printf("[prod_notifications | Java] Conectado. Exchange: topic | routing_key='%s'%n", ROUTING_KEY);

                while (true) {
                    String type      = TYPES[rnd.nextInt(TYPES.length)];
                    String template  = TEMPLATES[rnd.nextInt(TEMPLATES.length)];
                    int    userId    = rnd.nextInt(1000) + 1;
                    String timestamp = LocalDateTime.now().format(fmt);

                    String json = String.format(
                        "{\"event_id\":\"NOTIF-%05d\",\"type\":\"%s\",\"user_id\":%d," +
                        "\"recipient\":\"user_%d@example.com\",\"template\":\"%s\"," +
                        "\"priority\":\"%s\",\"timestamp\":\"%s\"," +
                        "\"producer\":\"prod_notifications (Java)\"}",
                        eventId, type, userId, userId, template,
                        rnd.nextInt(3) == 0 ? "ALTA" : "NORMAL", timestamp
                    );

                    ch.basicPublish(EXCHANGE, ROUTING_KEY,
                        MessageProperties.PERSISTENT_TEXT_PLAIN, json.getBytes("UTF-8"));

                    System.out.printf("  [SENT] Notificacion #NOTIF-%05d | Tipo: %s | Usuario: %d | Plantilla: %s%n",
                        eventId, type, userId, template);
                    eventId++;
                    Thread.sleep(4000);
                }
            } catch (Exception e) {
                System.err.printf("[prod_notifications] ERROR: %s. Reintentando en 5s...%n", e.getMessage());
                Thread.sleep(5000);
            }
        }
    }
}
