package es.isi;

import com.espertech.esper.runtime.client.EPStatement;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;

import java.nio.charset.StandardCharsets;
import org.json.JSONObject;

public class App {

    // RabbitMQ configuration
    private static final String HOST = "localhost";
    private static final int PORT = 5672;
    private static final String USER = "guest";
    private static final String PASSWORD = "guest";

    private static final String INPUT_QUEUE = "weather-readings2";

    private Connection connection;
    private Channel inputChannel;
    private Channel outputChannel;
    private String inputQueueName;

    // Event schemas
    private static final String TEMPERATURE_SCHEMA =
            "@public @buseventtype create json schema "
            + "Temperature (EvenTypeName String, temp int)";

    // EPL patterns
    enum Pattern {

        Patron1(
            "insert into Patron1 "
            + "select * from Temperature where temp > 10;"
        );

        private final String pattern;

        Pattern(String pattern) {
            this.pattern = pattern;
        }

        public String getPattern() {
            return pattern;
        }
    }

    public static void main(String[] args) throws Exception {

        App app = new App();
        app.run();
    }

    public void run() throws Exception {

        connectRabbitMQ();

        configureInput();

        configureOutput();

        configureEsper();

        consumeMessages();
    }

    // 1. Connect to RabbitMQ
    private void connectRabbitMQ() throws Exception {

        ConnectionFactory factory = new ConnectionFactory();

        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USER);
        factory.setPassword(PASSWORD);

        connection = factory.newConnection();

        inputChannel = connection.createChannel();
        outputChannel = connection.createChannel();

        System.out.println("Connected to RabbitMQ");
    }

    // 2. Configure input exchange and queue
    private void configureInput() throws Exception {

        inputChannel.queueDeclare(
            INPUT_QUEUE, true, false, false, null);

        inputQueueName = INPUT_QUEUE;

        System.out.println("Input configured");
    }

    // 3. Configure output queue
    private void configureOutput() throws Exception {

        outputChannel.queueDeclare(
                EsperUtils.OUTPUT_QUEUE_NAME,
                true, false, false, null);

        System.out.println("Output configured");
    }

    // 4. Configure Esper
    private void configureEsper() throws Exception {

        EsperUtils.init();

        // Deploy event schemas
        EsperUtils.deployPattern(TEMPERATURE_SCHEMA);

        // Deploy EPL patterns
        EPStatement[] statements = EsperUtils
                .deployPattern(generatePatterns(Pattern.Patron1))
                .getStatements();

        // Register listeners
        for (EPStatement statement : statements) {

            EsperUtils.addListener(statement, outputChannel);
        }

        System.out.println("Esper configured");
    }

    // 5. Consume messages from RabbitMQ
    private void consumeMessages() throws Exception {

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {

            String message = new String(
                    delivery.getBody(), StandardCharsets.UTF_8);

            System.out.println("RECIBIDO: " + message);

            processMessage(message);
        };

        inputChannel.basicConsume(
                inputQueueName, true,
                deliverCallback, consumerTag -> {});

        System.out.println("Waiting for messages...");
    }

    // 6. Send incoming events to Esper
    private void processMessage(String message) {

        try {

            JSONObject json = new JSONObject(message);

            String eventTypeName = json.getString("EventTypeName");

            EsperUtils.sendEventTyped(
                    json.toString(), eventTypeName);

        } catch (Exception e) {

            System.err.println("Error processing event: "
                    + e.getMessage());
        }
    }

    // Generate EPL patterns
    private static String generatePatterns(Pattern... patterns) {

        StringBuilder builder = new StringBuilder();

        for (Pattern pattern : patterns) {

            builder.append(pattern.getPattern()).append(" ");
        }

        return builder.toString();
    }
}