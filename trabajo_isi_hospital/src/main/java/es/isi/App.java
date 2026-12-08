package es.isi;

import java.nio.charset.StandardCharsets;

import org.json.JSONObject;

import com.espertech.esper.runtime.client.EPStatement;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;

public class App {

    // RabbitMQ configuration
    private static final String HOST = "localhost";
    private static final int PORT = 5672;
    private static final String USER = "guest";
    private static final String PASSWORD = "guest";

    private static final String INPUT_QUEUE = "trabajohospital";

    private Connection connection;
    private Channel inputChannel;
    private Channel outputChannel;
    private String inputQueueName;

    // Event schemas
    private static final String PACIENTE_SCHEMA =
            "@public @buseventtype create json schema "
            + "Paciente (ID_Paciente int, Urgencia int, Estado String, Especialidad_Req String, Fecha_Visita long)";

    private static final String DOCTOR_SCHEMA = 
            "@public @buseventtype create json schema "
            + "Doctor (ID_Doctor int, Especialista_en String, Disponible boolean)";

    // EPL patterns
    enum Pattern {

    Patron1(
        "@name('Patron1') "
        + "insert into Patron1 "
        + "select p.ID_Paciente as id, p.Especialidad_Req as especialidad, "
        + "p.Urgencia as prioridad, p.Estado as estado "
        + "from Paciente as p "
        + "where p.Urgencia = 5"
    ),

    Patron2(
        "@name('Patron2') "
        + "insert into Patron2 "
        + "select p.ID_Paciente as pacienteID, d.ID_Doctor as doctorID "
        + "from pattern [ "
        + "  every p = Paciente "
        + "  -> d = Doctor(Especialista_en = p.Especialidad_Req and Disponible = true) "
        + "     where timer:within(30 seconds) "
        + "]"
    ),

    Patron3(
        "@name('Patron3') "
        + "insert into Patron3 "
        + "select p.ID_Paciente as pacienteID, p.Especialidad_Req as especialidad, "
        + "p.Urgencia as urgencia "
        + "from pattern [ "
        + "  every p = Paciente(Urgencia = 5 and Estado = 'Esperando') "
        + "  -> (timer:interval(10 seconds) "
        + "      and not Doctor(Disponible = true and Especialista_en = p.Especialidad_Req)) "
        + "]"
    ),

    Patron4(
        "@name('Patron4') "
        + "insert into Patron4 "
        + "select p.ID_Paciente as pacienteID, p.Urgencia as urgenciaAntigua, "
        + "p2.Urgencia as urgenciaNueva "
        + "from pattern [ "
        + "  every p = Paciente "
        + "  -> p2 = Paciente(Urgencia > p.Urgencia and ID_Paciente = p.ID_Paciente) "
        + "     where timer:within(20 seconds) "
        + "]"
    ),

    Patron5(
        "@name('Patron5') "
        + "insert into Patron5 "
        + "select p.Especialidad_Req as especialidad, "
        + "count(distinct p.ID_Paciente) as totalPacientes "
        + "from Paciente.win:time(20 seconds) as p "
        + "group by p.Especialidad_Req "
        + "having count(distinct p.ID_Paciente) >= 5"
    ),

    Patron6(
        "@name('Patron6') "
        + "insert into Patron6 "
        + "select d.ID_Doctor as doctorID, d.Especialista_en as especialistaEn "
        + "from pattern [ "
        + "  every d = Doctor(Disponible = true) "
        + "  -> (timer:interval(40 seconds) "
        + "      and not Paciente(Especialidad_Req = d.Especialista_en) "
        + "      and not Doctor(ID_Doctor = d.ID_Doctor and Disponible = false)) "
        + "]"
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

    // Esquemas
    EsperUtils.deployPattern(PACIENTE_SCHEMA);
    EsperUtils.deployPattern(DOCTOR_SCHEMA);

    // Patrones: uno a uno
    for (Pattern p : Pattern.values()) {
        EPStatement statement = EsperUtils
                .deployPattern(p.getPattern())
                .getStatements()[0];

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
}
/* 
    // Generate EPL patterns
    private static String generatePatterns(Pattern... patterns) {

        StringBuilder builder = new StringBuilder();

        for (Pattern pattern : patterns) {

            builder.append(pattern.getPattern()).append(" ");
        }

        return builder.toString();
    }
}

*/