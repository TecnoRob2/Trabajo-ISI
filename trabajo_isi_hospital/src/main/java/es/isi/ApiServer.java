package es.isi;

import org.json.JSONArray;
import org.json.JSONObject;

import io.javalin.Javalin;
import io.javalin.http.Context;

public class ApiServer {

    private final Javalin app;
    private final int port;

    public ApiServer(int port) {
        this.port = port;
        this.app = Javalin.create();

        // Comprobar que el servicio está vivo
        app.get("/health", ctx -> json(ctx, 200, new JSONObject().put("status", "ok")));

        // Consultar eventos complejos guardados en BD
        // /eventos-complejos?patron=Patron3&limit=50
        app.get("/eventos-complejos", ctx -> {
            try {
                String patron = ctx.queryParam("patron");
                int limit = Math.min(ctx.queryParamAsClass("limit", Integer.class).getOrDefault(50), 500);

                JSONArray resultado = EsperUtils.leerEventosComplejosBD(patron, limit);
                ctx.contentType("application/json").status(200).result(resultado.toString(2));

            } catch (Exception e) {
                json(ctx, 500, new JSONObject().put("error", e.getMessage()));
            }
        });

        // Consultar TODOS los eventos simples guardados en BD
        // /eventos-simples?tipo=Paciente&limit=50
        app.get("/eventos-simples", ctx -> {
            try {
                String tipo = ctx.queryParam("tipo");
                int limit = Math.min(ctx.queryParamAsClass("limit", Integer.class).getOrDefault(50), 500);

                JSONArray resultado = EsperUtils.leerEventosSimplesBD(tipo, limit);
                ctx.contentType("application/json").status(200).result(resultado.toString(2));

            } catch (Exception e) {
                json(ctx, 500, new JSONObject().put("error", e.getMessage()));
            }
        });
    }

    private static void json(Context ctx, int status, JSONObject obj) {
        ctx.status(status).contentType("application/json").result(obj.toString(2));
    }

    public void start() {
        app.start(port);
        System.out.println("API REST escuchando en http://localhost:" + port);
    }

    public void stop() {
        app.stop();
    }
}