import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;

/**
 * GET /health. Always 200 while Tomcat is up: RabbitMQ is shared by all servers,
 * so failing on it would mark every ALB target unhealthy at once.
 * The broker state and confirm counters are in the body for monitoring.
 */
@WebServlet("/health")
public class HealthServlet extends HttpServlet {

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
        ChannelPool pool = (ChannelPool) getServletContext().getAttribute(AppContextListener.POOL);
        boolean brokerUp = pool != null && pool.isConnected();
        res.setStatus(200);
        res.setContentType("application/json");
        res.getWriter().write("{\"status\":\"UP\""
                + ",\"serverId\":\"" + getServletContext().getAttribute(AppContextListener.SERVER_ID) + "\""
                + ",\"broker\":\"" + (brokerUp ? "UP" : "DOWN") + "\""
                + ",\"confirmTimeouts\":" + SkierServlet.confirmTimeouts.get()
                + ",\"nacks\":" + SkierServlet.nacks.get() + "}");
    }
}
