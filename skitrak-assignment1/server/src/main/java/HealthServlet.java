import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;

/**
 * Health check endpoint of the server.
 * Returns a fixed status so we can check that the server is up.
 */
@WebServlet("/health")
public class HealthServlet extends HttpServlet {
    private static final String CONTENT_TYPE="application/json";
    private static final String HEALTH_RESPONSE="{\"status\":\"UP\"}";

    /**
     * Handles GET /health and returns the status of the server.
     *
     * @param req the HTTP request
     * @param res the HTTP response
     * @throws IOException if the response cannot be written
     */
    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
        res.setContentType(CONTENT_TYPE);
        res.setStatus(HttpServletResponse.SC_OK);
        res.getWriter().write(HEALTH_RESPONSE);
    }
}
