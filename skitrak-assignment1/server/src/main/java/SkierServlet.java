import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;

import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.IOException;

/**
 * Swipe ingest endpoint:
 * POST /skiers/{resortID}/seasons/{seasonID}/days/{dayID}/skiers/{skierID}
 * Validates the URL and the body and returns 201. There is no aggregation in A1.
 */
@WebServlet("/skiers/*")
public class SkierServlet extends HttpServlet {
    private static final String CONTENT_TYPE="application/json";
    private static final String SUCCESS_RESPONSE="{\"message\":\"swipe recorded\"}";
    private static final int URL_PARTS=8;
    private static final int MIN_TIME=1;
    private static final int MAX_TIME=360;
    private static final int MIN_LIFT_ID=1;
    private static final int MAX_LIFT_ID=40;

    private final Gson gson = new Gson();

    /**
     * Handles a swipe POST. Returns 201 for a valid swipe and 400 otherwise.
     *
     * @param req the HTTP request
     * @param res the HTTP response
     * @throws IOException if the request cannot be read or the response cannot be written
     */
    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse res) throws IOException {
        res.setContentType(CONTENT_TYPE);

        //Check the URL, pathInfo looks like: /1/seasons/2026/days/1/skiers/123
        String urlPath = req.getPathInfo();
        if (!isUrlValid(urlPath)) {
            sendError(res, "invalid url");
            return;
        }

        //Read the request body
        StringBuilder body = new StringBuilder();
        try (BufferedReader reader = req.getReader()) {
            String line;
            while ((line = reader.readLine()) != null) {
                body.append(line);
            }
        }

        //Parse the body into a LiftRide
        LiftRide ride;
        try {
            ride = gson.fromJson(body.toString(), LiftRide.class);
        } catch (JsonSyntaxException e) {
            sendError(res, "invalid json");
            return;
        }

        if (!isLiftRideValid(ride)) {
            sendError(res, "invalid lift ride");
            return;
        }

        res.setStatus(HttpServletResponse.SC_CREATED);
        res.getWriter().write(SUCCESS_RESPONSE);
    }

    /**
     * Checks that the URL has the right parts and all IDs are positive integers.
     *
     * @param urlPath path after /skiers
     * @return true if the URL is valid, false otherwise
     */
    private boolean isUrlValid(String urlPath) {
        if (urlPath == null || urlPath.isEmpty()) {
            return false;
        }

        //Parts are ["", resortID, "seasons", seasonID, "days", dayID, "skiers", skierID]
        String[] parts = urlPath.split("/");
        if (parts.length != URL_PARTS) {
            return false;
        }
        if (!parts[2].equals("seasons") || !parts[4].equals("days") || !parts[6].equals("skiers")) {
            return false;
        }
        return isPositiveInt(parts[1]) && isPositiveInt(parts[3])
                && isPositiveInt(parts[5]) && isPositiveInt(parts[7]);
    }

    /**
     * Checks that time and liftID are present and inside the allowed range.
     *
     * @param ride parsed request body
     * @return true if the lift ride is valid, false otherwise
     */
    private boolean isLiftRideValid(LiftRide ride) {
        if (ride == null || ride.getTime() == null || ride.getLiftID() == null) {
            return false;
        }
        if (ride.getTime() < MIN_TIME || ride.getTime() > MAX_TIME) {
            return false;
        }
        return ride.getLiftID() >= MIN_LIFT_ID && ride.getLiftID() <= MAX_LIFT_ID;
    }

    /**
     * @param s string to check
     * @return true if the string is a positive integer, false otherwise
     */
    private boolean isPositiveInt(String s) {
        try {
            return Integer.parseInt(s) > 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /**
     * Writes a 400 response with an error message.
     *
     * @param res the HTTP response
     * @param msg error message
     * @throws IOException if the response cannot be written
     */
    private void sendError(HttpServletResponse res, String msg) throws IOException {
        res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
        res.getWriter().write("{\"message\":\"" + msg + "\"}");
    }
}
