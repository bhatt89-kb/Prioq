package com.prioq.prioq;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Set;

/**
 * Requires an X-API-Key header on every request that changes tasks (POST and DELETE
 * under /tasks). Reads, /stats and the actuator endpoints stay open so Prometheus
 * and Grafana keep working. An empty prioq.api-key turns the check off.
 */
@Component
public class ApiKeyFilter extends OncePerRequestFilter {

    static final String HEADER = "X-API-Key";
    private static final Logger log = LoggerFactory.getLogger(ApiKeyFilter.class);
    private static final Set<String> READ_ONLY = Set.of("GET", "HEAD", "OPTIONS");

    /** SHA-256 of the configured key, or null when the check is disabled. */
    private final byte[] expectedHash;

    public ApiKeyFilter(@Value("${prioq.api-key:}") String apiKey) {
        if (apiKey == null || apiKey.isBlank()) {
            this.expectedHash = null;
            log.warn("prioq.api-key is empty: POST and DELETE on /tasks are NOT protected");
        } else {
            this.expectedHash = sha256(apiKey);
        }
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        if (expectedHash == null || READ_ONLY.contains(request.getMethod())) {
            return true;
        }
        String path = request.getRequestURI();
        return !(path.equals("/tasks") || path.startsWith("/tasks/") || path.startsWith("/dead/"));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        String given = request.getHeader(HEADER);
        // Compare hashes so the check takes the same time whatever the key length is.
        if (given != null && MessageDigest.isEqual(sha256(given), expectedHash)) {
            chain.doFilter(request, response);
            return;
        }
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.getWriter().write("{\"error\":\"missing or invalid API key\"}");
    }

    private static byte[] sha256(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
