package genomicpipeline.orderservice.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Endpoints for the experiment runner only (not part of the clinical API):
 * export every order with its stage timestamps, and empty the table between runs.
 * Order IDs keep increasing across runs, so a late message from an earlier run
 * can never be applied to a new order with the same ID.
 * Timestamps are returned as epoch milliseconds so they are easy to compute with.
 */
@RestController
@RequestMapping("/internal/orders")
@RequiredArgsConstructor
public class InternalOrderController {

    private static final String EXPORT_SQL = """
            SELECT order_id,
                   patient_id,
                   test_code,
                   order_priority,
                   status,
                   (EXTRACT(EPOCH FROM created_at) * 1000)::bigint            AS created_at_ms,
                   (EXTRACT(EPOCH FROM processing_started_at) * 1000)::bigint AS processing_started_at_ms,
                   (EXTRACT(EPOCH FROM routed_to_lab_at) * 1000)::bigint      AS routed_to_lab_at_ms,
                   (EXTRACT(EPOCH FROM lab_acknowledged_at) * 1000)::bigint   AS lab_acknowledged_at_ms,
                   (EXTRACT(EPOCH FROM completed_at) * 1000)::bigint          AS completed_at_ms,
                   (EXTRACT(EPOCH FROM dlq_at) * 1000)::bigint                AS dlq_at_ms,
                   last_error
            FROM orders
            ORDER BY order_id
            """;

    private final JdbcTemplate jdbcTemplate;

    @GetMapping("/export")
    public List<Map<String, Object>> exportOrders() {
        return jdbcTemplate.queryForList(EXPORT_SQL);
    }

    @DeleteMapping
    public ResponseEntity<Void> resetOrders() {
        jdbcTemplate.execute("TRUNCATE TABLE orders");
        return ResponseEntity.noContent().build();
    }
}
