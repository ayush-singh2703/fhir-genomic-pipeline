package genomicpipeline.processingservice.pipeline;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;

/**
 * Status and stage-timestamp updates on the orders table. Every update is
 * idempotent (COALESCE keeps the first timestamp, terminal states are never
 * overwritten), because Kafka may re-deliver a message after a crash.
 */
@Repository
@RequiredArgsConstructor
public class OrderStateRepository {

    private static final int MAX_ERROR_LENGTH = 500;

    private final JdbcTemplate jdbcTemplate;

    /** @return 0 if the order is unknown or already finished (then the message is skipped) */
    public int markProcessing(long orderId) {
        return jdbcTemplate.update("""
                UPDATE orders
                SET status = 'PROCESSING',
                    processing_started_at = COALESCE(processing_started_at, now()),
                    updated_at = now()
                WHERE order_id = ? AND status IN ('CREATED', 'PROCESSING', 'ROUTED_TO_LAB')
                """, orderId);
    }

    public int markRoutedToLab(long orderId) {
        return jdbcTemplate.update("""
                UPDATE orders
                SET status = 'ROUTED_TO_LAB',
                    routed_to_lab_at = COALESCE(routed_to_lab_at, now()),
                    updated_at = now()
                WHERE order_id = ? AND status IN ('PROCESSING', 'ROUTED_TO_LAB')
                """, orderId);
    }

    /** An order is COMPLETED only once the lab acknowledgement has been processed. */
    public int markCompleted(long orderId, Instant labAcknowledgedAt) {
        Timestamp acknowledgedAt = Timestamp.from(labAcknowledgedAt == null ? Instant.now() : labAcknowledgedAt);
        return jdbcTemplate.update("""
                UPDATE orders
                SET status = 'COMPLETED',
                    lab_acknowledged_at = COALESCE(lab_acknowledged_at, ?),
                    completed_at = COALESCE(completed_at, now()),
                    updated_at = now()
                WHERE order_id = ? AND status NOT IN ('COMPLETED', 'DLQ')
                """, acknowledgedAt, orderId);
    }

    public int markDeadLettered(long orderId, String error) {
        return jdbcTemplate.update("""
                UPDATE orders
                SET status = 'DLQ',
                    dlq_at = COALESCE(dlq_at, now()),
                    last_error = ?,
                    updated_at = now()
                WHERE order_id = ? AND status NOT IN ('COMPLETED', 'DLQ')
                """, truncate(error), orderId);
    }

    private static String truncate(String message) {
        if (message == null) {
            return null;
        }
        return message.length() <= MAX_ERROR_LENGTH ? message : message.substring(0, MAX_ERROR_LENGTH);
    }
}
