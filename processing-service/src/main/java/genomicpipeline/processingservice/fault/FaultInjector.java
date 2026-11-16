package genomicpipeline.processingservice.fault;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Crashes this process on command from the experiment runner. Runtime.halt()
 * kills the JVM immediately (no graceful shutdown, no offset commit), like a
 * real container crash. The same mechanism is used in Docker and Kubernetes,
 * so only the platform's reaction to the crash differs.
 */
@Slf4j
@Component
public class FaultInjector {

    private static final int CRASH_EXIT_CODE = 1;

    private final long startedAtMs = System.currentTimeMillis();
    private final AtomicBoolean crashAfterDatabaseWriteArmed = new AtomicBoolean(false);

    /** Commands issued before this instance started are stale (e.g. replayed after a restart). */
    public boolean isStale(long issuedAtMs) {
        return issuedAtMs < startedAtMs;
    }

    public void crashNow(String reason) {
        log.error("FAULT INJECTION: crashing now ({})", reason);
        Runtime.getRuntime().halt(CRASH_EXIT_CODE);
    }

    public void armCrashAfterDatabaseWrite() {
        log.warn("FAULT INJECTION: will crash after the next order's database write");
        crashAfterDatabaseWriteArmed.set(true);
    }

    public void crashIfArmedAfterDatabaseWrite(long orderId) {
        if (crashAfterDatabaseWriteArmed.compareAndSet(true, false)) {
            crashNow("after database write for order " + orderId + ", before Kafka offset commit");
        }
    }
}
