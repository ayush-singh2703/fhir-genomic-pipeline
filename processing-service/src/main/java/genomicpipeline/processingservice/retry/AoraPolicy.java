package genomicpipeline.processingservice.retry;

import genomicpipeline.processingservice.event.OrderPriority;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

import java.util.EnumMap;
import java.util.Map;

/**
 * AORA: Adaptive Order-Aware Retry Algorithm.
 *
 * Chooses the retry budget and backoff for each failed message from
 * (failure type, order priority, consumer-lag band):
 *
 *   PERMANENT  -> 0 retries, straight to the DLQ.
 *   TRANSIENT  -> retries from the table below; higher priority gets more,
 *                 higher lag gets fewer (routine orders get none at critical lag).
 *   UNCERTAIN  -> conservative: 2 retries (1 at critical lag), short backoff.
 *
 *   Transient retries   LOW   HIGH   CRITICAL
 *   STAT                 10      7          4
 *   URGENT                6      4          2
 *   ROUTINE               2      1          0
 *
 * Backoff is exponential from 500 ms (x2), capped per priority:
 * STAT 10 s, URGENT 8 s, ROUTINE 5 s.
 */
@Component
public class AoraPolicy {

    private static final long INITIAL_INTERVAL_MS = 500;
    private static final double MULTIPLIER = 2.0;

    private static final int UNCERTAIN_RETRIES = 2;
    private static final int UNCERTAIN_RETRIES_CRITICAL = 1;
    private static final long UNCERTAIN_INITIAL_INTERVAL_MS = 1000;
    private static final long UNCERTAIN_MAX_INTERVAL_MS = 4000;

    private static final Map<OrderPriority, Map<LagBand, Integer>> TRANSIENT_RETRIES = new EnumMap<>(OrderPriority.class);
    private static final Map<OrderPriority, Long> MAX_INTERVAL_MS = new EnumMap<>(OrderPriority.class);

    static {
        TRANSIENT_RETRIES.put(OrderPriority.STAT, budget(10, 7, 4));
        TRANSIENT_RETRIES.put(OrderPriority.URGENT, budget(6, 4, 2));
        TRANSIENT_RETRIES.put(OrderPriority.ROUTINE, budget(2, 1, 0));

        MAX_INTERVAL_MS.put(OrderPriority.STAT, 10_000L);
        MAX_INTERVAL_MS.put(OrderPriority.URGENT, 8_000L);
        MAX_INTERVAL_MS.put(OrderPriority.ROUTINE, 5_000L);
    }

    public BackOff backOffFor(FailureType failureType, OrderPriority priority, LagBand lagBand) {
        return switch (failureType) {
            case PERMANENT -> noRetries();
            case UNCERTAIN -> exponential(
                    lagBand == LagBand.CRITICAL ? UNCERTAIN_RETRIES_CRITICAL : UNCERTAIN_RETRIES,
                    UNCERTAIN_INITIAL_INTERVAL_MS,
                    UNCERTAIN_MAX_INTERVAL_MS);
            case TRANSIENT -> exponential(
                    retriesFor(priority, lagBand),
                    INITIAL_INTERVAL_MS,
                    MAX_INTERVAL_MS.get(priority));
        };
    }

    /** Number of retries AORA allows; exposed for tests and logging. */
    public int retriesFor(OrderPriority priority, LagBand lagBand) {
        return TRANSIENT_RETRIES.get(priority).get(lagBand);
    }

    private static BackOff exponential(int retries, long initialIntervalMs, long maxIntervalMs) {
        if (retries <= 0) {
            return noRetries();
        }
        ExponentialBackOff backOff = new ExponentialBackOff(initialIntervalMs, MULTIPLIER);
        backOff.setMaxInterval(maxIntervalMs);
        backOff.setMaxAttempts(retries);
        return backOff;
    }

    private static BackOff noRetries() {
        return new FixedBackOff(0L, 0L);
    }

    private static Map<LagBand, Integer> budget(int low, int high, int critical) {
        Map<LagBand, Integer> budget = new EnumMap<>(LagBand.class);
        budget.put(LagBand.LOW, low);
        budget.put(LagBand.HIGH, high);
        budget.put(LagBand.CRITICAL, critical);
        return budget;
    }
}
