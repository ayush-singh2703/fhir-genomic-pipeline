package genomicpipeline.processingservice.pipeline;

import genomicpipeline.processingservice.event.Events.OrderCreatedEvent;
import genomicpipeline.processingservice.exception.TransientProcessingException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Stands in for an external specimen registry. Fails at configurable rates so
 * that retry behaviour is exercised in every run, with identical rates in all
 * three systems:
 *  - transient-failure-rate: "registry temporarily unavailable" (retryable)
 *  - uncertain-failure-rate: unexpected response (cause unknown)
 */
@Component
public class SpecimenRegistrySimulator {

    private final double transientFailureRate;
    private final double uncertainFailureRate;

    public SpecimenRegistrySimulator(@Value("${simulation.transient-failure-rate}") double transientFailureRate,
                                     @Value("${simulation.uncertain-failure-rate}") double uncertainFailureRate) {
        this.transientFailureRate = transientFailureRate;
        this.uncertainFailureRate = uncertainFailureRate;
    }

    public void registerSpecimen(OrderCreatedEvent order) {
        double roll = ThreadLocalRandom.current().nextDouble();
        if (roll < transientFailureRate) {
            throw new TransientProcessingException(
                    "Specimen registry temporarily unavailable for order " + order.orderId());
        }
        if (roll < transientFailureRate + uncertainFailureRate) {
            throw new IllegalStateException(
                    "Unexpected specimen registry response for order " + order.orderId());
        }
    }
}
