package genomicpipeline.processingservice.config;

import genomicpipeline.processingservice.event.EventJson;
import genomicpipeline.processingservice.event.Events.PipelineEvent;
import genomicpipeline.processingservice.event.Events.PriorityProbe;
import genomicpipeline.processingservice.event.OrderPriority;
import genomicpipeline.processingservice.event.Topics;
import genomicpipeline.processingservice.retry.AoraPolicy;
import genomicpipeline.processingservice.retry.ConsumerLagMonitor;
import genomicpipeline.processingservice.retry.FailureClassifier;
import genomicpipeline.processingservice.retry.FailureType;
import genomicpipeline.processingservice.retry.LagBand;
import genomicpipeline.processingservice.retry.PipelineEventPublisher;
import genomicpipeline.processingservice.retry.RetryStrategy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * The one place where Systems A/B and System B-AORA differ.
 *
 * Both use Spring Kafka's DefaultErrorHandler and the same DLQ recoverer
 * (failed records go to "<topic>.dlq"). FIXED applies one exponential backoff
 * to every failure; AORA supplies a per-record backoff from AoraPolicy.
 * Spring Boot applies this CommonErrorHandler bean to all @KafkaListeners
 * that use the default container factory.
 */
@Slf4j
@Configuration
public class ErrorHandlingConfig {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, String> kafkaTemplate,
            AoraPolicy aoraPolicy,
            FailureClassifier failureClassifier,
            ConsumerLagMonitor lagMonitor,
            PipelineEventPublisher eventPublisher,
            EventJson eventJson,
            @Value("${retry.strategy}") String strategyName,
            @Value("${retry.fixed.max-retries}") int fixedMaxRetries,
            @Value("${retry.fixed.initial-interval-ms}") long fixedInitialIntervalMs,
            @Value("${retry.fixed.multiplier}") double fixedMultiplier,
            @Value("${retry.fixed.max-interval-ms}") long fixedMaxIntervalMs) {

        RetryStrategy strategy = RetryStrategy.valueOf(strategyName.trim().toUpperCase());
        log.info("Kafka retry strategy: {}", strategy);

        DeadLetterPublishingRecoverer deadLetterRecoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                // Negative partition: let Kafka choose the DLQ partition
                (record, exception) -> new TopicPartition(record.topic() + Topics.DLQ_SUFFIX, -1));

        ConsumerRecordRecoverer recoverer = (record, exception) -> {
            eventPublisher.publish(pipelineEvent("DLQ", record, exception, 0, strategy,
                    failureClassifier, lagMonitor, eventJson));
            log.warn("Order {} sent to {}{} after: {}", record.key(), record.topic(), Topics.DLQ_SUFFIX,
                    failureClassifier.rootCauseName(exception));
            deadLetterRecoverer.accept(record, exception);
        };

        BackOff fixedBackOff = fixedBackOff(fixedMaxRetries, fixedInitialIntervalMs, fixedMultiplier, fixedMaxIntervalMs);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, fixedBackOff);

        if (strategy == RetryStrategy.AORA) {
            // Called on a record's first failure; the returned BackOff decides
            // how many retries that record gets and how long to wait between them
            errorHandler.setBackOffFunction((record, exception) -> {
                FailureType failureType = failureClassifier.classify(exception);
                OrderPriority priority = priorityOf(record, eventJson);
                LagBand lagBand = lagMonitor.currentBand();
                log.info("AORA order={} failure={} priority={} lag={} ({})",
                        record.key(), failureType, priority, lagBand, lagMonitor.currentLag());
                return aoraPolicy.backOffFor(failureType, priority, lagBand);
            });
        }

        // Every failed delivery (first failure and each failed retry) becomes a pipeline event
        errorHandler.setRetryListeners((record, exception, deliveryAttempt) ->
                eventPublisher.publish(pipelineEvent("FAILED_ATTEMPT", record, exception, deliveryAttempt,
                        strategy, failureClassifier, lagMonitor, eventJson)));

        return errorHandler;
    }

    private static BackOff fixedBackOff(int maxRetries, long initialIntervalMs, double multiplier, long maxIntervalMs) {
        ExponentialBackOff backOff = new ExponentialBackOff(initialIntervalMs, multiplier);
        backOff.setMaxInterval(maxIntervalMs);
        backOff.setMaxAttempts(maxRetries);
        return backOff;
    }

    private static PipelineEvent pipelineEvent(String type,
                                               ConsumerRecord<?, ?> record,
                                               Exception exception,
                                               int attempt,
                                               RetryStrategy strategy,
                                               FailureClassifier failureClassifier,
                                               ConsumerLagMonitor lagMonitor,
                                               EventJson eventJson) {
        return new PipelineEvent(
                type,
                record.key() == null ? null : String.valueOf(record.key()),
                record.topic(),
                priorityOf(record, eventJson).name(),
                failureClassifier.classify(exception).name(),
                lagMonitor.currentBand().name(),
                lagMonitor.currentLag(),
                attempt,
                strategy.name(),
                failureClassifier.rootCauseName(exception),
                System.currentTimeMillis());
    }

    /** Reads "priority" from any JSON payload; ROUTINE if it is missing or unreadable. */
    private static OrderPriority priorityOf(ConsumerRecord<?, ?> record, EventJson eventJson) {
        try {
            PriorityProbe probe = eventJson.read(String.valueOf(record.value()), PriorityProbe.class);
            return probe.priority() == null ? OrderPriority.ROUTINE : OrderPriority.valueOf(probe.priority());
        } catch (Exception e) {
            return OrderPriority.ROUTINE;
        }
    }
}
