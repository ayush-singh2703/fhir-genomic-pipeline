package genomicpipeline.processingservice.retry;

import genomicpipeline.processingservice.event.Topics;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Polls the Kafka AdminClient for the Processing Service's consumer lag
 * (end offset minus committed offset, summed over partitions) and caches it,
 * so AORA can read the current lag band without a network call per failure.
 */
@Slf4j
@Component
public class ConsumerLagMonitor {

    private static final List<String> MONITORED_GROUPS = List.of(Topics.GROUP_ORDERS, Topics.GROUP_ACKS);
    private static final long ADMIN_TIMEOUT_SECONDS = 2;

    private final KafkaAdmin kafkaAdmin;
    private final long highThreshold;
    private final long criticalThreshold;
    private final AtomicLong currentLag = new AtomicLong(0);
    private volatile AdminClient adminClient;

    public ConsumerLagMonitor(KafkaAdmin kafkaAdmin,
                              @Value("${aora.lag.high-threshold}") long highThreshold,
                              @Value("${aora.lag.critical-threshold}") long criticalThreshold) {
        this.kafkaAdmin = kafkaAdmin;
        this.highThreshold = highThreshold;
        this.criticalThreshold = criticalThreshold;
    }

    @Scheduled(fixedDelayString = "${aora.lag.poll-interval-ms}")
    public void refreshLag() {
        try {
            if (adminClient == null) {
                adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties());
            }
            long total = 0;
            for (String group : MONITORED_GROUPS) {
                total += lagOf(group);
            }
            currentLag.set(total);
        } catch (Exception e) {
            // Keep the last known value; Kafka may be briefly unreachable
            log.debug("Could not refresh consumer lag: {}", e.getMessage());
        }
    }

    private long lagOf(String groupId) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed = adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata(groupId)
                .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (committed.isEmpty()) {
            return 0;
        }
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        committed.keySet().forEach(partition -> request.put(partition, OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets = adminClient
                .listOffsets(request)
                .all()
                .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        long lag = 0;
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
            ListOffsetsResult.ListOffsetsResultInfo end = endOffsets.get(entry.getKey());
            if (entry.getValue() != null && end != null) {
                lag += Math.max(0, end.offset() - entry.getValue().offset());
            }
        }
        return lag;
    }

    public long currentLag() {
        return currentLag.get();
    }

    public LagBand currentBand() {
        long lag = currentLag.get();
        if (lag >= criticalThreshold) {
            return LagBand.CRITICAL;
        }
        if (lag >= highThreshold) {
            return LagBand.HIGH;
        }
        return LagBand.LOW;
    }

    @PreDestroy
    public void close() {
        if (adminClient != null) {
            adminClient.close();
        }
    }
}
