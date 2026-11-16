package genomicpipeline.processingservice.config;

import genomicpipeline.processingservice.event.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic labRequestsTopic(@Value("${pipeline.kafka.partitions}") int partitions) {
        return TopicBuilder.name(Topics.LAB_REQUESTS).partitions(partitions).replicas(1).build();
    }

    @Bean
    public NewTopic orderCreatedDlqTopic(@Value("${pipeline.kafka.partitions}") int partitions) {
        return TopicBuilder.name(Topics.ORDER_CREATED_DLQ).partitions(partitions).replicas(1).build();
    }

    @Bean
    public NewTopic labAcksDlqTopic(@Value("${pipeline.kafka.partitions}") int partitions) {
        return TopicBuilder.name(Topics.LAB_ACKS_DLQ).partitions(partitions).replicas(1).build();
    }

    @Bean
    public NewTopic pipelineEventsTopic() {
        return TopicBuilder.name(Topics.PIPELINE_EVENTS).partitions(1).replicas(1).build();
    }

    // One partition, so each command is handled by exactly one instance
    @Bean
    public NewTopic faultControlTopic() {
        return TopicBuilder.name(Topics.FAULT_CONTROL).partitions(1).replicas(1).build();
    }

    /**
     * Container factory for the fault-control listener only: manual offset
     * commits, so a crash command is committed BEFORE the process halts and is
     * not re-delivered to the other replica after the rebalance.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> controlListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(1);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0L, 0L)));
        return factory;
    }
}
