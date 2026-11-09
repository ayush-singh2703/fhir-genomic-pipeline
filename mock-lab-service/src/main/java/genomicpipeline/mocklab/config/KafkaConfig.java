package genomicpipeline.mocklab.config;

import genomicpipeline.mocklab.event.LabEvents;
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
    public NewTopic labAcksTopic(@Value("${pipeline.kafka.partitions}") int partitions) {
        return TopicBuilder.name(LabEvents.LAB_ACKS).partitions(partitions).replicas(1).build();
    }

    @Bean
    public NewTopic faultControlTopic() {
        return TopicBuilder.name(LabEvents.FAULT_CONTROL).partitions(1).replicas(1).build();
    }

    /** Manual commits, so a crash command is committed before the process halts. */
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
