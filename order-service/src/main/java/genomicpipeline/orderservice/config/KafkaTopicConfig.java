package genomicpipeline.orderservice.config;

import genomicpipeline.orderservice.messaging.OrderEventPublisher;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    // Created on startup if missing; same partition count in every system
    @Bean
    public NewTopic orderCreatedTopic(@Value("${pipeline.kafka.partitions}") int partitions) {
        return TopicBuilder.name(OrderEventPublisher.ORDER_CREATED_TOPIC)
                .partitions(partitions)
                .replicas(1)
                .build();
    }
}
