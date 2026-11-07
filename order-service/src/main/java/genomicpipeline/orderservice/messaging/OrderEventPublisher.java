package genomicpipeline.orderservice.messaging;

import genomicpipeline.orderservice.exception.OrderPublishException;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
@RequiredArgsConstructor
public class OrderEventPublisher {

    public static final String ORDER_CREATED_TOPIC = "order.created";
    private static final long SEND_TIMEOUT_SECONDS = 5;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final EventJson eventJson;

    /**
     * Publishes synchronously, so the caller knows the event is safely in Kafka
     * before telling the client the order was accepted. Key = orderId, so all
     * events for one order land on the same partition.
     */
    public void publishOrderCreated(OrderCreatedEvent event) {
        try {
            kafkaTemplate.send(ORDER_CREATED_TOPIC, String.valueOf(event.orderId()), eventJson.write(event))
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OrderPublishException(event.orderId(), e);
        } catch (ExecutionException | TimeoutException e) {
            throw new OrderPublishException(event.orderId(), e);
        }
    }
}
