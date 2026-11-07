package genomicpipeline.orderservice.exception;

/**
 * The order was saved but the OrderCreated event could not be written to Kafka.
 * The order is marked FAILED and the client gets a 503.
 */
public class OrderPublishException extends RuntimeException {

    public OrderPublishException(Long orderId, Throwable cause) {
        super("Could not publish OrderCreated event for order " + orderId, cause);
    }
}
