package genomicpipeline.orderservice.dto;

import genomicpipeline.orderservice.common.OrderStatus;

/**
 * Returned after an order is accepted. orderId is the Order Service's own ID;
 * serviceRequestId is the HAPI FHIR ServiceRequest ID for the same order.
 */
public record OrderResponse(
        Long orderId,
        Long serviceRequestId,
        OrderStatus status
) {
}
