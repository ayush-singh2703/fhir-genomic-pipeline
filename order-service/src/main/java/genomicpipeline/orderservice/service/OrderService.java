package genomicpipeline.orderservice.service;

import genomicpipeline.orderservice.common.HapiFhirClient;
import genomicpipeline.orderservice.common.OrderStatus;
import genomicpipeline.orderservice.dto.CreateOrder;
import genomicpipeline.orderservice.dto.OrderResponse;
import genomicpipeline.orderservice.entity.Order;
import genomicpipeline.orderservice.exception.OrderPublishException;
import genomicpipeline.orderservice.exception.PatientNotFoundException;
import genomicpipeline.orderservice.messaging.OrderCreatedEvent;
import genomicpipeline.orderservice.messaging.OrderEventPublisher;
import genomicpipeline.orderservice.repository.OrderRepository;
import lombok.AllArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.Instant;

@Service
@AllArgsConstructor
public class OrderService {

    private static final int MAX_ERROR_LENGTH = 500;

    private final OrderRepository orderRepository;
    private final HapiFhirClient hapiFhirClient;
    private final OrderEventPublisher orderEventPublisher;

    public OrderResponse createOrder(CreateOrder createOrder) {
        // 1. The patient must exist in HAPI (the fixed Synthea dataset)
        hapiFhirClient.findPatientById(createOrder.patientId())
                .orElseThrow(() -> new PatientNotFoundException(createOrder.patientId()));

        // 2. Store the genomic order in HAPI as a FHIR ServiceRequest
        Long serviceRequestId = hapiFhirClient.createServiceRequest(
                createOrder.patientId(),
                createOrder.testCode(),
                createOrder.priority(),
                createOrder.orderDate());

        // 3. Save the order in the pipeline database as CREATED
        Instant now = Instant.now();
        Order order = Order.builder()
                .patientId(createOrder.patientId())
                .serviceRequestId(serviceRequestId)
                .testCode(createOrder.testCode())
                .orderPriority(createOrder.priority())
                .orderDate(createOrder.orderDate())
                .status(OrderStatus.CREATED)
                .createdAt(now)
                .updatedAt(now)
                .build();
        Order savedOrder = orderRepository.save(order);

        // 4. Publish OrderCreated: this starts the Kafka pipeline
        try {
            orderEventPublisher.publishOrderCreated(new OrderCreatedEvent(
                    savedOrder.getOrderId(),
                    savedOrder.getPatientId(),
                    savedOrder.getServiceRequestId(),
                    savedOrder.getTestCode(),
                    savedOrder.getOrderPriority(),
                    savedOrder.getCreatedAt()));
        } catch (OrderPublishException e) {
            // The order never entered the pipeline: record it as FAILED, not silently pending
            savedOrder.setStatus(OrderStatus.FAILED);
            savedOrder.setLastError(truncate(e.getMessage()));
            savedOrder.setUpdatedAt(Instant.now());
            orderRepository.save(savedOrder);
            throw e;
        }

        return new OrderResponse(
                savedOrder.getOrderId(),
                savedOrder.getServiceRequestId(),
                savedOrder.getStatus());
    }

    private static String truncate(String message) {
        if (message == null) {
            return null;
        }
        return message.length() <= MAX_ERROR_LENGTH ? message : message.substring(0, MAX_ERROR_LENGTH);
    }
}
