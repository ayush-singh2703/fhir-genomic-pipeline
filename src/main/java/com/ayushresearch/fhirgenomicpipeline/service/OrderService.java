package com.ayushresearch.fhirgenomicpipeline.service;

import com.ayushresearch.fhirgenomicpipeline.dto.CreateOrder;
import com.ayushresearch.fhirgenomicpipeline.repository.OrderRepository;
import lombok.AllArgsConstructor;
import org.springframework.core.annotation.Order;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;

@Service
@AllArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;

    public String createOrder(CreateOrder order) {

    orderRepository.save()
    }
}
