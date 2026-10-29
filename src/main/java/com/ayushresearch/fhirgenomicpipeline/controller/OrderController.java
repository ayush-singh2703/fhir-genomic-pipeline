package com.ayushresearch.fhirgenomicpipeline.controller;


import com.ayushresearch.fhirgenomicpipeline.dto.CreateOrder;
import com.ayushresearch.fhirgenomicpipeline.service.OrderService;
import lombok.AllArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
@AllArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping("/create")
    public ResponseEntity<String> create(@RequestBody CreateOrder order) {
        orderService.createOrder(order);

        return new ResponseEntity<>("Order created", HttpStatus.OK);
    }
}
