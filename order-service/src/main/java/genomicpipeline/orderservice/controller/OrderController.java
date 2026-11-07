package genomicpipeline.orderservice.controller;


import genomicpipeline.orderservice.dto.CreateOrder;
import genomicpipeline.orderservice.dto.OrderResponse;
import genomicpipeline.orderservice.service.OrderService;
import jakarta.validation.Valid;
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
    public ResponseEntity<OrderResponse> create(@Valid @RequestBody CreateOrder order) {
        OrderResponse response = orderService.createOrder(order);

        return new ResponseEntity<>(response, HttpStatus.CREATED);
    }
}
