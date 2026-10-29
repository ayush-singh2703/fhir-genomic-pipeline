package com.ayushresearch.fhirgenomicpipeline.entity;

import com.ayushresearch.fhirgenomicpipeline.dto.CreatePatient;
import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;

import java.time.LocalDate;

@Entity
@Table(name="orders")
@Getter @Setter
@AllArgsConstructor

public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long orderId;

    @ManyToOne
    @JoinColumn(name = "patient_id")
    private Patient patient;

    @Column(name = "test_code")
    private String testCode;

    @Column(name = "order_priority")
    private String orderPriority;

    @Column(name = "order_date")
    private LocalDate orderDate;

}
