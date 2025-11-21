package com.tss.bank_account_service.entity;

import jakarta.persistence.*;
import lombok.*;

@Entity
@Table(name = "accounts")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Account {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String ownerName;

    @Column(nullable = false)
    private String currency = "INR";

    @Column(nullable = false)
    private Double balance = 0.0;

    @Column(nullable = false)
    private String status = "ACTIVE";
}
