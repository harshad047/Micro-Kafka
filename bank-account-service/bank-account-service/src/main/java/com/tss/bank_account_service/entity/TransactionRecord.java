package com.tss.bank_account_service.entity;

import jakarta.persistence.*;
import lombok.*;

@Entity
@Table(name = "transactions")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TransactionRecord {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private Long accountId;
    private Double amount;
    private String type; // DEPOSIT / WITHDRAW / TRANSFER
    private Long relatedAccountId; // for transfer: destination/ source id
    private Long timestamp;
}
