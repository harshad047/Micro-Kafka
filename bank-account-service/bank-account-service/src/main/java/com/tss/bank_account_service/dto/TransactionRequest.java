package com.tss.bank_account_service.dto;
import lombok.Data;
@Data
public class TransactionRequest { private Long accountId; private Double amount; }
