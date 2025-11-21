package com.tss.bank_account_service.kafka;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tss.bank_account_service.service.AccountService;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class KafkaRequestListener {

    private final AccountService accountService;
    private final ObjectMapper mapper = new ObjectMapper();

    public KafkaRequestListener(AccountService accountService) {
        this.accountService = accountService;
    }

    /**
     * Expected message shape on bank.requests:
     * {
     *   "requestId":"uuid",
     *   "action":"CREATE_ACCOUNT" | "GET_BALANCE" | "DEPOSIT" | "WITHDRAW" | "TRANSFER",
     *   "payload": { ... }
     * }
     */
    @KafkaListener(topics = "bank.requests", groupId = "account-service")
    public void onMessage(String json) {
        try {
            log.debug("bank.requests -> {}", json);
            JsonNode root = mapper.readTree(json);
            String action = root.path("action").asText("").toUpperCase();
            String requestId = root.path("requestId").asText("");
            JsonNode payload = root.path("payload");

            switch (action) {
                case "CREATE_ACCOUNT":
                    accountService.createAccount(payload, requestId);
                    break;
                case "GET_BALANCE":
                    accountService.getBalance(payload, requestId);
                    break;
                case "DEPOSIT":
                    accountService.deposit(payload, requestId);
                    break;
                case "WITHDRAW":
                    accountService.withdraw(payload, requestId);
                    break;
                case "TRANSFER":
                    accountService.transfer(payload, requestId);
                    break;
                default:
                    log.warn("Action '{}' not handled by account-service", action);
            }
        } catch (Exception ex) {
            log.error("Failed to consume bank.requests message", ex);
        }
    }
}
