package com.tss.bank_account_service.service;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.fasterxml.jackson.databind.JsonNode;
import com.tss.bank_account_service.entity.Account;
import com.tss.bank_account_service.entity.TransactionRecord;
import com.tss.bank_account_service.kafka.KafkaProducerService;
import com.tss.bank_account_service.repository.AccountRepository;
import com.tss.bank_account_service.repository.TransactionRepository;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class AccountService {

    private final AccountRepository accountRepo;
    private final TransactionRepository txnRepo;
    private final KafkaProducerService producer;

    public AccountService(AccountRepository accountRepo, TransactionRepository txnRepo, KafkaProducerService producer) {
        this.accountRepo = accountRepo;
        this.txnRepo = txnRepo;
        this.producer = producer;
    }

    /**
     * payload: { "ownerName": "...", "currency": "INR" }
     */
    public void createAccount(JsonNode payload, String requestId) {
        try {
            String owner = payload.path("ownerName").asText("unknown");
            String currency = payload.path("currency").asText("INR");

            Account acc = Account.builder()
                    .ownerName(owner)
                    .currency(currency)
                    .balance(0.0)
                    .status("ACTIVE")
                    .build();
            accountRepo.save(acc);

            Map<String,Object> ev = new HashMap<>();
            ev.put("eventType", "ACCOUNT_CREATED");
            ev.put("requestId", requestId);
            ev.put("accountId", acc.getId());
            ev.put("ownerName", acc.getOwnerName());
            producer.publishEvent("bank.events", String.valueOf(acc.getId()), ev);

            log.info("Created account id={} owner={}", acc.getId(), owner);
        } catch (Exception e) {
            publishError(requestId, "CREATE_ACCOUNT_FAILED", e.getMessage());
        }
    }

    /**
     * payload: { "accountId": 1 }
     */
    public void getBalance(JsonNode payload, String requestId) {
        try {
            Long id = payload.path("accountId").asLong(0L);
            Optional<Account> opt = accountRepo.findById(id);
            if (opt.isEmpty()) {
                publishError(requestId, "ACCOUNT_NOT_FOUND", "accountId=" + id);
                return;
            }
            Account a = opt.get();
            Map<String,Object> ev = new HashMap<>();
            ev.put("eventType", "BALANCE_INFO");
            ev.put("requestId", requestId);
            ev.put("accountId", a.getId());
            ev.put("balance", a.getBalance());
            producer.publishEvent("bank.events", String.valueOf(a.getId()), ev);
        } catch (Exception e) {
            publishError(requestId, "GET_BALANCE_FAILED", e.getMessage());
        }
    }

    /**
     * payload: { "accountId":1, "amount":500.0 }
     */
    @Transactional
    public void deposit(JsonNode payload, String requestId) {
        try {
            Long id = payload.path("accountId").asLong(0L);
            Double amount = payload.path("amount").asDouble(0.0);
            if (amount <= 0) {
                publishError(requestId, "INVALID_AMOUNT", "amount must be > 0");
                return;
            }
            Account a = accountRepo.findById(id).orElseThrow(() -> new RuntimeException("Account not found: " + id));
            a.setBalance(a.getBalance() + amount);
            accountRepo.save(a);

            TransactionRecord r = TransactionRecord.builder()
                    .accountId(id)
                    .amount(amount)
                    .type("DEPOSIT")
                    .timestamp(Instant.now().toEpochMilli())
                    .build();
            txnRepo.save(r);

            Map<String,Object> ev = new HashMap<>();
            ev.put("eventType", "DEPOSIT_SUCCESS");
            ev.put("requestId", requestId);
            ev.put("accountId", id);
            ev.put("amount", amount);
            ev.put("newBalance", a.getBalance());
            producer.publishEvent("bank.events", String.valueOf(id), ev);
        } catch (Exception e) {
            publishError(requestId, "DEPOSIT_FAILED", e.getMessage());
        }
    }

    /**
     * payload: { "accountId":1, "amount":100.0 }
     */
    @Transactional
    public void withdraw(JsonNode payload, String requestId) {
        try {
            Long id = payload.path("accountId").asLong(0L);
            Double amount = payload.path("amount").asDouble(0.0);
            if (amount <= 0) {
                publishError(requestId, "INVALID_AMOUNT", "amount must be > 0");
                return;
            }
            Account a = accountRepo.findById(id).orElseThrow(() -> new RuntimeException("Account not found: " + id));
            if (a.getBalance() < amount) {
                publishError(requestId, "INSUFFICIENT_FUNDS", "balance=" + a.getBalance());
                return;
            }
            a.setBalance(a.getBalance() - amount);
            accountRepo.save(a);

            TransactionRecord r = TransactionRecord.builder()
                    .accountId(id)
                    .amount(amount)
                    .type("WITHDRAW")
                    .timestamp(Instant.now().toEpochMilli())
                    .build();
            txnRepo.save(r);

            Map<String,Object> ev = new HashMap<>();
            ev.put("eventType", "WITHDRAW_SUCCESS");
            ev.put("requestId", requestId);
            ev.put("accountId", id);
            ev.put("amount", amount);
            ev.put("newBalance", a.getBalance());
            producer.publishEvent("bank.events", String.valueOf(id), ev);
        } catch (Exception e) {
            publishError(requestId, "WITHDRAW_FAILED", e.getMessage());
        }
    }

    /**
     * payload: { "fromAccountId":1, "toAccountId":2, "amount": 50.0 }
     */
    @Transactional
    public void transfer(JsonNode payload, String requestId) {
        try {
            Long fromId = payload.path("fromAccountId").asLong(0L);
            Long toId = payload.path("toAccountId").asLong(0L);
            Double amount = payload.path("amount").asDouble(0.0);
            if (fromId.equals(toId)) {
                publishError(requestId, "INVALID_TRANSFER", "from and to are same");
                return;
            }
            Account from = accountRepo.findById(fromId).orElseThrow(() -> new RuntimeException("From account not found: " + fromId));
            Account to = accountRepo.findById(toId).orElseThrow(() -> new RuntimeException("To account not found: " + toId));
            if (from.getBalance() < amount) {
                publishError(requestId, "INSUFFICIENT_FUNDS", "balance=" + from.getBalance());
                return;
            }

            from.setBalance(from.getBalance() - amount);
            to.setBalance(to.getBalance() + amount);
            accountRepo.save(from);
            accountRepo.save(to);

            TransactionRecord r1 = TransactionRecord.builder()
                    .accountId(fromId).amount(amount).type("TRANSFER_OUT").relatedAccountId(toId).timestamp(Instant.now().toEpochMilli()).build();
            TransactionRecord r2 = TransactionRecord.builder()
                    .accountId(toId).amount(amount).type("TRANSFER_IN").relatedAccountId(fromId).timestamp(Instant.now().toEpochMilli()).build();
            txnRepo.save(r1);
            txnRepo.save(r2);

            Map<String,Object> ev = new HashMap<>();
            ev.put("eventType", "TRANSFER_SUCCESS");
            ev.put("requestId", requestId);
            ev.put("fromAccountId", fromId);
            ev.put("toAccountId", toId);
            ev.put("amount", amount);
            ev.put("fromNewBalance", from.getBalance());
            ev.put("toNewBalance", to.getBalance());
            producer.publishEvent("bank.events", String.valueOf(fromId), ev);
            producer.publishEvent("bank.events", String.valueOf(toId), ev);

        } catch (Exception e) {
            publishError(requestId, "TRANSFER_FAILED", e.getMessage());
        }
    }

    private void publishError(String requestId, String errorCode, String message) {
        Map<String,Object> err = new HashMap<>();
        err.put("eventType", "ERROR");
        err.put("requestId", requestId);
        err.put("errorCode", errorCode);
        err.put("message", message);
        producer.publishEvent("bank.errors", requestId, err);
    }
}
