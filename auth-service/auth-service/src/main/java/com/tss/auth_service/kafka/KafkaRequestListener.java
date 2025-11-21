package com.tss.auth_service.kafka;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tss.auth_service.service.AuthService;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class KafkaRequestListener {

    private final AuthService authService;
    private final ObjectMapper mapper = new ObjectMapper();

    public KafkaRequestListener(AuthService authService) {
        this.authService = authService;
    }

    @KafkaListener(topics = "bank.requests", groupId = "auth-service")
    public void onMessage(String json) {
        try {
            JsonNode root = mapper.readTree(json);

            // Safe JSON reading (no getOrDefault)
            String action = root.path("action").asText("").toUpperCase();
            String requestId = root.path("requestId").asText("");

            JsonNode payloadNode = root.path("payload");

            String username = payloadNode.path("username").asText("");
            String password = payloadNode.path("password").asText("");

            log.debug("Received requestId={} action={} username={}", requestId, action, username);

            switch (action) {
                case "SIGNUP":
                case "REGISTER":
                    authService.signup(username, password);
                    break;

                case "LOGIN":
                    authService.login(username, password);
                    break;

                default:
                    log.debug("Action not related to auth-service: {}", action);
            }

        } catch (Exception ex) {
            log.error("Failed to process incoming request", ex);
        }
    }
}
