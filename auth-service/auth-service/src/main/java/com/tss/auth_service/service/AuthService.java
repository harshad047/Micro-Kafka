package com.tss.auth_service.service;

import java.util.HashMap;
import java.util.Map;

import org.springframework.security.crypto.bcrypt.BCrypt;
import org.springframework.stereotype.Service;

import com.tss.auth_service.entity.User;
import com.tss.auth_service.kafka.KafkaProducerService;
import com.tss.auth_service.repository.UserRepository;
import com.tss.auth_service.security.JwtUtil;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class AuthService {

    private final UserRepository userRepository;
    private final JwtUtil jwtUtil;
    private final KafkaProducerService producer;

    public AuthService(UserRepository userRepository, JwtUtil jwtUtil, KafkaProducerService producer) {
        this.userRepository = userRepository;
        this.jwtUtil = jwtUtil;
        this.producer = producer;
    }

    public Map<String, Object> signup(String username, String password) {
        if (userRepository.existsByUsername(username)) {
            return Map.of("status", "ERROR", "message", "Username already exists");
        }
        String pwHash = BCrypt.hashpw(password, BCrypt.gensalt(12));
        User u = User.builder().username(username).passwordHash(pwHash).enabled(true).build();
        userRepository.save(u);

        // publish USER_CREATED event
        Map<String, Object> event = new HashMap<>();
        event.put("eventType", "USER_CREATED");
        event.put("username", username);
        event.put("userId", u.getId());
        producer.publishEvent("bank.events", username, event);

        log.info("User created: {}", username);
        return Map.of("status", "SUCCESS", "username", username);
    }

    public Map<String, Object> login(String username, String password) {
        var opt = userRepository.findByUsername(username);
        if (opt.isEmpty()) {
            return Map.of("status", "ERROR", "message", "Invalid credentials");
        }
        User u = opt.get();
        if (!BCrypt.checkpw(password, u.getPasswordHash())) {
            return Map.of("status", "ERROR", "message", "Invalid credentials");
        }

        String token = jwtUtil.generateToken(username);

        // publish USER_LOGGED_IN event (include token if you want)
        Map<String, Object> event = new HashMap<>();
        event.put("eventType", "USER_LOGGED_IN");
        event.put("username", username);
        event.put("userId", u.getId());
        event.put("token", token);
        producer.publishEvent("bank.events", username, event);

        return Map.of("status", "SUCCESS", "username", username, "token", token);
    }

}
