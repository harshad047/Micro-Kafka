package com.tss.auth_service.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
public class KafkaProducerService {

	private final KafkaTemplate<String, String> kafkaTemplate;
	private final ObjectMapper mapper = new ObjectMapper();

	public KafkaProducerService(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/**
	 * Publish an arbitrary event payload (as JSON string) to topic. key can be
	 * requestId or username.
	 */
	public void publishEvent(String topic, String key, Map<String, Object> payload) {
		try {
			String json = mapper.writeValueAsString(payload);
			kafkaTemplate.send(topic, key, json);
			log.debug("Published event to {} key={} payload={}", topic, key, json);
		} catch (Exception ex) {
			log.error("Failed to publish event", ex);
		}
	}
}