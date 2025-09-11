package com.sportstech.healthfile.summarised.consumer;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.JsonPath;
import com.sportstech.config.kafka.AbstractKafkaConsumer;
import com.sportstech.config.model.Event;
import com.sportstech.config.util.AuthUtil;
import com.sportstech.healthfile.summarised.service.impl.SummarisedDataProcessingStrategyFactory;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@KafkaListener(id = "#{'${kafka.consumer.group.health.file.summarised.data.processor}'}", topics = "#{'${kafka.topic.health.file.summarised.data.processor}'}")
public class SummarisedDataConsumer extends AbstractKafkaConsumer<SummarisedEventData> {

	@Autowired
	private ObjectMapper objectMapper;

	@Autowired
	private RedissonClient redissonClient;

	@Autowired
	private SummarisedDataProcessingStrategyFactory summarisedDataProcessingStrategyFactory;

	@Override
	public void handle(Event<SummarisedEventData> event) {
		// Instant startTime = Instant.now(); // Capture start time to calculate record
		// processing time
		Long userId;

		if (event.getData() != null && event.getData().getUserId() != null) {
			userId = event.getData().getUserId();
		} else if (AuthUtil.getUserPrincipal() != null) {
			userId = AuthUtil.getUserPrincipal().getUserId();
		} else {
			userId = 1000001L;
		}
		RLock lock = redissonClient.getLock("HealthFileData-" + userId);
		try {
			lock.lock(5, TimeUnit.SECONDS);
			log.info("Acquired lock for session: {}", userId);
			summarisedDataProcessingStrategyFactory.getStrategy(event.getData()).processEvent(event.getData(),
					event.getUuid());
			log.info("Processed event for session: {}", userId);
		} catch (Exception e) {
			log.error("Error processing event for session {}: {}", userId, e.getMessage());
		} finally {
			if (Objects.nonNull(lock) && lock.isLocked() && lock.isHeldByCurrentThread()) {
				lock.unlock(); // Release the lock in doFinally
				log.info("Released lock for session: {}", userId);
			}
			// Instant endTime = Instant.now(); // Capture end time
			// Duration processingTime = Duration.between(startTime, endTime);
			// Duration receviedTime = Duration.between(event.getTime(), startTime);
			// log.info("Received time for event {}: {} ms", event.getUuid(),
			// receviedTime.toMillis());
			// log.info("Processing time for event {}: {} ms", event.getUuid(),
			// processingTime.toMillis());
		}

	}

	@Override
	public SummarisedEventData convertData(String message) {
		return objectMapper.convertValue(JsonPath.read(message, "$.data"), SummarisedEventData.class);
	}

}
