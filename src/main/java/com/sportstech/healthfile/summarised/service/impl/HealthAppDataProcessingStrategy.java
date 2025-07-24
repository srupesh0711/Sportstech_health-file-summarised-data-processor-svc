package com.sportstech.healthfile.summarised.service.impl;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.sportstech.config.util.AuthUtil;
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;
import com.sportstech.model.healthfile.summarised.MinutelySummarisedHealthFileData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class HealthAppDataProcessingStrategy extends AbstractSummarisedDataProcessingStrategy {

	@Autowired
	private RedissonClient redissonClient;

	@Override
	public boolean supports(SummarisedEventData eventData) {
		return "HEALTH_APP".equalsIgnoreCase(eventData.getSourceType());
	}

	@Override
	public SummarisedEventData processEvent(SummarisedEventData eventData, String eventId) {
		Long userId = AuthUtil.getUserPrincipal().getUserId();
		User user = User.builder().id(userId).build();
		LocalDateTime dateTime = resolveDateTime(eventData);
		log.info("dateTime : {}", String.valueOf(dateTime));

		processMinutelyData(userId, user, eventData, dateTime, eventId);

		return eventData;
	}

	private void processMinutelyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime,
			String eventId) {
		LocalDateTime fromMinute = dateTime.truncatedTo(ChronoUnit.MINUTES).minusMinutes(dateTime.getMinute() % 5);
		log.info("processMinutelyData fromMinute: {}", fromMinute);
		Instant startTime = Instant.now();
		RLock lock = redissonClient.getLock("HealthFileData-" + AuthUtil.getUserPrincipal().getUserId());
		try {
			lock.lock(5, TimeUnit.SECONDS);
			log.info("Acquired lock for session: {} ,healthapp", AuthUtil.getUserPrincipal().getUserId());
			MinutelySummarisedHealthFileData healthFileData = minutelySummarisedHealthFileDataRepository
					.findByUserIdAndDate(userId, dateTime).orElse(new MinutelySummarisedHealthFileData());
			log.info("healthFileData time: {} source: {}", healthFileData.getLocalDateTime(), healthFileData.getSource());

			SummarisedAvgData minutelyData = minutelySummarisedHealthFileDataRepository.findSummarised(userId, fromMinute);
			MinutelySummarisedHealthFileData minutelySummarised = saveMinutelySummarisedHealthFileData(userId, user,
					minutelyData, fromMinute, "HEALTH_APP");
			updateHourlySummarised(userId, user, minutelySummarised);

			log.info("Processed event for session: {}", AuthUtil.getUserPrincipal().getUserId());
		} catch (Exception e) {
			log.error("Error processing event for session {}: {}", AuthUtil.getUserPrincipal().getUserId(), e.getMessage());
		} finally {
			if (Objects.nonNull(lock) && lock.isLocked() && lock.isHeldByCurrentThread()) {
				lock.unlock(); // Release the lock in doFinally
				log.info("Released lock for session: {} healthapp", AuthUtil.getUserPrincipal().getUserId());
			}
			Instant endTime = Instant.now(); // Capture end time
			Duration processingTime = Duration.between(startTime, endTime);
			log.info("Processing time for healthapp summarised event {}: {} ms", eventId, processingTime.toMillis());
		}

	}

}
