package com.sportstech.healthfile.summarised.consumer;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Date;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.JsonPath;
import com.sportstech.config.kafka.AbstractKafkaConsumer;
import com.sportstech.config.model.Event;
import com.sportstech.config.util.AuthUtil;
import com.sportstech.healthfile.summarised.repository.MinutelyHealthAppDataRepository;
import com.sportstech.healthfile.summarised.service.impl.SummarisedDataProcessingStrategyFactory;
import com.sportstech.model.healthfile.dto.LocalTimeResponseDTO;
import com.sportstech.model.healthfile.dto.SummarisedAvgDTO;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;
import com.sportstech.model.healthfile.summarised.MetricsBase;
import com.sportstech.model.healthfile.summarised.MinutelyHealthAppData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@KafkaListener(id = "#{'${kafka.consumer.group.health.file.summarised.health.file.sync.data.processor}'}", topics = "#{'${kafka.topic.health.file.summarised.health.file.sync.data.processor}'}")
public class SummarisedHealthFileSyncDataConsumer extends AbstractKafkaConsumer<SummarisedAvgDTO> {

	@Autowired
	private ObjectMapper objectMapper;

	@Autowired
	private SummarisedDataProcessingStrategyFactory summarisedDataProcessingStrategyFactory;

	@Autowired
	protected MinutelyHealthAppDataRepository minutelyHealthAppDataRepository;

	@Override
	public void handle(Event<SummarisedAvgDTO> event) {
		Instant startTime = Instant.now(); // Capture start time to calculate record processing time
		try {

			Long userId = AuthUtil.getUserPrincipal().getUserId();
			User user = User.builder().id(userId).build();
			event.getData().getData().forEach(healthApp -> {
				LocalDateTime dateTime = resolveDateTime(healthApp);
				LocalDateTime fromMinute = dateTime.truncatedTo(ChronoUnit.MINUTES).minusMinutes(dateTime.getMinute() % 5);
				log.info("processMinutelyData fromMinute: {}", fromMinute);
				MinutelyHealthAppData minutelyHealthAppData = minutelyHealthAppDataRepository
						.findByUserIdAndDate(userId, fromMinute).orElse(new MinutelyHealthAppData());
				updateHealthAppData(minutelyHealthAppData, user, healthApp, fromMinute);
				minutelyHealthAppDataRepository.save(minutelyHealthAppData);
			});
			event.getData().getData().forEach(healthApp -> {
				summarisedDataProcessingStrategyFactory.getStrategy(healthApp).processEvent(healthApp, event.getUuid());
			});
			log.info("Processed event for session: {}", AuthUtil.getUserPrincipal().getUserId());
		} catch (

		Exception e) {
			log.error("Error processing event for session {}: {}", AuthUtil.getUserPrincipal().getUserId(), e.getMessage());
		} finally {
			Instant endTime = Instant.now(); // Capture end time
			Duration processingTime = Duration.between(startTime, endTime);
			Duration receviedTime = Duration.between(event.getTime(), startTime);
			log.info("Received time for healthapp event {}: {} ms", event.getUuid(), receviedTime.toMillis());
			log.info("Processing time for healthapp event {}: {} ms", event.getUuid(), processingTime.toMillis());
		}

	}

	@Override
	public SummarisedAvgDTO convertData(String message) {
		return objectMapper.convertValue(JsonPath.read(message, "$.data"), SummarisedAvgDTO.class);
	}

	private LocalDateTime resolveDateTime(SummarisedEventData eventData) {
		if (eventData.isLocalTime()) {
			String normalizedInput = eventData.getLocalDateTime().trim().contains(" ") ? eventData.getLocalDateTime()
					: eventData.getLocalDateTime() + " 00:00:00";
			DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
			return LocalDateTime.parse(normalizedInput, formatter);

		}
		String timeZone = eventData.getTimeZone() != null ? eventData.getTimeZone()
				: AuthUtil.getUserPrincipal().getTimeZone();

		LocalTimeResponseDTO localTimeResponse = getLocalTime(eventData.getTime(), timeZone);
		return localTimeResponse.getLocalDateTime();
	}

	private <T extends MetricsBase> void updateHealthAppData(T internalData, User user, SummarisedEventData eventData,
			LocalDateTime dateTime) {

		internalData.setUser(user);
		internalData.setLocalDateTime(dateTime);
		internalData.setDistance(defaultValue(eventData.getDistance(), 0).doubleValue());
		internalData.setDuration(defaultValue(eventData.getDuration(), 0).longValue());
		internalData.setCalories(defaultValue(eventData.getCalories(), 0).doubleValue());
		internalData.setSteps(defaultValue(eventData.getSteps(), 0).longValue());
		internalData.setHeartRate(defaultValue(eventData.getHeartRate(), 0).doubleValue());
		internalData.setHeartRateVariability(defaultValue(eventData.getHeartRateVariability(), 0).doubleValue());
		internalData.setRestingHeartRate(defaultValue(eventData.getRestingHeartRate(), 0).doubleValue());
	}

	private <T> T defaultValue(T value, T defaultValue) {
		return value != null ? value : defaultValue;
	}

	private LocalTimeResponseDTO getLocalTime(Long epochSec, String timeZone) {
		Instant instant = Instant.ofEpochSecond(epochSec);
		ZoneId zoneId = ZoneId.of(timeZone);
		ZonedDateTime zonedLocalTime = instant.atZone(zoneId);
		Instant zonedInstant = zonedLocalTime.toInstant();
		Date date = Date.from(zonedInstant);
		DateTimeFormatter formatter = DateTimeFormatter.ofPattern("dd-MM-yyyy HH:mm:ss z");
		String localtime = zonedLocalTime.format(formatter);
		log.info("MetricsUtil ::zonedlocaltime {} formatted localtime : {}", zonedLocalTime.toLocalDateTime(), localtime);
		LocalTimeResponseDTO response = LocalTimeResponseDTO.builder().date(date).formattedTime(localtime)
				.localDateTime(zonedLocalTime.toLocalDateTime()).build();
		return response;
	}

}
