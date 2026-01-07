package com.sportstech.healthfile.summarised.service.impl;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;

import org.springframework.stereotype.Component;

import com.sportstech.config.util.AuthUtil;
import com.sportstech.healthfile.summarised.dto.AvgSummarisationDTO;
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;
import com.sportstech.model.healthfile.summarised.MetricsBase;
import com.sportstech.model.healthfile.summarised.MinutelyInternalData;
import com.sportstech.model.healthfile.summarised.MinutelySummarisedHealthFileData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class InternalDataProcessingStrategy extends AbstractSummarisedDataProcessingStrategy {

	@Override
	public boolean supports(SummarisedEventData eventData) {
		return "INTERNAL".equalsIgnoreCase(eventData.getSourceType());
	}

	@Override
	public SummarisedEventData processEvent(SummarisedEventData eventData, String eventId) {
		Long userId = eventData.getUserId() != null ? eventData.getUserId() : AuthUtil.getUserPrincipal().getUserId();
		asyncLog("internal data processing for userId : {}", userId);
		User user = User.builder().id(userId).build();
		Instant resolveDateTimeStartTime = Instant.now();
		LocalDateTime dateTime = resolveDateTime(eventData);
		Instant resolveDateTimeEndTime = Instant.now();
		Duration resolveDateTimeProcessingTime = Duration.between(resolveDateTimeStartTime, resolveDateTimeEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for resolveDateTime: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), resolveDateTimeProcessingTime.toMillis());
		asyncLog("dateTime : {}", String.valueOf(dateTime));

		processMinutelyData(userId, user, eventData, dateTime);

		return eventData;
	}

	private void processMinutelyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		Instant minusMinutesStartTime = Instant.now();
		LocalDateTime fromMinute = dateTime.truncatedTo(ChronoUnit.MINUTES).minusMinutes(dateTime.getMinute() % 5);
		Instant minusMinutesEndTime = Instant.now();
		Duration minusMinutesProcessingTime = Duration.between(minusMinutesStartTime, minusMinutesEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for minusMinutes: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), minusMinutesProcessingTime.toMillis());
		asyncLog("processMinutelyData fromMinute: {}", fromMinute);
		asyncLog("calculating minutely : {}, {}", fromMinute);

		Instant minutelyInternalDataStartTime = Instant.now();
		MinutelyInternalData minutelyInternalData = minutelyInternalDataRepository.findByUserIdAndDate(userId, fromMinute)
				.orElse(new MinutelyInternalData());
		Instant minutelyInternalDataEndTime = Instant.now();
		Duration minutelyInternalDataProcessingTime = Duration.between(minutelyInternalDataStartTime,
				minutelyInternalDataEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for minutelyInternalData: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), minutelyInternalDataProcessingTime.toMillis());

		Instant saveMinutelyInternalStartTime = Instant.now();

		updateInternalData(minutelyInternalData, user, eventData, fromMinute);
		minutelyInternalDataRepository.save(minutelyInternalData);
		Instant saveMinutelyInternalEndTime = Instant.now();
		Duration processingTime = Duration.between(saveMinutelyInternalStartTime, saveMinutelyInternalEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for saveMinutelyInternal: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), processingTime.toMillis());

		Instant findMinutelySummarisedStartTime = Instant.now();
		SummarisedAvgData minutelyData = minutelySummarisedHealthFileDataRepository.findSummarised(userId, fromMinute);
		Instant findMinutelySummarisedEndTime = Instant.now();
		Duration findMinutelySummarisedProcessingTime = Duration.between(findMinutelySummarisedStartTime,
				findMinutelySummarisedEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for findMinutelySummarised: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), findMinutelySummarisedProcessingTime.toMillis());

		Instant saveMinutelySummarisedStartTime = Instant.now();
		MinutelySummarisedHealthFileData minutelySummarised = saveMinutelySummarisedHealthFileData(userId, user,
				minutelyData, fromMinute, "INTERNAL");
		Instant saveMinutelySummarisedEndTime = Instant.now();
		Duration saveMinutelySummarisedProcessingTime = Duration.between(saveMinutelySummarisedStartTime,
				saveMinutelySummarisedEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for saveMinutelySummarised: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), saveMinutelySummarisedProcessingTime.toMillis());

		updateHourlySummarised(userId, user, minutelySummarised);
	}

	private <T extends MetricsBase> void updateInternalData(T internalData, User user, SummarisedEventData eventData,
			LocalDateTime dateTime) {
		AvgSummarisationDTO heartRateData = calculateAvg(eventData.getHeartRate(), internalData.getHeartRate(),
				internalData.getHearRateCount(), internalData.getHeartRateCompensation());
		AvgSummarisationDTO heartRateVariabilityDailyData = calculateAvg(eventData.getHeartRateVariability(),
				internalData.getHeartRateVariability(), internalData.getHeartRateVariabilityCount(),
				internalData.getHeartRateVariabilityCompensation());
		AvgSummarisationDTO restingHeartRateDailyData = calculateAvg(eventData.getRestingHeartRate(),
				internalData.getRestingHeartRate(), internalData.getRestingHeartRateCount(),
				internalData.getRestingHeartRateCompensation());

		internalData.setUser(user);
		internalData.setLocalDateTime(dateTime);
		internalData.setDistance(defaultValue(internalData.getDistance(), 0).doubleValue()
				+ defaultValue(eventData.getDistance(), 0).doubleValue());
		internalData.setDuration(
				defaultValue(internalData.getDuration(), 0).longValue() + defaultValue(eventData.getDuration(), 0).longValue());
		internalData.setCalories((double) defaultValue(internalData.getCalories().doubleValue(), 0)
				+ (double) defaultValue(eventData.getCalories(), 0));
		internalData.setSteps(
				defaultValue(internalData.getSteps(), 0).longValue() + defaultValue(eventData.getSteps(), 0).longValue());
		internalData.setHeartRate(heartRateData.getNewValue().doubleValue());
		internalData.setHearRateCount(heartRateData.getCount());
		internalData.setHeartRateCompensation(heartRateData.getCompensation());
		internalData.setHeartRateVariability(heartRateVariabilityDailyData.getNewValue().doubleValue());
		internalData.setHeartRateVariabilityCount(heartRateVariabilityDailyData.getCount());
		internalData.setHeartRateVariabilityCompensation(heartRateVariabilityDailyData.getCompensation());
		internalData.setRestingHeartRate(restingHeartRateDailyData.getNewValue().doubleValue());
		internalData.setRestingHeartRateCount(restingHeartRateDailyData.getCount());
		internalData.setRestingHeartRateCompensation(restingHeartRateDailyData.getCompensation());
	}

	private <T> T defaultValue(T value, T defaultValue) {
		return value != null ? value : defaultValue;
	}

	private AvgSummarisationDTO calculateAvg(Double eventData, Double internalData, Long countValue,
			Double compensation) {
		if (eventData == null || eventData == 0) {
			return new AvgSummarisationDTO(countValue, internalData, compensation);
		}

		double currentSum = internalData * countValue;
		double y = eventData - compensation;
		double t = currentSum + y;
		compensation = (t - currentSum) - y;

		long newCount = countValue + 1;
		double newAvg = t / newCount;

		return AvgSummarisationDTO.builder().newValue(newAvg).count(newCount).compensation(compensation).build();
	}

}
