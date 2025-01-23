package com.sportstech.healthfile.summarised.service.impl;

import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;

import org.springframework.beans.factory.annotation.Autowired;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sportstech.config.model.Event;
import com.sportstech.config.util.AuthUtil;
import com.sportstech.healthfile.summarised.dto.AvgSummarisationDTO;
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.model.healthfile.dto.LocalTimeResponseDTO;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;
import com.sportstech.model.healthfile.summarised.DailyInternalData;
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.HourlyInternalData;
import com.sportstech.model.healthfile.summarised.HourlySummarisedHealthFileData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class InternalDataProcessingStrategyDuplicate extends AbstractSummarisedDataProcessingStrategy {

	@Autowired
	private ObjectMapper objectMapper;

	@Override
	public boolean supports(SummarisedEventData eventData) {
		return "INTERNAL".equalsIgnoreCase(eventData.getSourceType());
	}

	@Override
	public SummarisedEventData processEvent(Event<SummarisedEventData> event) {
		SummarisedEventData eventData = event.getData();
		Long userId = AuthUtil.getUserPrincipal().getUserId();
		User user = User.builder().id(userId).build();
		LocalDateTime dateTime = null;
		if (eventData.isLocalTime()) {
			// TODO convert string to localDateTime - eventData dateTime
		} else {
			String timeZone = AuthUtil.getUserPrincipal().getTimeZone();
			LocalTimeResponseDTO localTimeResponse = getLocalTime(eventData.getTime(), timeZone);
			dateTime = localTimeResponse.getLocalDateTime();
		}

		// Minutely Data
		LocalDateTime fromMinute = dateTime.truncatedTo(ChronoUnit.MINUTES).minusMinutes(dateTime.getMinute() % 5);

		// Hourly Data
		LocalDateTime fromHour = dateTime.truncatedTo(ChronoUnit.HOURS);
		LocalDateTime toHour = fromHour.plusHours(1);
		HourlyInternalData hourlyInternalData = hourlyInternalDataRepository.findByUserIdAndDate(userId, fromHour, toHour)
				.orElse(new HourlyInternalData());

		AvgSummarisationDTO heartRateData = calculateAvg(eventData.getHeartRate(),
				hourlyInternalData.getHeartRate().doubleValue(), hourlyInternalData.getHearRateCount().doubleValue(),
				hourlyInternalData.getHeartRateCompensation().doubleValue());
		AvgSummarisationDTO heartRateVariabilityData = calculateAvg(eventData.getHeartRateVariability(),
				hourlyInternalData.getHeartRateVariability(), hourlyInternalData.getHeartRateVariability(),
				hourlyInternalData.getHeartRateCompensation());
		AvgSummarisationDTO restingHeartRateData = calculateAvg(eventData.getHeartRate(),
				hourlyInternalData.getHeartRate().doubleValue(), hourlyInternalData.getHearRateCount().doubleValue(),
				hourlyInternalData.getHeartRateCompensation());
		log.info("hourlyInternalData steps : {}", hourlyInternalData.getSteps());
		log.info("eventdata steps : {}", eventData.getSteps());

		hourlyInternalData.setUser(user);
		hourlyInternalData.setLocalDateTime(
				hourlyInternalData.getLocalDateTime() != null ? hourlyInternalData.getLocalDateTime() : fromHour);
		hourlyInternalData.setCalories((hourlyInternalData.getCalories() != null ? hourlyInternalData.getCalories() : 0)
				+ (eventData.getCalories() != null ? eventData.getCalories() : 0));
		hourlyInternalData.setDistance((hourlyInternalData.getDistance() != null ? hourlyInternalData.getDistance() : 0.0)
				+ (eventData.getDistance() != null ? eventData.getDistance() : 0.0));
		hourlyInternalData.setDuration((hourlyInternalData.getDuration() != null ? hourlyInternalData.getDuration() : 0)
				+ (eventData.getDuration() != null ? eventData.getDuration() : 0));
		hourlyInternalData.setSteps((hourlyInternalData.getSteps() != null ? hourlyInternalData.getSteps() : 0)
				+ (eventData.getSteps() != null ? eventData.getSteps() : 0));
		hourlyInternalData.setHeartRate(heartRateData.getNewValue().doubleValue());
		hourlyInternalData.setHearRateCount(heartRateData.getCount());
		hourlyInternalData.setHeartRateCompensation(heartRateData.getCompensation());
		hourlyInternalData.setHeartRateVariability(heartRateVariabilityData.getNewValue().doubleValue());
		hourlyInternalData.setHeartRateVariabilityCount(heartRateVariabilityData.getCount());
		hourlyInternalData.setHeartRateVariabilityCompensation(heartRateVariabilityData.getCompensation());
		hourlyInternalData.setRestingHeartRate(restingHeartRateData.getNewValue().doubleValue());
		hourlyInternalData.setRestingHeartRateCount(restingHeartRateData.getCount());
		hourlyInternalData.setRestingHeartRateCompensation(heartRateVariabilityData.getCompensation());
		hourlyInternalDataRepository.save(hourlyInternalData);

		SummarisedAvgData hourlyAvgData = hourlySummarisedHealthFileDataRepository.findAvg(userId, fromHour);

		HourlySummarisedHealthFileData hourlySummarisedHealthFileData = hourlySummarisedHealthFileDataRepository
				.findByUserIdAndDate(userId, fromHour).orElse(new HourlySummarisedHealthFileData());

		log.info("hourlySummarisedHealthFileData : {}, {}", hourlySummarisedHealthFileData.getHeartRate(),
				hourlyAvgData.getHeartRate());

		hourlySummarisedHealthFileData.setUser(user);
		hourlySummarisedHealthFileData.setLocalDateTime(
				hourlySummarisedHealthFileData.getLocalDateTime() != null ? hourlySummarisedHealthFileData.getLocalDateTime()
						: fromHour);
		hourlySummarisedHealthFileData.setCalories(hourlyAvgData.getCalories().doubleValue());
		hourlySummarisedHealthFileData.setDistance(hourlyAvgData.getDistance().doubleValue());
		hourlySummarisedHealthFileData.setDuration(hourlyAvgData.getDuration());
		hourlySummarisedHealthFileData.setSteps(hourlyAvgData.getSteps());
		hourlySummarisedHealthFileData.setHeartRate(hourlyAvgData.getHeartRate().doubleValue());
		hourlySummarisedHealthFileData.setHeartRateVariability(hourlyAvgData.getHeartRateVariability().doubleValue());
		hourlySummarisedHealthFileData.setRestingHeartRate(hourlyAvgData.getRestingHeartRate().doubleValue());
		hourlySummarisedHealthFileDataRepository.save(hourlySummarisedHealthFileData);

		// Daily Data
		LocalDateTime startOfDay = dateTime.toLocalDate().atStartOfDay();
		DailyInternalData dailyInternalData = dailyInternalDataRepository.findByUserIdAndDate(userId, startOfDay)
				.orElse(new DailyInternalData());

		AvgSummarisationDTO heartRateDailyData = calculateAvg(eventData.getHeartRate(), dailyInternalData.getHeartRate(),
				dailyInternalData.getHearRateCount(), dailyInternalData.getHeartRateCompensation());
		AvgSummarisationDTO heartRateVariabilityDailyData = calculateAvg(eventData.getHeartRateVariability(),
				dailyInternalData.getHeartRateVariability(), dailyInternalData.getHeartRateVariabilityCount(),
				dailyInternalData.getHeartRateVariabilityCompensation());
		AvgSummarisationDTO restingHeartRateDailyData = calculateAvg(eventData.getRestingHeartRate(),
				dailyInternalData.getRestingHeartRate(), dailyInternalData.getRestingHeartRateCount(),
				dailyInternalData.getRestingHeartRateCompensation());

		dailyInternalData.setUser(User.builder().id(userId).build());
		dailyInternalData.setLocalDateTime(startOfDay);
		dailyInternalData.setCalories((dailyInternalData.getCalories() != null ? dailyInternalData.getCalories() : 0)
				+ (eventData.getCalories() != null ? eventData.getCalories() : 0));
		dailyInternalData.setDistance((dailyInternalData.getDistance() != null ? dailyInternalData.getDistance() : 0.0)
				+ (eventData.getDistance() != null ? eventData.getDistance() : 0.0));
		dailyInternalData.setDuration((dailyInternalData.getDuration() != null ? dailyInternalData.getDuration() : 0)
				+ (eventData.getDuration() != null ? eventData.getDuration() : 0));
		dailyInternalData.setSteps((dailyInternalData.getSteps() != null ? dailyInternalData.getSteps() : 0)
				+ (eventData.getSteps() != null ? eventData.getSteps() : 0));
		dailyInternalData.setHeartRate(heartRateDailyData.getNewValue().doubleValue());
		dailyInternalData.setHearRateCount(heartRateDailyData.getCount());
		dailyInternalData.setHeartRateCompensation(heartRateDailyData.getCompensation());
		dailyInternalData.setHeartRateVariability(heartRateVariabilityDailyData.getNewValue().doubleValue());
		dailyInternalData.setHeartRateVariabilityCount(heartRateVariabilityDailyData.getCount());
		dailyInternalData.setHeartRateVariabilityCompensation(heartRateVariabilityDailyData.getCompensation());
		dailyInternalData.setRestingHeartRate(restingHeartRateDailyData.getNewValue().doubleValue());
		dailyInternalData.setRestingHeartRateCount(restingHeartRateDailyData.getCount());
		dailyInternalData.setRestingHeartRateCompensation(restingHeartRateDailyData.getCompensation());
		dailyInternalDataRepository.save(dailyInternalData);

		SummarisedAvgData dailyAvgData = dailySummarisedHealthFileDataRepository.findAvg(userId, startOfDay);

		if (dailyAvgData != null) {
			DailySummarisedHealthFileData dailyInternalDataHealthFileData = dailySummarisedHealthFileDataRepository
					.findByUserIdAndDate(userId, startOfDay).orElse(new DailySummarisedHealthFileData());
			dailyInternalDataHealthFileData.setUser(User.builder().id(userId).build());
			dailyInternalDataHealthFileData.setLocalDateTime(startOfDay);
			dailyInternalDataHealthFileData.setCalories(dailyAvgData.getCalories().doubleValue());
			dailyInternalDataHealthFileData.setDistance(dailyAvgData.getDistance());
			dailyInternalDataHealthFileData.setDuration(dailyAvgData.getDuration());
			dailyInternalDataHealthFileData.setSteps(dailyAvgData.getSteps());
			dailyInternalDataHealthFileData.setHeartRate(dailyAvgData.getHeartRate().doubleValue());
			dailyInternalDataHealthFileData.setHeartRateVariability(dailyAvgData.getHeartRateVariability().doubleValue());
			dailyInternalDataHealthFileData.setRestingHeartRate(dailyAvgData.getRestingHeartRate().doubleValue());
			dailySummarisedHealthFileDataRepository.save(dailyInternalDataHealthFileData);
		}

		// Weekly Data
		LocalDateTime fromWeek = dateTime.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY)).withHour(0).withMinute(0)
				.withSecond(0).withNano(0);

		// Monthly Data
		LocalDateTime fromMonth = dateTime.with(TemporalAdjusters.firstDayOfMonth()).toLocalDate().atStartOfDay();

		return null;
	}

	private AvgSummarisationDTO calculateAvg(Double double2, Double double1, double d, Double compensation) {

		// Existing record, update using Kahan summation

		double newAvg = 0.0;
		long newCount = (long) d;

		if (double2 != null && double2 != 0) {
			double currentSum = double1 * d;
			double y = double2 - compensation;
			double t = currentSum + y;
			compensation = (t - currentSum) - y;
			newCount = (long) d + 1;
			newAvg = t / newCount;
		}
		AvgSummarisationDTO summarisation = AvgSummarisationDTO.builder().newValue(newAvg).count(newCount)
				.compensation(compensation).build();
		return summarisation;
	}

}
