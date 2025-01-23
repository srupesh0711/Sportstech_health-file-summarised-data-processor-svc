package com.sportstech.healthfile.summarised.service.impl;

import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Component;

import com.sportstech.config.model.Event;
import com.sportstech.config.util.AuthUtil;
import com.sportstech.healthfile.summarised.dto.AvgSummarisationDTO;
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.healthfile.summarised.repository.DailySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.HourlySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.MinutelySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.WeeklySummarisedHealthFileDataRepository;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;
import com.sportstech.model.healthfile.summarised.DailyInternalData;
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.HourlyInternalData;
import com.sportstech.model.healthfile.summarised.HourlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MetricsBase;
import com.sportstech.model.healthfile.summarised.MinutelyInternalData;
import com.sportstech.model.healthfile.summarised.MinutelySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MonthlyInternalData;
import com.sportstech.model.healthfile.summarised.MonthlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.WeeklyInternalData;
import com.sportstech.model.healthfile.summarised.WeeklySummarisedHealthFileData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class InternalDataProcessingStrategy extends AbstractSummarisedDataProcessingStrategy {

	private final ExecutorService executorService = Executors.newFixedThreadPool(5);

	@Override
	public boolean supports(SummarisedEventData eventData) {
		return "INTERNAL".equalsIgnoreCase(eventData.getSourceType());
	}

	@Override
	public SummarisedEventData processEvent(Event<SummarisedEventData> event) {
		SummarisedEventData eventData = event.getData();
		Long userId = eventData.getUserId() != null ? eventData.getUserId() : AuthUtil.getUserPrincipal().getUserId();
		log.info("internal data processing for userId : {}", userId);
		User user = User.builder().id(userId).build();
		LocalDateTime dateTime = resolveDateTime(eventData);
		log.info("dateTime : {}", String.valueOf(dateTime));

		Callable<Void> minutelyTask = () -> {
			processMinutelyData(userId, user, eventData, dateTime);
			return null;
		};

		List<Callable<Void>> tasks = Arrays.asList(minutelyTask);
		try {
			List<Future<Void>> results = executorService.invokeAll(tasks);
			for (Future<Void> result : results) {
				result.get();
			}
		} catch (Exception e) {
			log.error("Error during parallel task execution", e);
		}

		return eventData;
	}

	private void processMinutelyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromMinute = dateTime.truncatedTo(ChronoUnit.MINUTES).minusMinutes(dateTime.getMinute() % 5);
		log.info("processMinutelyData fromMinute: {}", fromMinute);
		log.info("calculating minutely : {}, {}", fromMinute);
		MinutelyInternalData minutelyInternalData = minutelyInternalDataRepository.findByUserIdAndDate(userId, fromMinute)
				.orElse(new MinutelyInternalData());
		updateInternalData(minutelyInternalData, user, eventData, fromMinute);
		minutelyInternalDataRepository.save(minutelyInternalData);

		SummarisedAvgData minutelyData = minutelySummarisedHealthFileDataRepository.findSummarised(userId, fromMinute);

		MinutelySummarisedHealthFileData minutelySummarised = saveMinutelySummarisedHealthFileData(userId, user,
				minutelyData, fromMinute);
		updateHourlySummarised(userId, user, minutelySummarised);
	}

	private void processHourlyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromHour = dateTime.truncatedTo(ChronoUnit.HOURS);
		LocalDateTime toHour = fromHour.plusHours(1);
		log.info("processHourlyData fromHour: {}, toHour:{}", fromHour, toHour);
		HourlyInternalData hourlyInternalData = hourlyInternalDataRepository.findByUserIdAndDate(userId, fromHour, toHour)
				.orElse(new HourlyInternalData());

		updateInternalData(hourlyInternalData, user, eventData, fromHour);

		hourlyInternalDataRepository.save(hourlyInternalData);

		SummarisedAvgData hourlyAvgData = hourlySummarisedHealthFileDataRepository.findAvg(userId, fromHour);
		updateSummarisedHealthFileDataGeneric(hourlySummarisedHealthFileDataRepository, userId, user, hourlyAvgData,
				fromHour);
	}

	private void processDailyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime startOfDay = dateTime.toLocalDate().atStartOfDay();
		log.info("processDailyData startOfDay: {}", startOfDay);
		DailyInternalData dailyInternalData = dailyInternalDataRepository.findByUserIdAndDate(userId, startOfDay)
				.orElse(new DailyInternalData());

		updateInternalData(dailyInternalData, user, eventData, startOfDay);

		dailyInternalDataRepository.save(dailyInternalData);

		SummarisedAvgData dailyAvgData = dailySummarisedHealthFileDataRepository.findAvg(userId, startOfDay);

		if (dailyAvgData != null) {
			updateSummarisedHealthFileDataGeneric(dailySummarisedHealthFileDataRepository, userId, user, dailyAvgData,
					startOfDay);
		}
	}

	private void processWeeklyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromWeek = dateTime.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY)).withHour(0).withMinute(0)
				.withSecond(0).withNano(0);
		log.info("processWeeklyData fromWeek: {}", fromWeek);

		WeeklyInternalData weeklyInternalData = weeklyInternalDataRepository.findByUserIdAndDate(userId, fromWeek)
				.orElse(new WeeklyInternalData());

		updateInternalData(weeklyInternalData, user, eventData, fromWeek);

		weeklyInternalDataRepository.save(weeklyInternalData);

		SummarisedAvgData weeklyAvgData = weeklySummarisedHealthFileDataRepository.findAvg(userId, fromWeek);
		updateSummarisedHealthFileDataGeneric(weeklySummarisedHealthFileDataRepository, userId, user, weeklyAvgData,
				fromWeek);

	}

	private void processMonthlyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromMonth = dateTime.with(TemporalAdjusters.firstDayOfMonth()).truncatedTo(ChronoUnit.DAYS);
		log.info("processMonthlyData fromMonth: {}", fromMonth);

		MonthlyInternalData monthlyInternalData = monthlyInternalDataRepository.findByUserIdAndDate(userId, fromMonth)
				.orElse(new MonthlyInternalData());

		updateInternalData(monthlyInternalData, user, eventData, fromMonth);

		monthlyInternalDataRepository.save(monthlyInternalData);

		SummarisedAvgData hourlyAvgData = monthlySummarisedHealthFileDataRepository.findAvg(userId, fromMonth);
		updateSummarisedHealthFileDataGeneric(monthlySummarisedHealthFileDataRepository, userId, user, hourlyAvgData,
				fromMonth);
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

	@SuppressWarnings("unchecked")
	private <T extends MetricsBase> void updateSummarisedHealthFileDataGeneric(JpaRepository<T, Long> repository,
			Long userId, User user, SummarisedAvgData avgData, LocalDateTime dateTime) {

		T summarisedData = null;

		if (repository instanceof MinutelySummarisedHealthFileDataRepository) {
			MinutelySummarisedHealthFileDataRepository minutelyRepo = (MinutelySummarisedHealthFileDataRepository) repository;
			summarisedData = (T) minutelyRepo.findByUserIdAndDate(userId, dateTime)
					.orElse(new MinutelySummarisedHealthFileData());
		} else if (repository instanceof HourlySummarisedHealthFileDataRepository) {
			HourlySummarisedHealthFileDataRepository hourlyRepo = (HourlySummarisedHealthFileDataRepository) repository;
			summarisedData = (T) hourlyRepo.findByUserIdAndDate(userId, dateTime)
					.orElse(new HourlySummarisedHealthFileData());
		} else if (repository instanceof DailySummarisedHealthFileDataRepository) {
			DailySummarisedHealthFileDataRepository dailyRepo = (DailySummarisedHealthFileDataRepository) repository;
			summarisedData = (T) dailyRepo.findByUserIdAndDate(userId, dateTime).orElse(new DailySummarisedHealthFileData());
		} else if (repository instanceof WeeklySummarisedHealthFileDataRepository) {
			WeeklySummarisedHealthFileDataRepository weeklyRepo = (WeeklySummarisedHealthFileDataRepository) repository;
			summarisedData = (T) weeklyRepo.findByUserIdAndDate(userId, dateTime)
					.orElse(new WeeklySummarisedHealthFileData());
		} else if (repository instanceof MonthlySummarisedHealthFileDataRepository) {
			MonthlySummarisedHealthFileDataRepository monthlyRepo = (MonthlySummarisedHealthFileDataRepository) repository;
			summarisedData = (T) monthlyRepo.findByUserIdAndDate(userId, dateTime)
					.orElse(new MonthlySummarisedHealthFileData());
		} else {
			throw new UnsupportedOperationException("Method not supported for this repository type.");
		}

		summarisedData.setUser(user);
		summarisedData.setLocalDateTime(dateTime);
		summarisedData.setDistance(avgData.getDistance());
		summarisedData.setDuration(avgData.getDuration());
		summarisedData.setCalories(avgData.getCalories());
		summarisedData.setSteps(avgData.getSteps());
		summarisedData.setHeartRate(avgData.getHeartRate());
		summarisedData.setHeartRateVariability(avgData.getHeartRateVariability());
		summarisedData.setRestingHeartRate(avgData.getRestingHeartRate());
		summarisedData = repository.save(summarisedData);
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
