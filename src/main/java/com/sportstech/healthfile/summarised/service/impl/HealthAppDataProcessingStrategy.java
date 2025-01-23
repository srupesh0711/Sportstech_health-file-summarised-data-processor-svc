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
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.healthfile.summarised.repository.DailySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.HourlySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.MinutelySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.WeeklySummarisedHealthFileDataRepository;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;
import com.sportstech.model.healthfile.summarised.DailyHealthAppData;
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.HourlyHealthAppData;
import com.sportstech.model.healthfile.summarised.HourlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MetricsBase;
import com.sportstech.model.healthfile.summarised.MinutelyHealthAppData;
import com.sportstech.model.healthfile.summarised.MinutelySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MonthlyHealthAppData;
import com.sportstech.model.healthfile.summarised.MonthlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.WeeklyHealthAppData;
import com.sportstech.model.healthfile.summarised.WeeklySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.sleep.DailyHealthAppSleepData;
import com.sportstech.model.healthfile.summarised.sleep.MonthlyHealthAppSleepData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class HealthAppDataProcessingStrategy extends AbstractSummarisedDataProcessingStrategy {

	private final ExecutorService executorService = Executors.newFixedThreadPool(5);

	@Override
	public boolean supports(SummarisedEventData eventData) {
		return "HEALTH_APP".equalsIgnoreCase(eventData.getSourceType());
	}

	@Override
	public SummarisedEventData processEvent(Event<SummarisedEventData> event) {
		SummarisedEventData eventData = event.getData();
		Long userId = AuthUtil.getUserPrincipal().getUserId();
		log.info("health app data processing for userId : {}", userId);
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

		MinutelyHealthAppData minutelyHealthAppData = minutelyHealthAppDataRepository
				.findByUserIdAndDate(userId, fromMinute).orElse(new MinutelyHealthAppData());

		updateHealthAppData(minutelyHealthAppData, user, eventData, fromMinute);

		minutelyHealthAppDataRepository.save(minutelyHealthAppData);

		SummarisedAvgData minutelyData = minutelySummarisedHealthFileDataRepository.findSummarised(userId, fromMinute);

		MinutelySummarisedHealthFileData minutelySummarised = saveMinutelySummarisedHealthFileData(userId, user,
				minutelyData, fromMinute);
		updateHourlySummarised(userId, user, minutelySummarised);
	}

	private void processHourlyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromHour = dateTime.truncatedTo(ChronoUnit.HOURS);
		LocalDateTime toHour = fromHour.plusHours(1);
		log.info("processHourlyData fromHour: {}, toHour:{}", fromHour, toHour);
		HourlyHealthAppData hourlyHealthAppData = hourlyHealthAppDataRepository.findByUserIdAndDate(userId, fromHour)
				.orElse(new HourlyHealthAppData());

		updateHealthAppData(hourlyHealthAppData, user, eventData, fromHour);

		hourlyHealthAppDataRepository.save(hourlyHealthAppData);

		SummarisedAvgData hourlyAvgData = hourlySummarisedHealthFileDataRepository.findAvg(userId, fromHour);
		updateSummarisedHealthFileDataGeneric(hourlySummarisedHealthFileDataRepository, userId, user, hourlyAvgData,
				fromHour);
	}

	private void processDailyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime startOfDay = dateTime.toLocalDate().atStartOfDay();
		log.info("processDailyData startOfDay: {}", startOfDay);
		DailyHealthAppData dailyHealthAppData = dailyHealthAppDataRepository.findByUserIdAndDate(userId, startOfDay)
				.orElse(new DailyHealthAppData());

		updateHealthAppData(dailyHealthAppData, user, eventData, startOfDay);

		dailyHealthAppData = dailyHealthAppDataRepository.save(dailyHealthAppData);

		saveSleepData(dailyHealthAppData.getId(), eventData, DailyHealthAppSleepData.class);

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

		WeeklyHealthAppData weeklyHealthAppData = weeklyHealthAppDataRepository.findByUserIdAndDate(userId, fromWeek)
				.orElse(new WeeklyHealthAppData());

		updateHealthAppData(weeklyHealthAppData, user, eventData, fromWeek);

		weeklyHealthAppDataRepository.save(weeklyHealthAppData);

		SummarisedAvgData weeklyAvgData = weeklySummarisedHealthFileDataRepository.findAvg(userId, fromWeek);
		updateSummarisedHealthFileDataGeneric(weeklySummarisedHealthFileDataRepository, userId, user, weeklyAvgData,
				fromWeek);

	}

	private void processMonthlyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromMonth = dateTime.with(TemporalAdjusters.firstDayOfMonth()).truncatedTo(ChronoUnit.DAYS);
		log.info("processMonthlyData fromMonth: {}", fromMonth);

		MonthlyHealthAppData monthlyHealthAppData = monthlyHealthAppDataRepository.findByUserIdAndDate(userId, fromMonth)
				.orElse(new MonthlyHealthAppData());

		updateHealthAppData(monthlyHealthAppData, user, eventData, fromMonth);

		monthlyHealthAppDataRepository.save(monthlyHealthAppData);

		saveSleepData(monthlyHealthAppData.getId(), eventData, MonthlyHealthAppSleepData.class);

		SummarisedAvgData hourlyAvgData = monthlySummarisedHealthFileDataRepository.findAvg(userId, fromMonth);
		updateSummarisedHealthFileDataGeneric(monthlySummarisedHealthFileDataRepository, userId, user, hourlyAvgData,
				fromMonth);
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
		repository.save(summarisedData);
	}

	private <T> T defaultValue(T value, T defaultValue) {
		return value != null ? value : defaultValue;
	}

}
