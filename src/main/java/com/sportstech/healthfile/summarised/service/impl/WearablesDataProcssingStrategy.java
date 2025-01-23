package com.sportstech.healthfile.summarised.service.impl;

import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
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
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.DailyWearablesData;
import com.sportstech.model.healthfile.summarised.HourlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.HourlyWearablesData;
import com.sportstech.model.healthfile.summarised.MetricsBase;
import com.sportstech.model.healthfile.summarised.MinutelySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MinutelyWearablesData;
import com.sportstech.model.healthfile.summarised.MonthlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MonthlyWearablesData;
import com.sportstech.model.healthfile.summarised.WeeklySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.WeeklyWearablesData;
import com.sportstech.model.healthfile.summarised.sleep.DailyWearablesSleepData;
import com.sportstech.model.healthfile.summarised.sleep.MonthlyWearablesSleepData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class WearablesDataProcssingStrategy extends AbstractSummarisedDataProcessingStrategy {

	private final ExecutorService executorService = Executors.newFixedThreadPool(5);

	@Override
	public boolean supports(SummarisedEventData eventData) {
		return "WEARABLES".equalsIgnoreCase(eventData.getSourceType());
	}

	@Override
	public SummarisedEventData processEvent(Event<SummarisedEventData> event) {
		SummarisedEventData eventData = event.getData();
		Long userId = Objects.nonNull(eventData.getUserId()) ? eventData.getUserId()
				: AuthUtil.getUserPrincipal().getUserId();
		log.info("wearables data processing for userId : {}", eventData.getUserId());
		User user = User.builder().id(userId).build();
		LocalDateTime dateTime = resolveDateTime(eventData);
		log.info("dateTime : {}", String.valueOf(dateTime));

		// NOTE: since garmin daily webhook data does not support specific timestamps of
		// the day, minutely and hourly are not possible
		boolean incomingDataIsFromGarmin = "GARMIN".equals(eventData.getSource());

		Callable<Void> minutelyTask = () -> {
			if (!incomingDataIsFromGarmin) {
				processMinutelyData(userId, user, eventData, dateTime);
			}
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

		MinutelyWearablesData minutelyWearablesData = minutelyWearablesDataRepository
				.findByUserIdAndDate(userId, fromMinute).orElse(new MinutelyWearablesData());
		updateInternalData(minutelyWearablesData, user, eventData, fromMinute);
		minutelyWearablesDataRepository.save(minutelyWearablesData);

		SummarisedAvgData minutelyData = minutelySummarisedHealthFileDataRepository.findSummarised(userId, fromMinute);

		MinutelySummarisedHealthFileData minutelySummarised = saveMinutelySummarisedHealthFileData(userId, user,
				minutelyData, fromMinute);
		updateHourlySummarised(userId, user, minutelySummarised);
	}

	private void processHourlyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromHour = dateTime.truncatedTo(ChronoUnit.HOURS);
		LocalDateTime toHour = fromHour.plusHours(1);
		log.info("processHourlyData fromHour: {}, toHour:{}", fromHour, toHour);

		HourlyWearablesData hourlyWearablesData = hourlyWearablesDataRepository.findByUserIdAndDate(userId, fromHour)
				.orElse(new HourlyWearablesData());

		updateInternalData(hourlyWearablesData, user, eventData, fromHour);

		hourlyWearablesDataRepository.save(hourlyWearablesData);

		SummarisedAvgData hourlyAvgData = hourlySummarisedHealthFileDataRepository.findAvg(userId, fromHour);
		if (Objects.nonNull(hourlyAvgData)) {
			updateSummarisedHealthFileDataGeneric(hourlySummarisedHealthFileDataRepository, userId, user, hourlyAvgData,
					fromHour);
		}

	}

	private void processDailyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime startOfDay = dateTime.toLocalDate().atStartOfDay();
		log.info("processDailyData startOfDay: {}", startOfDay);

		DailyWearablesData dailyWearablesData = dailyWearablesDataRepository.findByUserIdAndDate(userId, startOfDay)
				.orElse(new DailyWearablesData());

		updateInternalData(dailyWearablesData, user, eventData, startOfDay);

		dailyWearablesDataRepository.save(dailyWearablesData);

		saveSleepData(dailyWearablesData.getId(), eventData, DailyWearablesSleepData.class);

		SummarisedAvgData dailyAvgData = dailySummarisedHealthFileDataRepository.findAvg(userId, startOfDay);
		if (Objects.nonNull(dailyAvgData)) {
			updateSummarisedHealthFileDataGeneric(dailySummarisedHealthFileDataRepository, userId, user, dailyAvgData,
					startOfDay);
		}
	}

	private void processWeeklyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromWeek = dateTime.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY)).withHour(0).withMinute(0)
				.withSecond(0).withNano(0);
		log.info("processWeeklyData fromWeek: {}", fromWeek);

		WeeklyWearablesData weeklyWearablesData = weeklyWearablesDataRepository.findByUserIdAndDate(userId, fromWeek)
				.orElse(new WeeklyWearablesData());

		updateInternalData(weeklyWearablesData, user, eventData, fromWeek);

		weeklyWearablesDataRepository.save(weeklyWearablesData);

		SummarisedAvgData weeklyAvgData = weeklySummarisedHealthFileDataRepository.findAvg(userId, fromWeek);

		if (Objects.nonNull(weeklyAvgData)) {
			updateSummarisedHealthFileDataGeneric(weeklySummarisedHealthFileDataRepository, userId, user, weeklyAvgData,
					fromWeek);
		}

	}

	private void processMonthlyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromMonth = dateTime.with(TemporalAdjusters.firstDayOfMonth()).truncatedTo(ChronoUnit.DAYS);
		log.info("processMonthlyData fromMonth: {}", fromMonth);

		MonthlyWearablesData monthlyWearablesData = monthlyWearablesDataRepository.findByUserIdAndDate(userId, fromMonth)
				.orElse(new MonthlyWearablesData());

		updateInternalData(monthlyWearablesData, user, eventData, fromMonth);

		monthlyWearablesDataRepository.save(monthlyWearablesData);

		saveSleepData(monthlyWearablesData.getId(), eventData, MonthlyWearablesSleepData.class);

		SummarisedAvgData monthlyAvgData = monthlySummarisedHealthFileDataRepository.findAvg(userId, fromMonth);

		if (Objects.nonNull(monthlyAvgData)) {
			updateSummarisedHealthFileDataGeneric(monthlySummarisedHealthFileDataRepository, userId, user, monthlyAvgData,
					fromMonth);
		}
	}

	private <T extends MetricsBase> T updateInternalData(T internalData, User user, SummarisedEventData eventData,
			LocalDateTime dateTime) {
		if (Objects.nonNull(internalData)) {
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
			internalData.setDuration(defaultValue(internalData.getDuration(), 0).longValue()
					+ defaultValue(eventData.getDuration(), 0).longValue());
			internalData.setCalories((double) defaultValue(internalData.getCalories(), 0).longValue()
					+ defaultValue(eventData.getCalories(), 0).longValue());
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
		return internalData;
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
		summarisedData.setDistance(Objects.nonNull(avgData) ? avgData.getDistance() : 0);
		summarisedData.setDuration(Objects.nonNull(avgData) ? avgData.getDuration() : 0);
		summarisedData.setCalories(avgData.getCalories().doubleValue());
		summarisedData.setSteps(avgData.getSteps());
		summarisedData.setHeartRate(avgData.getHeartRate().doubleValue());
		summarisedData.setHeartRateVariability(avgData.getHeartRateVariability().doubleValue());
		summarisedData.setRestingHeartRate(avgData.getRestingHeartRate().doubleValue());
		repository.save(summarisedData);
	}

	private <T> T defaultValue(T value, T defaultValue) {
		return value != null ? value : defaultValue;
	}

	private AvgSummarisationDTO calculateAvg(Double double2, Double double1, Long countValue, Double compensation) {
		if (double2 == null || double2 == 0) {
			return new AvgSummarisationDTO(countValue, double1, compensation);
		}

		double currentSum = double1 * countValue;
		double y = double2 - compensation;
		double t = currentSum + y;
		compensation = (t - currentSum) - y;

		long newCount = countValue + 1;
		double newAvg = t / newCount;

		return AvgSummarisationDTO.builder().newValue(newAvg).count(newCount).compensation(compensation).build();
	}

}
