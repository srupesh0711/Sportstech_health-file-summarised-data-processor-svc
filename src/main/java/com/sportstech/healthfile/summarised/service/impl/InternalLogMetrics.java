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
import com.sportstech.healthfile.summarised.repository.DailySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.HourlySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.MinutelySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.WeeklySummarisedHealthFileDataRepository;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.HourlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MetricsBase;
import com.sportstech.model.healthfile.summarised.MinutelySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MonthlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.WeeklySummarisedHealthFileData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class InternalLogMetrics extends AbstractSummarisedDataProcessingStrategy {

	private final ExecutorService executorService = Executors.newFixedThreadPool(5);

	@Override
	public boolean supports(SummarisedEventData eventData) {
		return "INTERNAL_LOG_METRICS".equalsIgnoreCase(eventData.getSourceType());
	}

	@Override
	public SummarisedEventData processEvent(Event<SummarisedEventData> event) {
		SummarisedEventData eventData = event.getData();
		Long userId = eventData.getUserId() != null ? eventData.getUserId() : AuthUtil.getUserPrincipal().getUserId();
		log.info("internal data processing for userId : {}", userId);
		User user = User.builder().id(userId).build();
		LocalDateTime dateTime = resolveDateTime(eventData);

		Callable<Void> minutelyTask = () -> {
			processMinutelyData(userId, user, eventData, dateTime);
			return null;
		};

		Callable<Void> hourlyTask = () -> {
			processHourlyData(userId, user, eventData, dateTime);
			return null;
		};

		Callable<Void> dailyTask = () -> {
			processDailyData(userId, user, eventData, dateTime);
			return null;
		};

		Callable<Void> weeklyMonthlyTask = () -> {
			processWeeklyData(userId, user, eventData, dateTime);
			return null;
		};

		Callable<Void> monthlyTask = () -> {
			processMonthlyData(userId, user, eventData, dateTime);
			return null;
		};

		List<Callable<Void>> tasks = Arrays.asList(minutelyTask, hourlyTask, dailyTask, weeklyMonthlyTask, monthlyTask);
		try {
			List<Future<Void>> results = executorService.invokeAll(tasks);
			for (Future<Void> result : results) {
				result.get();
			}
		} catch (Exception e) {
			log.error("Error during parallel task execution", e);
		}

		return null;
	}

	private void processMinutelyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromMinute = dateTime.truncatedTo(ChronoUnit.MINUTES).minusMinutes(dateTime.getMinute() % 5);
		updateSummarisedHealthFileDataGeneric(minutelySummarisedHealthFileDataRepository, userId, user, eventData,
				fromMinute);
	}

	private void processHourlyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromHour = dateTime.truncatedTo(ChronoUnit.HOURS);
		updateSummarisedHealthFileDataGeneric(hourlySummarisedHealthFileDataRepository, userId, user, eventData, fromHour);
	}

	private void processDailyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime startOfDay = dateTime.toLocalDate().atStartOfDay();
		updateSummarisedHealthFileDataGeneric(dailySummarisedHealthFileDataRepository, userId, user, eventData, startOfDay);
	}

	private void processWeeklyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromWeek = dateTime.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY)).withHour(0).withMinute(0)
				.withSecond(0).withNano(0);
		updateSummarisedHealthFileDataGeneric(weeklySummarisedHealthFileDataRepository, userId, user, eventData, fromWeek);
	}

	private void processMonthlyData(Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {
		LocalDateTime fromMonth = dateTime.with(TemporalAdjusters.firstDayOfMonth()).truncatedTo(ChronoUnit.DAYS);
		updateSummarisedHealthFileDataGeneric(monthlySummarisedHealthFileDataRepository, userId, user, eventData,
				fromMonth);
	}

	@SuppressWarnings("unchecked")
	private <T extends MetricsBase> void updateSummarisedHealthFileDataGeneric(JpaRepository<T, Long> repository,
			Long userId, User user, SummarisedEventData eventData, LocalDateTime dateTime) {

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
		if ("BMI".equalsIgnoreCase(eventData.getSource())) {
			log.info("BMI : {}", eventData.getBMI());
			summarisedData.setBMI(eventData.getBMI());
		} else {
			log.info("WEIGHT : {}", eventData.getWeight());
			summarisedData.setWeight(eventData.getWeight());
		}
		repository.save(summarisedData);
	}

}
