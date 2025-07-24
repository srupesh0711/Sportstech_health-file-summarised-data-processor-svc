package com.sportstech.healthfile.summarised.service.impl;

import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.healthfile.summarised.repository.DailyHealthAppDataRepository;
import com.sportstech.healthfile.summarised.repository.DailyHealthAppSleepDataRepository;
import com.sportstech.healthfile.summarised.repository.DailyInternalDataRepository;
import com.sportstech.healthfile.summarised.repository.DailySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.DailySummarisedHealthFileSleepDataRepository;
import com.sportstech.healthfile.summarised.repository.DailyWearablesDataRepository;
import com.sportstech.healthfile.summarised.repository.DailyWearablesSleepDataRepository;
import com.sportstech.healthfile.summarised.repository.HourlyHealthAppDataRepository;
import com.sportstech.healthfile.summarised.repository.HourlyInternalDataRepository;
import com.sportstech.healthfile.summarised.repository.HourlySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.HourlyWearablesDataRepository;
import com.sportstech.healthfile.summarised.repository.MinutelyHealthAppDataRepository;
import com.sportstech.healthfile.summarised.repository.MinutelyInternalDataRepository;
import com.sportstech.healthfile.summarised.repository.MinutelySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.MinutelyWearablesDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlyHealthAppDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlyHealthAppSleepDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlyInternalDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlySummarisedHealthFileSleepDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlyWearablesDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlyWearablesSleepDataRepository;
import com.sportstech.healthfile.summarised.repository.WeeklyHealthAppDataRepository;
import com.sportstech.healthfile.summarised.repository.WeeklyInternalDataRepository;
import com.sportstech.healthfile.summarised.repository.WeeklySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.WeeklyWearablesDataRepository;
import com.sportstech.healthfile.summarised.service.DataCorrectionService;
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.HourlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MinutelySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MonthlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.WeeklySummarisedHealthFileData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class DataCorrectionServiceImpl implements DataCorrectionService {

	@Autowired
	private MinutelySummarisedHealthFileDataRepository minutelySummarisedHealthFileDataRepository;

	@Autowired
	private HourlySummarisedHealthFileDataRepository hourlySummarisedHealthFileDataRepository;

	@Autowired
	private DailySummarisedHealthFileDataRepository dailySummarisedHealthFileDataRepository;

	@Autowired
	private WeeklySummarisedHealthFileDataRepository weeklySummarisedHealthFileDataRepository;

	@Autowired
	private MonthlySummarisedHealthFileDataRepository monthlySummarisedHealthFileDataRepository;

	@Autowired
	private MinutelyInternalDataRepository minutelyInternalDataRepository;

	@Autowired
	private MinutelyHealthAppDataRepository minutelyHealthAppDataRepository;

	@Autowired
	private MinutelyWearablesDataRepository minutelyWearablesDataRepository;

	@Autowired
	private HourlyInternalDataRepository hourlyInternalDataRepository;

	@Autowired
	private HourlyHealthAppDataRepository hourlyHealthAppDataRepository;

	@Autowired
	private HourlyWearablesDataRepository hourlyWearablesDataRepository;

	@Autowired
	private DailyInternalDataRepository dailyInternalDataRepository;

	@Autowired
	private DailyHealthAppDataRepository dailyHealthAppDataRepository;

	@Autowired
	private DailyWearablesDataRepository dailyWearablesDataRepository;

	@Autowired
	private WeeklyInternalDataRepository weeklyInternalDataRepository;

	@Autowired
	private WeeklyHealthAppDataRepository weeklyHealthAppDataRepository;

	@Autowired
	private WeeklyWearablesDataRepository weeklyWearablesDataRepository;

	@Autowired
	private MonthlyInternalDataRepository monthlyInternalDataRepository;

	@Autowired
	private MonthlyHealthAppDataRepository monthlyHealthAppDataRepository;

	@Autowired
	private MonthlyWearablesDataRepository monthlyWearablesDataRepository;

	@Autowired
	private DailyHealthAppSleepDataRepository dailyHealthAppSleepDataRepository;

	@Autowired
	private DailyWearablesSleepDataRepository dailyWearablesSleepDataRepository;

	@Autowired
	private DailySummarisedHealthFileSleepDataRepository dailySummarisedHealthFileSleepDataRepository;

	@Autowired
	private MonthlyHealthAppSleepDataRepository monthlyHealthAppSleepDataRepository;

	@Autowired
	private MonthlyWearablesSleepDataRepository monthlyWearablesSleepDataRepository;

	@Autowired
	private MonthlySummarisedHealthFileSleepDataRepository monthlySummarisedHealthFileSleepDataRepository;

	@Override
	public void correctData(Long userId, String localDateTime) {
		log.info("userId : {}", userId);
		LocalDateTime dateTime = resolveDateTime(localDateTime);
		log.info("minutely time : {}", dateTime);
		User user = User.builder().id(userId).build();
		SummarisedAvgData minutelyData = minutelySummarisedHealthFileDataRepository.findSummarised(userId, dateTime);

		MinutelySummarisedHealthFileData minutelySummarised = saveMinutelySummarisedHealthFileData(userId, user,
				minutelyData, dateTime);
		if (minutelySummarised != null) {
			updateHourlySummarised(userId, user, minutelySummarised);
		}

	}

	private LocalDateTime resolveDateTime(String time) {
		String normalizedInput = time.trim().contains(" ") ? time : time + " 00:00:00";
		DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
		return LocalDateTime.parse(normalizedInput, formatter);
	}

	private MinutelySummarisedHealthFileData saveMinutelySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime) {
		MinutelySummarisedHealthFileData summarisedData = null;
		if (avgData != null) {
			summarisedData = minutelySummarisedHealthFileDataRepository.findByUserIdAndDate(userId, dateTime)
					.orElse(new MinutelySummarisedHealthFileData());
			summarisedData.setUser(user);
			summarisedData.setLocalDateTime(dateTime);
			summarisedData.setDistance(avgData.getDistance());
			summarisedData.setDuration(avgData.getDuration());
			summarisedData.setCalories(avgData.getCalories());
			summarisedData.setSteps(avgData.getSteps());
			summarisedData.setHeartRate(avgData.getHeartRate());
			summarisedData.setHeartRateVariability(avgData.getHeartRateVariability());
			summarisedData.setRestingHeartRate(avgData.getRestingHeartRate());
			return minutelySummarisedHealthFileDataRepository.save(summarisedData);
		}
		return summarisedData;
	}

	private void updateHourlySummarised(Long userId, User user, MinutelySummarisedHealthFileData minutelySummarised) {
		LocalDateTime fromHour = minutelySummarised.getLocalDateTime().truncatedTo(ChronoUnit.HOURS);
		log.info("calculating hourly : {}, {}", fromHour);
		SummarisedAvgData hourlyAvgData = minutelySummarisedHealthFileDataRepository
				.fetchMinutelyAggregates(minutelySummarised.getUser().getId(), fromHour);
		HourlySummarisedHealthFileData hourlydData = saveHourlySummarisedHealthFileData(userId, user, hourlyAvgData,
				fromHour);
		if (hourlydData != null) {
			updateDailySummarised(userId, user, hourlydData);
		}
	}

	private HourlySummarisedHealthFileData saveHourlySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime) {
		HourlySummarisedHealthFileData summarisedData = null;
		if (avgData != null) {
			summarisedData = hourlySummarisedHealthFileDataRepository.findByUserIdAndDate(userId, dateTime)
					.orElse(new HourlySummarisedHealthFileData());
			summarisedData.setUser(user);
			summarisedData.setLocalDateTime(dateTime);
			summarisedData.setDistance(avgData.getDistance());
			summarisedData.setDuration(avgData.getDuration());
			summarisedData.setCalories(avgData.getCalories());
			summarisedData.setSteps(avgData.getSteps());
			summarisedData.setHeartRate(avgData.getHeartRate());
			summarisedData.setHeartRateVariability(avgData.getHeartRateVariability());
			summarisedData.setRestingHeartRate(avgData.getRestingHeartRate());
			return hourlySummarisedHealthFileDataRepository.save(summarisedData);
		}
		return summarisedData;
	}

	private void updateDailySummarised(Long userId, User user, HourlySummarisedHealthFileData hourlySummarised) {
		LocalDateTime startOfDay = hourlySummarised.getLocalDateTime().toLocalDate().atStartOfDay();
		log.info("calculating daily : {}, {}", startOfDay);
		SummarisedAvgData hourlyAvgData = hourlySummarisedHealthFileDataRepository
				.fetchHourlyAggregates(hourlySummarised.getUser().getId(), startOfDay);
		DailySummarisedHealthFileData dailydData = saveDailySummarisedHealthFileData(userId, user, hourlyAvgData,
				startOfDay);
		if (dailydData != null) {
			updateWeeklySummarised(userId, user, dailydData);
			updateMonthlySummarised(userId, user, dailydData);
		}
	}

	private DailySummarisedHealthFileData saveDailySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime) {
		DailySummarisedHealthFileData summarisedData = null;
		if (avgData != null) {
			summarisedData = dailySummarisedHealthFileDataRepository.findByUserIdAndDate(userId, dateTime)
					.orElse(new DailySummarisedHealthFileData());
			log.info("saving daily : duration {}, {}", avgData.getDuration(), summarisedData.getDuration());
			summarisedData.setUser(user);
			summarisedData.setLocalDateTime(dateTime);
			summarisedData.setDistance(avgData.getDistance());
			summarisedData.setDuration(avgData.getDuration());
			summarisedData.setCalories(avgData.getCalories());
			summarisedData.setSteps(avgData.getSteps());
			summarisedData.setHeartRate(avgData.getHeartRate());
			summarisedData.setHeartRateVariability(avgData.getHeartRateVariability());
			summarisedData.setRestingHeartRate(avgData.getRestingHeartRate());
			log.info("saving daily before : duration {}, {}", summarisedData.getDuration());
			return dailySummarisedHealthFileDataRepository.save(summarisedData);
		}
		return summarisedData;
	}

	private void updateWeeklySummarised(Long userId, User user, DailySummarisedHealthFileData dailySummarised) {
		LocalDateTime fromWeek = dailySummarised.getLocalDateTime().with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY))
				.withHour(0).withMinute(0).withSecond(0).withNano(0);
		LocalDateTime endWeek = dailySummarised.getLocalDateTime().with(TemporalAdjusters.next(DayOfWeek.MONDAY))
				.withHour(0).withMinute(0).withSecond(0).withNano(0);
		log.info("calculating weekly : {}, {}", fromWeek, endWeek);
		SummarisedAvgData dailyAvgData = dailySummarisedHealthFileDataRepository.fetchWeeklyAggregates(userId, fromWeek,
				endWeek);
		WeeklySummarisedHealthFileData weeklyData = saveWeeklySummarisedHealthFileData(userId, user, dailyAvgData,
				fromWeek);
	}

	private WeeklySummarisedHealthFileData saveWeeklySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime) {
		WeeklySummarisedHealthFileData summarisedData = null;
		if (avgData != null) {
			summarisedData = weeklySummarisedHealthFileDataRepository.findByUserIdAndDate(userId, dateTime)
					.orElse(new WeeklySummarisedHealthFileData());
			summarisedData.setUser(user);
			summarisedData.setLocalDateTime(dateTime);
			summarisedData.setDistance(avgData.getDistance());
			summarisedData.setDuration(avgData.getDuration());
			summarisedData.setCalories(avgData.getCalories());
			summarisedData.setSteps(avgData.getSteps());
			summarisedData.setHeartRate(avgData.getHeartRate());
			summarisedData.setHeartRateVariability(avgData.getHeartRateVariability());
			summarisedData.setRestingHeartRate(avgData.getRestingHeartRate());
			return weeklySummarisedHealthFileDataRepository.save(summarisedData);
		}
		return summarisedData;
	}

	private void updateMonthlySummarised(Long userId, User user, DailySummarisedHealthFileData dailySummarised) {
		LocalDateTime fromMonth = dailySummarised.getLocalDateTime().with(TemporalAdjusters.firstDayOfMonth())
				.truncatedTo(ChronoUnit.DAYS);
		LocalDateTime endMonth = dailySummarised.getLocalDateTime().with(TemporalAdjusters.firstDayOfNextMonth())
				.truncatedTo(ChronoUnit.DAYS);
		log.info("calculating monthly : {}, {}", fromMonth, endMonth);
		SummarisedAvgData dailyAvgData = dailySummarisedHealthFileDataRepository.fetchMonthlyAggregates(userId, fromMonth,
				endMonth);
		MonthlySummarisedHealthFileData monthlyData = saveMonthlySummarisedHealthFileData(userId, user, dailyAvgData,
				fromMonth);
	}

	private MonthlySummarisedHealthFileData saveMonthlySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime) {
		MonthlySummarisedHealthFileData summarisedData = null;
		if (avgData != null) {
			summarisedData = monthlySummarisedHealthFileDataRepository.findByUserIdAndDate(userId, dateTime)
					.orElse(new MonthlySummarisedHealthFileData());
			summarisedData.setUser(user);
			summarisedData.setLocalDateTime(dateTime);
			summarisedData.setDistance(avgData.getDistance());
			summarisedData.setDuration(avgData.getDuration());
			summarisedData.setCalories(avgData.getCalories());
			summarisedData.setSteps(avgData.getSteps());
			summarisedData.setHeartRate(avgData.getHeartRate());
			summarisedData.setHeartRateVariability(avgData.getHeartRateVariability());
			summarisedData.setRestingHeartRate(avgData.getRestingHeartRate());
			return monthlySummarisedHealthFileDataRepository.save(summarisedData);
		}
		return summarisedData;
	}

}
