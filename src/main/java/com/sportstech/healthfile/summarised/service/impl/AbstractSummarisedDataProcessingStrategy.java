package com.sportstech.healthfile.summarised.service.impl;

import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;

import com.sportstech.config.util.AuthUtil;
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
import com.sportstech.healthfile.summarised.service.SummarisedDataProcessingStrategy;
import com.sportstech.model.healthfile.dto.LocalTimeResponseDTO;
import com.sportstech.model.healthfile.dto.SleepDataDTO;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;
import com.sportstech.model.healthfile.summarised.DailyHealthAppData;
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.DailyWearablesData;
import com.sportstech.model.healthfile.summarised.HourlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MinutelySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MonthlyHealthAppData;
import com.sportstech.model.healthfile.summarised.MonthlySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MonthlyWearablesData;
import com.sportstech.model.healthfile.summarised.WeeklySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.sleep.DailyHealthAppSleepData;
import com.sportstech.model.healthfile.summarised.sleep.DailySummarisedHealthFileSleepData;
import com.sportstech.model.healthfile.summarised.sleep.DailyWearablesSleepData;
import com.sportstech.model.healthfile.summarised.sleep.MonthlyHealthAppSleepData;
import com.sportstech.model.healthfile.summarised.sleep.MonthlySummarisedHealthFileSleepData;
import com.sportstech.model.healthfile.summarised.sleep.MonthlyWearablesSleepData;
import com.sportstech.model.user.User;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public abstract class AbstractSummarisedDataProcessingStrategy implements SummarisedDataProcessingStrategy {

	@Autowired
	protected MinutelySummarisedHealthFileDataRepository minutelySummarisedHealthFileDataRepository;

	@Autowired
	protected HourlySummarisedHealthFileDataRepository hourlySummarisedHealthFileDataRepository;

	@Autowired
	protected DailySummarisedHealthFileDataRepository dailySummarisedHealthFileDataRepository;

	@Autowired
	protected WeeklySummarisedHealthFileDataRepository weeklySummarisedHealthFileDataRepository;

	@Autowired
	protected MonthlySummarisedHealthFileDataRepository monthlySummarisedHealthFileDataRepository;

	@Autowired
	protected MinutelyInternalDataRepository minutelyInternalDataRepository;

	@Autowired
	protected MinutelyHealthAppDataRepository minutelyHealthAppDataRepository;

	@Autowired
	protected MinutelyWearablesDataRepository minutelyWearablesDataRepository;

	@Autowired
	protected HourlyInternalDataRepository hourlyInternalDataRepository;

	@Autowired
	protected HourlyHealthAppDataRepository hourlyHealthAppDataRepository;

	@Autowired
	protected HourlyWearablesDataRepository hourlyWearablesDataRepository;

	@Autowired
	protected DailyInternalDataRepository dailyInternalDataRepository;

	@Autowired
	protected DailyHealthAppDataRepository dailyHealthAppDataRepository;

	@Autowired
	protected DailyWearablesDataRepository dailyWearablesDataRepository;

	@Autowired
	protected WeeklyInternalDataRepository weeklyInternalDataRepository;

	@Autowired
	protected WeeklyHealthAppDataRepository weeklyHealthAppDataRepository;

	@Autowired
	protected WeeklyWearablesDataRepository weeklyWearablesDataRepository;

	@Autowired
	protected MonthlyInternalDataRepository monthlyInternalDataRepository;

	@Autowired
	protected MonthlyHealthAppDataRepository monthlyHealthAppDataRepository;

	@Autowired
	protected MonthlyWearablesDataRepository monthlyWearablesDataRepository;

	@Autowired
	protected DailyHealthAppSleepDataRepository dailyHealthAppSleepDataRepository;

	@Autowired
	protected DailyWearablesSleepDataRepository dailyWearablesSleepDataRepository;

	@Autowired
	protected DailySummarisedHealthFileSleepDataRepository dailySummarisedHealthFileSleepDataRepository;

	@Autowired
	protected MonthlyHealthAppSleepDataRepository monthlyHealthAppSleepDataRepository;

	@Autowired
	protected MonthlyWearablesSleepDataRepository monthlyWearablesSleepDataRepository;

	@Autowired
	protected MonthlySummarisedHealthFileSleepDataRepository monthlySummarisedHealthFileSleepDataRepository;

	private static final ExecutorService logExecutor = Executors.newSingleThreadExecutor();

	public void asyncLog(String message, Object... args) {
		logExecutor.execute(() -> log.info(message, args));
	}

	@PreDestroy
	public void shutdownLogger() {
		log.info("Shutting down log executor...");
		logExecutor.shutdown();
	}

	public LocalTimeResponseDTO getLocalTime(Long epochSec, String timeZone) {
		asyncLog("MetricsUtil :: epochSec : {}, timeZone : {}", epochSec, timeZone);
		Instant instant = Instant.ofEpochSecond(epochSec);
		ZoneId zoneId = ZoneId.of(timeZone);
		ZonedDateTime zonedLocalTime = instant.atZone(zoneId);
		Instant zonedInstant = zonedLocalTime.toInstant();
		Date date = Date.from(zonedInstant);
		DateTimeFormatter formatter = DateTimeFormatter.ofPattern("dd-MM-yyyy HH:mm:ss z");
		String localtime = zonedLocalTime.format(formatter);
		asyncLog("MetricsUtil ::zonedlocaltime {} formatted localtime : {}", zonedLocalTime.toLocalDateTime(), localtime);
		LocalTimeResponseDTO response = LocalTimeResponseDTO.builder().date(date).formattedTime(localtime)
				.localDateTime(zonedLocalTime.toLocalDateTime()).build();
		return response;
	}

	public <T> void saveSleepData(Long mainEntityId, SummarisedEventData eventData, Class<T> type) {
		if (type.equals(DailyHealthAppSleepData.class)) {
			saveDailyHealthAppSleepData(mainEntityId, eventData, type);
		} else if (type.equals(DailyWearablesSleepData.class)) {
			saveDailyWearablesSleepData(mainEntityId, eventData, type);
		} else if (type.equals(DailySummarisedHealthFileSleepData.class)) {
			saveDailySummarisedHealthFileSleepData(mainEntityId, eventData, type);
		} else if (type.equals(MonthlyHealthAppSleepData.class)) {
			saveMonthlyHealthAppSleepData(mainEntityId, eventData, type);
		} else if (type.equals(MonthlyWearablesSleepData.class)) {
			saveMonthlyWearablesSleepData(mainEntityId, eventData, type);
		} else if (type.equals(MonthlySummarisedHealthFileSleepData.class)) {
			saveMonthlySummarisedHealthFileSleepData(mainEntityId, eventData, type);
		}
	}

	private <T> void saveDailyHealthAppSleepData(Long mainEntityId, SummarisedEventData eventData, Class<T> type) {
		List<DailyHealthAppSleepData> existingSleepData = new ArrayList<>();
		List<DailyHealthAppSleepData> sleepDataList = eventData.getSleepData().stream().map(s -> {
			LocalDateTime startTime = LocalDateTime.parse(s.getStartTime(),
					DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
			LocalDateTime endTime = LocalDateTime.parse(s.getEndTime(), DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));

			DailyHealthAppSleepData data = DailyHealthAppSleepData.builder()
					.dailyHealthAppData(DailyHealthAppData.builder().id(mainEntityId).build()).startTime(startTime)
					.endTime(endTime).build();

			Optional<DailyHealthAppSleepData> sleepDataOpt = dailyHealthAppSleepDataRepository
					.getDailyHealthAppSleepDataByTime(mainEntityId, startTime, endTime);
			if (sleepDataOpt.isPresent()) {
				existingSleepData.add(data);
			}

			return data;
		}).filter(Objects::nonNull).collect(Collectors.toList());

		sleepDataList.removeIf(existingSleepData::contains);

		dailyHealthAppSleepDataRepository.saveAll(sleepDataList);
	}

	private <T> void saveDailyWearablesSleepData(Long mainEntityId, SummarisedEventData eventData, Class<T> type) {
		List<DailyWearablesSleepData> existingSleepData = new ArrayList<>();
		List<DailyWearablesSleepData> sleepDataList = eventData.getSleepData().stream().map(s -> {
			asyncLog("SLEEP DATA START TIME: {}", s.getStartTime());
			LocalDateTime startTime = LocalDateTime.parse(s.getStartTime(),
					DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
			LocalDateTime endTime = LocalDateTime.parse(s.getEndTime(), DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));

			DailyWearablesSleepData data = DailyWearablesSleepData.builder()
					.dailyWearablesData(DailyWearablesData.builder().id(mainEntityId).build()).startTime(startTime)
					.endTime(endTime).build();

			Optional<DailyWearablesSleepData> sleepDataOpt = dailyWearablesSleepDataRepository
					.getDailyWearablesSleepDataByTime(mainEntityId, startTime, endTime);
			if (sleepDataOpt.isPresent()) {
				existingSleepData.add(data);
			}

			return data;
		}).collect(Collectors.toList());

		sleepDataList.removeIf(existingSleepData::contains);

		dailyWearablesSleepDataRepository.saveAll(sleepDataList);
	}

	private <T> void saveDailySummarisedHealthFileSleepData(Long mainEntityId, SummarisedEventData eventData,
			Class<T> type) {
		DailySummarisedHealthFileData summarisedHealthFileData = dailySummarisedHealthFileDataRepository
				.findById(mainEntityId).get();

		LocalDateTime dateTime = eventData.getSleepData().stream()
				.map(sd -> LocalDateTime.parse(sd.getStartTime(), DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")))
				.findFirst().get();
		LocalDateTime startOfDay = dateTime.toLocalDate().atStartOfDay();
		Optional<DailyHealthAppData> dailyHealthAppDataOpt = dailyHealthAppDataRepository
				.findByUserIdAndDate(summarisedHealthFileData.getUser().getId(), startOfDay);

		if (dailyHealthAppDataOpt.isPresent()) {
			Long dailyHealthAppDataId = dailyHealthAppDataOpt.get().getId();
			Optional<DailyHealthAppSleepData> healthAppSleepDataOpt = dailyHealthAppSleepDataRepository
					.getDailyHealthAppSleepDataByDailyHealthAppDataId(dailyHealthAppDataId);
			if (healthAppSleepDataOpt.isPresent()) {
				DailyHealthAppSleepData healthAppSleepData = healthAppSleepDataOpt.get();
				summarisedHealthFileData.setAvgSleepStartTime((double) ((healthAppSleepData.getStartTime().getHour() * 60)
						+ healthAppSleepData.getStartTime().getMinute()));
				summarisedHealthFileData.setAvgSleepEndTime(
						(double) ((healthAppSleepData.getEndTime().getHour() * 60) + healthAppSleepData.getEndTime().getMinute()));
				dailySummarisedHealthFileDataRepository.save(summarisedHealthFileData);
			}
		} else {
			Optional<DailyWearablesData> dailyWearableDataOpt = dailyWearablesDataRepository
					.findByUserIdAndDate(summarisedHealthFileData.getUser().getId(), startOfDay);

			if (dailyWearableDataOpt.isPresent()) {
				Long dailyWearableDataId = dailyWearableDataOpt.get().getId();
				Optional<DailyWearablesSleepData> wearableSleepDataOpt = dailyWearablesSleepDataRepository
						.getByDailyWearablesDataId(dailyWearableDataId);
				if (wearableSleepDataOpt.isPresent()) {
					DailyWearablesSleepData wearableSleepData = wearableSleepDataOpt.get();
					summarisedHealthFileData.setAvgSleepStartTime((double) ((wearableSleepData.getStartTime().getHour() * 60)
							+ wearableSleepData.getStartTime().getMinute()));
					summarisedHealthFileData.setAvgSleepEndTime(
							(double) ((wearableSleepData.getEndTime().getHour() * 60) + wearableSleepData.getEndTime().getMinute()));
					dailySummarisedHealthFileDataRepository.save(summarisedHealthFileData);
				}
			}
		}

		dailySummarisedHealthFileSleepDataRepository.saveAll(null);
	}

	private <T> void saveMonthlyHealthAppSleepData(Long mainEntityId, SummarisedEventData eventData, Class<T> type) {
		Optional<MonthlyHealthAppSleepData> sleepDataOpt = monthlyHealthAppSleepDataRepository
				.getByMonthlyHealthAppDataId(mainEntityId);

		int incomingDataCount = 0;
		int totalStartTimeInMinutes = 0;
		int totalEndTimeInMinutes = 0;

		for (SleepDataDTO sd : eventData.getSleepData()) {
			incomingDataCount += 1;
			totalStartTimeInMinutes += (LocalDateTime.parse(sd.getStartTime()).getHour() * 60)
					+ LocalDateTime.parse(sd.getStartTime()).getMinute();
			totalEndTimeInMinutes += (LocalDateTime.parse(sd.getEndTime()).getHour() * 60)
					+ LocalDateTime.parse(sd.getEndTime()).getMinute();
		}

		if (sleepDataOpt.isPresent()) {
			MonthlyHealthAppSleepData sleepData = sleepDataOpt.get();
			int newTotalIncomingDataCount = sleepData.getIncomingSleepDataCount() + incomingDataCount;

			int newTotalStartTimeInMinutes = sleepData.getTotalStartTimeInMinutes() + totalStartTimeInMinutes;
			int newTotalEndTimeInMinutes = sleepData.getTotalEndTimeInMinutes() + totalEndTimeInMinutes;

			double newAvgStartTimeInMinutes = newTotalIncomingDataCount != 0
					? newTotalStartTimeInMinutes / newTotalIncomingDataCount
					: 0;
			double newAvgEndTimeInMinutes = newTotalIncomingDataCount != 0
					? newTotalEndTimeInMinutes / newTotalIncomingDataCount
					: 0;

			sleepData.setIncomingSleepDataCount(newTotalIncomingDataCount);
			sleepData.setTotalStartTimeInMinutes(newTotalStartTimeInMinutes);
			sleepData.setTotalEndTimeInMinutes(newTotalEndTimeInMinutes);
			sleepData.setAvgStartTimeInMinutes(newAvgStartTimeInMinutes);
			sleepData.setAvgEndTimeInMinutes(newAvgEndTimeInMinutes);
			sleepData.setStartTime(null);
			sleepData.setEndTime(null);
			monthlyHealthAppSleepDataRepository.save(sleepData);
		} else {
			double avgStartTimeInMinutes = incomingDataCount != 0 ? totalStartTimeInMinutes / incomingDataCount : 0;
			double avgEndTimeInMinutes = incomingDataCount != 0 ? totalEndTimeInMinutes / incomingDataCount : 0;
			MonthlyHealthAppSleepData newSleepData = MonthlyHealthAppSleepData.builder()
					.monthlyHealthAppData(MonthlyHealthAppData.builder().id(mainEntityId).build()).startTime(null).endTime(null)
					.incomingSleepDataCount(incomingDataCount).totalStartTimeInMinutes(totalStartTimeInMinutes)
					.totalEndTimeInMinutes(totalEndTimeInMinutes).avgStartTimeInMinutes(avgStartTimeInMinutes)
					.avgEndTimeInMinutes(avgEndTimeInMinutes).build();
			monthlyHealthAppSleepDataRepository.save(newSleepData);
		}
	}

	private <T> void saveMonthlyWearablesSleepData(Long mainEntityId, SummarisedEventData eventData, Class<T> type) {
		Optional<MonthlyWearablesSleepData> sleepDataOpt = monthlyWearablesSleepDataRepository
				.getByMonthlyWearableDataId(mainEntityId);

		int incomingDataCount = 0;
		int totalStartTimeInMinutes = 0;
		int totalEndTimeInMinutes = 0;

		for (SleepDataDTO sd : eventData.getSleepData()) {
			incomingDataCount += 1;
			totalStartTimeInMinutes += (LocalDateTime
					.parse(sd.getStartTime(), DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")).getHour() * 60)
					+ LocalDateTime.parse(sd.getStartTime(), DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")).getMinute();
			totalEndTimeInMinutes += (LocalDateTime.parse(sd.getEndTime(), DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
					.getHour() * 60)
					+ LocalDateTime.parse(sd.getEndTime(), DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")).getMinute();
		}

		if (sleepDataOpt.isPresent()) {
			MonthlyWearablesSleepData sleepData = sleepDataOpt.get();
			int newTotalIncomingDataCount = sleepData.getIncomingSleepDataCount() + incomingDataCount;

			int newTotalStartTimeInMinutes = sleepData.getTotalStartTimeInMinutes() + totalStartTimeInMinutes;
			int newTotalEndTimeInMinutes = sleepData.getTotalEndTimeInMinutes() + totalEndTimeInMinutes;

			double newAvgStartTimeInMinutes = newTotalIncomingDataCount != 0
					? newTotalStartTimeInMinutes / newTotalIncomingDataCount
					: 0;
			double newAvgEndTimeInMinutes = newTotalIncomingDataCount != 0
					? newTotalEndTimeInMinutes / newTotalIncomingDataCount
					: 0;

			sleepData.setIncomingSleepDataCount(newTotalIncomingDataCount);
			sleepData.setTotalStartTimeInMinutes(newTotalStartTimeInMinutes);
			sleepData.setTotalEndTimeInMinutes(newTotalEndTimeInMinutes);
			sleepData.setAvgStartTimeInMinutes(newAvgStartTimeInMinutes);
			sleepData.setAvgEndTimeInMinutes(newAvgEndTimeInMinutes);
			sleepData.setStartTime(null);
			sleepData.setEndTime(null);
			monthlyWearablesSleepDataRepository.save(sleepData);
		} else {
			double avgStartTimeInMinutes = incomingDataCount != 0 ? totalStartTimeInMinutes / incomingDataCount : 0;
			double avgEndTimeInMinutes = incomingDataCount != 0 ? totalEndTimeInMinutes / incomingDataCount : 0;
			MonthlyWearablesSleepData newSleepData = MonthlyWearablesSleepData.builder()
					.monthlyWearablesData(MonthlyWearablesData.builder().id(mainEntityId).build()).startTime(null).endTime(null)
					.incomingSleepDataCount(incomingDataCount).totalStartTimeInMinutes(totalStartTimeInMinutes)
					.totalEndTimeInMinutes(totalEndTimeInMinutes).avgStartTimeInMinutes(avgStartTimeInMinutes)
					.avgEndTimeInMinutes(avgEndTimeInMinutes).build();
			monthlyWearablesSleepDataRepository.save(newSleepData);
		}
	}

	private <T> void saveMonthlySummarisedHealthFileSleepData(Long mainEntityId, SummarisedEventData eventData,
			Class<T> type) {
		MonthlySummarisedHealthFileData summarisedHealthFileData = monthlySummarisedHealthFileDataRepository
				.findById(mainEntityId).get();

		LocalDateTime dateTime = eventData.getSleepData().stream().map(sd -> LocalDateTime.parse(sd.getStartTime()))
				.findFirst().get();
		LocalDateTime fromMonth = dateTime.with(TemporalAdjusters.firstDayOfMonth()).truncatedTo(ChronoUnit.DAYS);

		Optional<MonthlyHealthAppData> monthlyHealthAppDataOpt = monthlyHealthAppDataRepository
				.findByUserIdAndDate(summarisedHealthFileData.getUser().getId(), fromMonth);

		if (monthlyHealthAppDataOpt.isPresent()) {
			Long monthlyHealthAppDataId = monthlyHealthAppDataOpt.get().getId();
			Optional<MonthlyHealthAppSleepData> healthAppSleepDataOpt = monthlyHealthAppSleepDataRepository
					.getByMonthlyHealthAppDataId(monthlyHealthAppDataId);
			if (healthAppSleepDataOpt.isPresent()) {
				MonthlyHealthAppSleepData healthAppSleepData = healthAppSleepDataOpt.get();
				summarisedHealthFileData.setAvgSleepStartTime(healthAppSleepData.getAvgStartTimeInMinutes());
				summarisedHealthFileData.setAvgSleepEndTime(healthAppSleepData.getAvgEndTimeInMinutes());
				monthlySummarisedHealthFileDataRepository.save(summarisedHealthFileData);
			}
		} else {
			Optional<MonthlyWearablesData> monthlyWearableDataOpt = monthlyWearablesDataRepository
					.findByUserIdAndDate(summarisedHealthFileData.getUser().getId(), fromMonth);

			if (monthlyWearableDataOpt.isPresent()) {
				Long monthlyWearableDataId = monthlyWearableDataOpt.get().getId();
				Optional<MonthlyWearablesSleepData> wearableSleepDataOpt = monthlyWearablesSleepDataRepository
						.getByMonthlyWearableDataId(monthlyWearableDataId);
				if (wearableSleepDataOpt.isPresent()) {
					MonthlyWearablesSleepData wearableSleepData = wearableSleepDataOpt.get();
					summarisedHealthFileData.setAvgSleepStartTime(wearableSleepData.getAvgStartTimeInMinutes());
					summarisedHealthFileData.setAvgSleepEndTime(wearableSleepData.getAvgEndTimeInMinutes());
					monthlySummarisedHealthFileDataRepository.save(summarisedHealthFileData);
				}
			}

		}

		monthlySummarisedHealthFileSleepDataRepository.saveAll(null);
	}

	public LocalDateTime resolveDateTime(SummarisedEventData eventData) {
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

	// new methods

	public MinutelySummarisedHealthFileData saveMinutelySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime, String source) {
		MinutelySummarisedHealthFileData summarisedData = minutelySummarisedHealthFileDataRepository
				.findByUserIdAndDate(userId, dateTime).orElse(new MinutelySummarisedHealthFileData());
		summarisedData.setUser(user);
		summarisedData.setLocalDateTime(dateTime);
		summarisedData.setDistance(avgData.getDistance());
		summarisedData.setDuration(avgData.getDuration());
		summarisedData.setCalories(avgData.getCalories());
		summarisedData.setSteps(avgData.getSteps());
		summarisedData.setHeartRate(avgData.getHeartRate());
		summarisedData.setHeartRateVariability(avgData.getHeartRateVariability());
		summarisedData.setRestingHeartRate(avgData.getRestingHeartRate());
		summarisedData.setSource(source);
		return minutelySummarisedHealthFileDataRepository.save(summarisedData);
	}

	public void updateHourlySummarised(Long userId, User user, MinutelySummarisedHealthFileData minutelySummarised) {
		Instant hourlyTimeCalcStartTime = Instant.now();
		LocalDateTime fromHour = minutelySummarised.getLocalDateTime().truncatedTo(ChronoUnit.HOURS);
		Instant hourlyTimeCalcEndTime = Instant.now();
		Duration hourlyTimeCalcProcessingTime = Duration.between(hourlyTimeCalcStartTime, hourlyTimeCalcEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for hourlyTimeCalc: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), hourlyTimeCalcProcessingTime.toMillis());
		asyncLog("calculating hourly : {}, {}", fromHour);

		Instant fetchMinutelyAggregatesStartTime = Instant.now();
		SummarisedAvgData hourlyAvgData = minutelySummarisedHealthFileDataRepository
				.fetchMinutelyAggregates(minutelySummarised.getUser().getId(), fromHour);
		Instant fetchMinutelyAggregatesEndTime = Instant.now();
		Duration fetchMinutelyAggregatesProcessingTime = Duration.between(fetchMinutelyAggregatesStartTime,
				fetchMinutelyAggregatesEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for fetchMinutelyAggregates: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), fetchMinutelyAggregatesProcessingTime.toMillis());

		Instant saveHourlySummarisedStartTime = Instant.now();
		HourlySummarisedHealthFileData hourlydData = saveHourlySummarisedHealthFileData(userId, user, hourlyAvgData,
				fromHour);
		Instant saveHourlySummarisedEndTime = Instant.now();
		Duration saveHourlySummarisedProcessingTime = Duration.between(saveHourlySummarisedStartTime,
				saveHourlySummarisedEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for saveHourlySummarised: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), saveHourlySummarisedProcessingTime.toMillis());

		if (hourlydData != null) {
			updateDailySummarised(userId, user, hourlydData);
		}
	}

	public HourlySummarisedHealthFileData saveHourlySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime) {
		HourlySummarisedHealthFileData summarisedData = hourlySummarisedHealthFileDataRepository
				.findByUserIdAndDate(userId, dateTime).orElse(new HourlySummarisedHealthFileData());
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

	public void updateDailySummarised(Long userId, User user, HourlySummarisedHealthFileData hourlySummarised) {
		Instant dailyTimeCalcStartTime = Instant.now();
		LocalDateTime startOfDay = hourlySummarised.getLocalDateTime().toLocalDate().atStartOfDay();
		Instant dailyTimeCalcEndTime = Instant.now();
		Duration dailyTimeCalcProcessingTime = Duration.between(dailyTimeCalcStartTime, dailyTimeCalcEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for dailyTimeCalc: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), dailyTimeCalcProcessingTime.toMillis());
		asyncLog("calculating daily : {}, {}", startOfDay);

		Instant fetchHourlyAggregatesStartTime = Instant.now();
		SummarisedAvgData hourlyAvgData = hourlySummarisedHealthFileDataRepository
				.fetchHourlyAggregates(hourlySummarised.getUser().getId(), startOfDay);
		Instant fetchHourlyAggregatesEndTime = Instant.now();
		Duration fetchHourlyAggregatesProcessingTime = Duration.between(fetchHourlyAggregatesStartTime,
				fetchHourlyAggregatesEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for fetchHourlyAggregates: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), fetchHourlyAggregatesProcessingTime.toMillis());

		Instant saveDailySummarisedStartTime = Instant.now();
		DailySummarisedHealthFileData dailydData = saveDailySummarisedHealthFileData(userId, user, hourlyAvgData,
				startOfDay);
		Instant saveDailySummarisedEndTime = Instant.now();
		Duration saveDailySummarisedProcessingTime = Duration.between(saveDailySummarisedStartTime,
				saveDailySummarisedEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for saveDailySummarised: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), saveDailySummarisedProcessingTime.toMillis());
		if (dailydData != null) {
			updateWeeklySummarised(userId, user, dailydData);
			updateMonthlySummarised(userId, user, dailydData);
		}
	}

	public DailySummarisedHealthFileData saveDailySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime) {
		DailySummarisedHealthFileData summarisedData = dailySummarisedHealthFileDataRepository
				.findByUserIdAndDate(userId, dateTime).orElse(new DailySummarisedHealthFileData());
		asyncLog("saving daily : duration {}, {}", avgData.getDuration(), summarisedData.getDuration());
		summarisedData.setUser(user);
		summarisedData.setLocalDateTime(dateTime);
		summarisedData.setDistance(avgData.getDistance());
		summarisedData.setDuration(avgData.getDuration());
		summarisedData.setCalories(avgData.getCalories());
		summarisedData.setSteps(avgData.getSteps());
		summarisedData.setHeartRate(avgData.getHeartRate());
		summarisedData.setHeartRateVariability(avgData.getHeartRateVariability());
		summarisedData.setRestingHeartRate(avgData.getRestingHeartRate());
		asyncLog("saving daily before : duration {}, {}", summarisedData.getDuration());
		return dailySummarisedHealthFileDataRepository.save(summarisedData);
	}

	public void updateWeeklySummarised(Long userId, User user, DailySummarisedHealthFileData dailySummarised) {
		Instant weekTimeCalcStartTime = Instant.now();
		LocalDateTime fromWeek = dailySummarised.getLocalDateTime().with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY))
				.withHour(0).withMinute(0).withSecond(0).withNano(0);
		LocalDateTime endWeek = dailySummarised.getLocalDateTime().with(TemporalAdjusters.next(DayOfWeek.MONDAY))
				.withHour(0).withMinute(0).withSecond(0).withNano(0);
		Instant weekTimeCalcEndTime = Instant.now();
		Duration weekTimeCalcProcessingTime = Duration.between(weekTimeCalcStartTime, weekTimeCalcEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for weekTimeCalc: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), weekTimeCalcProcessingTime.toMillis());
		asyncLog("calculating weekly : {}, {}", fromWeek, endWeek);

		Instant fetchWeeklyAggregatesStartTime = Instant.now();
		SummarisedAvgData dailyAvgData = dailySummarisedHealthFileDataRepository.fetchWeeklyAggregates(userId, fromWeek,
				endWeek);
		Instant fetchWeeklyAggregatesEndTime = Instant.now();
		Duration fetchWeeklyAggregatesProcessingTime = Duration.between(fetchWeeklyAggregatesStartTime,
				fetchWeeklyAggregatesEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for fetchWeeklyAggregates: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), fetchWeeklyAggregatesProcessingTime.toMillis());

		Instant saveWeeklySummarisedStartTime = Instant.now();
		WeeklySummarisedHealthFileData weeklyData = saveWeeklySummarisedHealthFileData(userId, user, dailyAvgData,
				fromWeek);
		Instant saveWeeklySummarisedEndTime = Instant.now();
		Duration saveWeeklySummarisedProcessingTime = Duration.between(saveWeeklySummarisedStartTime,
				saveWeeklySummarisedEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for saveWeeklySummarised: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), saveWeeklySummarisedProcessingTime.toMillis());
	}

	public WeeklySummarisedHealthFileData saveWeeklySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime) {
		WeeklySummarisedHealthFileData summarisedData = weeklySummarisedHealthFileDataRepository
				.findByUserIdAndDate(userId, dateTime).orElse(new WeeklySummarisedHealthFileData());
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

	public void updateMonthlySummarised(Long userId, User user, DailySummarisedHealthFileData dailySummarised) {
		Instant monthTimeCalcStartTime = Instant.now();
		LocalDateTime fromMonth = dailySummarised.getLocalDateTime().with(TemporalAdjusters.firstDayOfMonth())
				.truncatedTo(ChronoUnit.DAYS);
		LocalDateTime endMonth = dailySummarised.getLocalDateTime().with(TemporalAdjusters.firstDayOfNextMonth())
				.truncatedTo(ChronoUnit.DAYS);
		Instant monthTimeCalcEndTime = Instant.now();
		Duration monthTimeCalcProcessingTime = Duration.between(monthTimeCalcStartTime, monthTimeCalcEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for monthTimeCalc: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), monthTimeCalcProcessingTime.toMillis());
		asyncLog("calculating monthly : {}, {}", fromMonth, endMonth);

		Instant fetchMonthlyAggregatesStartTime = Instant.now();
		SummarisedAvgData dailyAvgData = dailySummarisedHealthFileDataRepository.fetchMonthlyAggregates(userId, fromMonth,
				endMonth);
		Instant fetchMonthlyAggregatesEndTime = Instant.now();
		Duration fetchMonthlyAggregatesProcessingTime = Duration.between(fetchMonthlyAggregatesStartTime,
				fetchMonthlyAggregatesEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for fetchMonthlyAggregates: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), fetchMonthlyAggregatesProcessingTime.toMillis());

		Instant saveMonthlySummarisedStartTime = Instant.now();
		saveMonthlySummarisedHealthFileData(userId, user, dailyAvgData, fromMonth);
		Instant saveMonthlySummarisedEndTime = Instant.now();
		Duration saveMonthlySummarisedProcessingTime = Duration.between(saveMonthlySummarisedStartTime,
				saveMonthlySummarisedEndTime);
		asyncLog("SummarisedEvent::{}::{} Processing time for saveMonthlySummarised: {} ms", user.getId(),
				AuthUtil.getUserPrincipal().getContextId(), saveMonthlySummarisedProcessingTime.toMillis());
	}

	public MonthlySummarisedHealthFileData saveMonthlySummarisedHealthFileData(Long userId, User user,
			SummarisedAvgData avgData, LocalDateTime dateTime) {
		MonthlySummarisedHealthFileData summarisedData = monthlySummarisedHealthFileDataRepository
				.findByUserIdAndDate(userId, dateTime).orElse(new MonthlySummarisedHealthFileData());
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

}
