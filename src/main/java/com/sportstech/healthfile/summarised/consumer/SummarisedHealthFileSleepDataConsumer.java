package com.sportstech.healthfile.summarised.consumer;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.jayway.jsonpath.JsonPath;
import com.sportstech.config.kafka.AbstractKafkaConsumer;
import com.sportstech.config.model.Event;
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.healthfile.summarised.repository.DailySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.MonthlySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.OuraSleepSummarisedDataRepository;
import com.sportstech.model.healthfile.oura.OuraSleepSummarisedData;
import com.sportstech.model.healthfile.oura.dto.OuraSleepProducerDto;
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;
import com.sportstech.model.healthfile.summarised.MonthlySummarisedHealthFileData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@KafkaListener(id = "#{'${kafka.consumer.group.health.sleep.summarised}'}", topics = "#{'${kafka.topic.health.sleep.summarised}'}")
public class SummarisedHealthFileSleepDataConsumer extends AbstractKafkaConsumer<OuraSleepProducerDto> {

	@Autowired
	private DailySummarisedHealthFileDataRepository dailySummarisedHealthFileDataRepository;

	@Autowired
	private MonthlySummarisedHealthFileDataRepository monthlySummarisedHealthFileDataRepository;

	@Autowired
	private OuraSleepSummarisedDataRepository ouraSleepSummarisedDataRepository;

	@Override
	public void handle(Event<OuraSleepProducerDto> event) {

		OuraSleepProducerDto eventData = event.getData();
		OuraSleepSummarisedData sleepData = OuraSleepSummarisedData.builder().userId(eventData.getUserId())
				.bedStartTime(resolveDateTime(eventData.getBedStartTime()))
				.bedEndTime(resolveDateTime(eventData.getBedEndTime())).localTime(eventData.isLocalTime())
				.averageHrv(eventData.getAverageHrv()).restingHeartRate(eventData.getRestingHeartRate())
				.sleepDay(resolveDate(eventData.getSleepDay())).sleepDurationInSec(eventData.getSleepDurationInSec()).build();

		ouraSleepSummarisedDataRepository.save(sleepData);
		log.info("getSleepDay for sleep : {}", eventData.getSleepDay());
		LocalDateTime localDateTime = sleepData.getSleepDay().atStartOfDay();
		log.info("localDateTime for sleep : {}", localDateTime);

		DailySummarisedHealthFileData dailyData = dailySummarisedHealthFileDataRepository
				.getByUserIdAndDate(eventData.getUserId(), localDateTime).orElse(new DailySummarisedHealthFileData());
		User user = User.builder().id(eventData.getUserId()).build();
		dailyData.setUser(user);
		double hours = eventData.getSleepDurationInSec() / 3600.0;
		double existingSleepHours = dailyData.getSleep() != null ? dailyData.getSleep() : 0.0;
		double totalSleepHours = existingSleepHours + hours;
		dailyData.setLocalDateTime(localDateTime);
		dailyData.setSleep(totalSleepHours);
		dailyData.setRestingHeartRate(sleepData.getRestingHeartRate());
		DailySummarisedHealthFileData dailySummarised = dailySummarisedHealthFileDataRepository.save(dailyData);

		updateMonthlySummarised(eventData.getUserId(), user, dailySummarised);

		// Once we receive insert into oura sleep data and send the summation to
		// daily_summarised data by finding the user_id and date;

	}

	@Override
	public OuraSleepProducerDto convertData(String message) {
		return objectMapper.convertValue(JsonPath.read(message, "$.data"), OuraSleepProducerDto.class);
	}

	private LocalDateTime resolveDateTime(String localTime) {
		LocalDateTime localDateTime = LocalDateTime.parse(localTime);
		return localDateTime;
	}

	private LocalDate resolveDate(String localTime) {
		LocalDate localDate = LocalDate.parse(localTime);
		return localDate;
	}

	public void updateMonthlySummarised(Long userId, User user, DailySummarisedHealthFileData dailySummarised) {

		LocalDateTime fromMonth = dailySummarised.getLocalDateTime().with(TemporalAdjusters.firstDayOfMonth())
				.truncatedTo(ChronoUnit.DAYS);
		LocalDateTime endMonth = dailySummarised.getLocalDateTime().with(TemporalAdjusters.firstDayOfNextMonth())
				.truncatedTo(ChronoUnit.DAYS);

		SummarisedAvgData dailyAvgData = dailySummarisedHealthFileDataRepository.fetchMonthlyAggregates(userId, fromMonth,
				endMonth);

		saveMonthlySummarisedHealthFileData(userId, user, dailyAvgData, fromMonth);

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
		summarisedData.setSleep(avgData.getSleep());
		return monthlySummarisedHealthFileDataRepository.save(summarisedData);
	}

}
