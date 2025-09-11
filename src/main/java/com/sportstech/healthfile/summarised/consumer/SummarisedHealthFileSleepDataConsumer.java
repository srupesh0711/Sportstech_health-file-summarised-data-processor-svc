package com.sportstech.healthfile.summarised.consumer;

import java.time.LocalDate;
import java.time.LocalDateTime;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.jayway.jsonpath.JsonPath;
import com.sportstech.config.kafka.AbstractKafkaConsumer;
import com.sportstech.config.model.Event;
import com.sportstech.healthfile.summarised.repository.DailySummarisedHealthFileDataRepository;
import com.sportstech.healthfile.summarised.repository.OuraSleepSummarisedDataRepository;
import com.sportstech.model.healthfile.oura.OuraSleepSummarisedData;
import com.sportstech.model.healthfile.oura.dto.OuraSleepProducerDto;
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;
import com.sportstech.model.user.User;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@KafkaListener(id = "#{'${kafka.consumer.group.health.sleep.summarised}'}", topics = "#{'${kafka.topic.health.sleep.summarised}'}")
public class SummarisedHealthFileSleepDataConsumer extends AbstractKafkaConsumer<OuraSleepProducerDto> {

	@Autowired
	private DailySummarisedHealthFileDataRepository dailySummarisedHealthFileDataRepository;

	@Autowired
	private OuraSleepSummarisedDataRepository ouraSleepSummarisedDataRepository;

	@Override
	public void handle(Event<OuraSleepProducerDto> event) {

		OuraSleepProducerDto eventData = event.getData();
		OuraSleepSummarisedData sleepData = OuraSleepSummarisedData.builder().userId(eventData.getUserId())
				.bedStartTime(resolveDateTime(eventData.getBedStartTime()))
				.bedEndTime(resolveDateTime(eventData.getBedStartTime())).localTime(eventData.isLocalTime())
				.averageHrv(eventData.getAverageHrv()).restingHeartRate(eventData.getRestingHeartRate())
				.sleepDay(resolveDate(eventData.getSleepDay())).sleepDurationInSec(eventData.getSleepDurationInSec()).build();

		ouraSleepSummarisedDataRepository.save(sleepData);
		log.info("getSleepDay for sleep : {}", eventData.getSleepDay());
		LocalDateTime localDateTime = sleepData.getSleepDay().atStartOfDay();
		log.info("localDateTime for sleep : {}", localDateTime);

		DailySummarisedHealthFileData dailyData = dailySummarisedHealthFileDataRepository
				.getByUserIdAndDate(eventData.getUserId(), localDateTime).orElse(new DailySummarisedHealthFileData());
		dailyData.setUser(User.builder().id(eventData.getUserId()).build());
		double hours = eventData.getSleepDurationInSec() / 3600.0;
		log.info("hours sleep : {}", hours);
		double existingSleepHours = dailyData.getSleep() != null ? dailyData.getSleep() : 0.0;
		double totalSleepHours = existingSleepHours + hours;
		dailyData.setSleep(totalSleepHours);
		dailyData.setRestingHeartRate(sleepData.getRestingHeartRate());
		dailySummarisedHealthFileDataRepository.save(dailyData);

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

}
