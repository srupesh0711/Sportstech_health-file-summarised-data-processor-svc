package com.sportstech.healthfile.summarised.dto;

import java.time.LocalDateTime;

public interface SummarisedAvgData {

	Double getDistance();

	Double getCalories();

	Long getSteps();

	Long getDuration();

	Double getHeartRate();

	Double getHeartRateVariability();

	Double getRestingHeartRate();

	Double getBMI();

	Double getWeight();

	LocalDateTime getLocalDateTime();

	Long getUserId();

	Double getSleep();

}
