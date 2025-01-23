package com.sportstech.healthfile.summarised.dto;

import java.util.Date;

public interface DaySummarisedAvgData {

	Double getAvgDistance();

	Long getAvgCalories();

	Long getAvgSteps();

	Long getAvgDuration();

	Date getDate();

	Long getUserId();

}
