package com.sportstech.healthfile.summarised.service;

import com.sportstech.model.healthfile.kafka.SummarisedEventData;

public interface SummarisedDataProcessingStrategy {

	boolean supports(SummarisedEventData history);

	SummarisedEventData processEvent(SummarisedEventData event, String eventId);

}
