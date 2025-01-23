package com.sportstech.healthfile.summarised.service.impl;

import java.util.List;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.sportstech.healthfile.summarised.service.SummarisedDataProcessingStrategy;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;

@Service
public class SummarisedDataProcessingStrategyFactory {

	@Autowired
	private List<SummarisedDataProcessingStrategy> implementations;

	public SummarisedDataProcessingStrategy getStrategy(SummarisedEventData eventData) {
		return implementations.stream().filter(impl -> impl.supports(eventData)).findFirst()
				.orElseThrow(() -> new RuntimeException("No implementation found for summarised data"));
	}

}
