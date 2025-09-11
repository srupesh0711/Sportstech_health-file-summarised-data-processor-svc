package com.sportstech.healthfile.summarised.repository;

import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.oura.OuraSleepSummarisedData;

@RepositoryRestResource(exported = false)
public interface OuraSleepSummarisedDataRepository extends SportstechRepository<OuraSleepSummarisedData, Long> {

}
