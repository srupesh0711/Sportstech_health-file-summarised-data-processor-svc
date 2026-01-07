package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.sleep.DailySummarisedHealthFileSleepData;

@RepositoryRestResource(exported = false)
public interface DailySummarisedHealthFileSleepDataRepository
		extends SportstechRepository<DailySummarisedHealthFileSleepData, Long> {

	@Query(value = """
			SELECT * FROM daily_summarised_health_file_sleep_data
			WHERE daily_summarised_health_file_data_id = :dailySummarisedHealthFileDataId
			AND start_time = :startTime
			AND end_time = :endTime
			""", nativeQuery = true)
	Optional<DailySummarisedHealthFileSleepData> getDailySummarisedHealthFileSleepDataByTime(
			@Param("dailySummarisedHealthFileDataId") Long dailySummarisedHealthFileDataId,
			@Param("startTime") LocalDateTime startTime, @Param("endTime") LocalDateTime endTime);

}
