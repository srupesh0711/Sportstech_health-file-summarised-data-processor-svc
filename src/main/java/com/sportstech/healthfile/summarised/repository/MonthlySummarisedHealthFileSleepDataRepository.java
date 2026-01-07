package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.sleep.MonthlySummarisedHealthFileSleepData;

@RepositoryRestResource(exported = false)
public interface MonthlySummarisedHealthFileSleepDataRepository
		extends SportstechRepository<MonthlySummarisedHealthFileSleepData, Long> {

	@Query(value = """
			SELECT * FROM monthly_summarised_health_file_sleep_data
			WHERE monthly_summarised_health_file_data_id = :monthlySummarisedHealthFileDataId
			AND start_time = :startTime
			AND end_time = :endTime
			""", nativeQuery = true)
	Optional<MonthlySummarisedHealthFileSleepData> getMonthlySummarisedHealthFileSleepDataByTime(
			@Param("monthlySummarisedHealthFileDataId") Long monthlySummarisedHealthFileDataId,
			@Param("startTime") LocalDateTime startTime, @Param("endTime") LocalDateTime endTime);

	@Query(value = """
			SELECT * FROM monthly_summarised_health_file_sleep_data
			WHERE monthly_summarised_health_file_data_id = :monthlySummarisedHealthFileDataId
			""", nativeQuery = true)
	List<MonthlySummarisedHealthFileSleepData> getByMonthlySummarisedHealthFileDataId(
			@Param("monthlySummarisedHealthFileDataId") Long monthlySummarisedHealthFileDataId);

}
