package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.sleep.MonthlyWearablesSleepData;

@RepositoryRestResource(exported = false)
public interface MonthlyWearablesSleepDataRepository extends SportstechRepository<MonthlyWearablesSleepData, Long> {

	@Query(value = """
			SELECT * FROM monthly_wearables_sleep_data
			WHERE monthly_wearables_data_id = :monthlyWearablesDataId
			AND start_time = :startTime
			AND end_time = :endTime
			""", nativeQuery = true)
	Optional<MonthlyWearablesSleepData> getMonthlyWearablesSleepDataByTime(
			@Param("monthlyWearablesDataId") Long monthlyWearablesDataId, @Param("startTime") LocalDateTime startTime,
			@Param("endTime") LocalDateTime endTime);

	@Query(value = """
			SELECT * FROM monthly_wearables_sleep_data
			WHERE monthly_wearables_data_id = :monthlyWearableDataId
			""", nativeQuery = true)
	Optional<MonthlyWearablesSleepData> getByMonthlyWearableDataId(
			@Param("monthlyWearableDataId") Long monthlyWearableDataId);

}
