package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.sleep.DailyWearablesSleepData;

@RepositoryRestResource(exported = false)
public interface DailyWearablesSleepDataRepository extends SportstechRepository<DailyWearablesSleepData, Long> {

	@Query(value = """
			SELECT * FROM daily_wearables_sleep_data
			WHERE daily_wearables_data_id = :dailyWearablesDataId
			AND start_time = :startTime
			AND end_time = :endTime
			""", nativeQuery = true)
	Optional<DailyWearablesSleepData> getDailyWearablesSleepDataByTime(
			@Param("dailyWearablesDataId") Long dailyWearablesDataId, @Param("startTime") LocalDateTime startTime,
			@Param("endTime") LocalDateTime endTime);

	@Query(value = """
			SELECT * FROM monthly_summarised_health_file_sleep_data
			WHERE daily_wearables_data_id = :dailyWearablesDataId
			""", nativeQuery = true)
	Optional<DailyWearablesSleepData> getByDailyWearablesDataId(@Param("dailyWearablesDataId") Long dailyWearablesDataId);

}
