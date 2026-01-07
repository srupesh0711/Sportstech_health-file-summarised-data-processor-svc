package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.sleep.DailyHealthAppSleepData;

@RepositoryRestResource(exported = false)
public interface DailyHealthAppSleepDataRepository extends SportstechRepository<DailyHealthAppSleepData, Long> {

	@Query(value = """
			SELECT * FROM daily_health_app_sleep_data
			WHERE daily_health_app_data_id = :dailyHealthAppDataId
			AND start_time = :startTime
			AND end_time = :endTime
			""", nativeQuery = true)
	Optional<DailyHealthAppSleepData> getDailyHealthAppSleepDataByTime(
			@Param("dailyHealthAppDataId") Long dailyHealthAppDataId, @Param("startTime") LocalDateTime startTime,
			@Param("endTime") LocalDateTime endTime);

	@Query(value = """
			SELECT * FROM daily_health_app_sleep_data
			WHERE daily_health_app_data_id = :dailyHealthAppDataId
			""", nativeQuery = true)
	Optional<DailyHealthAppSleepData> getDailyHealthAppSleepDataByDailyHealthAppDataId(
			@Param("dailyHealthAppDataId") Long dailyHealthAppDataId);

}
