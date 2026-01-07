package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.sleep.MonthlyHealthAppSleepData;

@RepositoryRestResource(exported = false)
public interface MonthlyHealthAppSleepDataRepository extends SportstechRepository<MonthlyHealthAppSleepData, Long> {

	@Query(value = """
			SELECT * FROM monthly_health_app_sleep_data
			WHERE monthly_health_app_data_id = :monthlyHealthAppDataId
			AND start_time = :startTime
			AND end_time = :endTime
			""", nativeQuery = true)
	Optional<MonthlyHealthAppSleepData> getMonthlyHealthAppSleepDataByTime(
			@Param("monthlyHealthAppDataId") Long monthlyHealthAppDataId, @Param("startTime") LocalDateTime startTime,
			@Param("endTime") LocalDateTime endTime);

	@Query(value = """
			SELECT * FROM monthly_health_app_sleep_data
			WHERE monthly_health_app_data_id = :monthlyHealthAppDataId
			""", nativeQuery = true)
	Optional<MonthlyHealthAppSleepData> getByMonthlyHealthAppDataId(
			@Param("monthlyHealthAppDataId") Long monthlyHealthAppDataId);

}
