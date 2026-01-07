package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.model.healthfile.summarised.DailySummarisedHealthFileData;

@RepositoryRestResource(exported = false)
public interface DailySummarisedHealthFileDataRepository
		extends SportstechRepository<DailySummarisedHealthFileData, Long> {

	// @formatter:off

	@Query(value = """
			SELECT * FROM daily_summarised_health_file_data
			WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			AND user_id = :userId
			""", nativeQuery = true)
	Optional<DailySummarisedHealthFileData> findByUserIdAndDate(Long userId, LocalDateTime localDateTime);

	@Query(value = """
			SELECT * FROM daily_summarised_health_file_data
			WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			AND user_id = :userId
			""", nativeQuery = true)
	Optional<DailySummarisedHealthFileData> getByUserIdAndDate(Long userId, LocalDateTime localDateTime);

	@Query(value = """
			SELECT
			    user_id,
			    COALESCE(SUM(distance), 0) AS distance,
			    COALESCE(SUM(calories), 0) AS calories,
			    COALESCE(SUM(steps), 0) AS steps,
			    COALESCE(SUM(duration), 0) AS duration,
			    COALESCE(AVG(NULLIF(heart_rate, 0)), 0) AS heartRate,
			    COALESCE(AVG(NULLIF(heart_rate_variability, 0)), 0) AS heartRateVariability,
			    COALESCE(AVG(NULLIF(resting_heart_rate, 0)), 0) AS restingHeartRate
			FROM daily_summarised_health_file_data
			WHERE local_date_time >= CAST(:fromWeek AS TIMESTAMP)
			AND local_date_time < CAST(:endWeek AS TIMESTAMP)
			AND user_id = :userId
			GROUP BY user_id
			ORDER BY user_id
			""", nativeQuery = true)
	SummarisedAvgData fetchWeeklyAggregates(@Param("userId") Long userId, @Param("fromWeek") LocalDateTime fromWeek,
			@Param("endWeek") LocalDateTime endWeek);

	@Query(value = """
			SELECT
			    user_id,
			    COALESCE(SUM(distance), 0) AS distance,
			    COALESCE(SUM(calories), 0) AS calories,
			    COALESCE(SUM(steps), 0) AS steps,
			    COALESCE(SUM(duration), 0) AS duration,
			    COALESCE(SUM(sleep), 0) AS sleep,
			    COALESCE(AVG(NULLIF(heart_rate, 0)), 0) AS heartRate,
			    COALESCE(AVG(NULLIF(heart_rate_variability, 0)), 0) AS heartRateVariability,
			    COALESCE(AVG(NULLIF(resting_heart_rate, 0)), 0) AS restingHeartRate
			FROM daily_summarised_health_file_data
			WHERE local_date_time >= CAST(:fromMonth AS TIMESTAMP)
			AND local_date_time < CAST(:endMonth AS TIMESTAMP)
			AND user_id = :userId
			GROUP BY user_id
			ORDER BY user_id
			""", nativeQuery = true)
	SummarisedAvgData fetchMonthlyAggregates(@Param("userId") Long userId, @Param("fromMonth") LocalDateTime fromMonth,
			@Param("endMonth") LocalDateTime endMonth);

	@Query(value = """
			SELECT
			    user_id,
			    local_date_time,
			    COALESCE(ROUND(AVG(NULLIF(distance, 0))), 0) AS distance,
			    COALESCE(ROUND(AVG(NULLIF(calories, 0))), 0) AS calories,
			    COALESCE(ROUND(AVG(NULLIF(duration, 0))), 0) AS duration,
			    COALESCE(ROUND(AVG(NULLIF(steps, 0))), 0) AS steps,
			    COALESCE(ROUND(AVG(NULLIF(heart_rate, 0))), 0) AS heartRate,
			    COALESCE(ROUND(AVG(NULLIF(heart_rate_variability, 0))), 0) AS heartRateVariability,
			    COALESCE(ROUND(AVG(NULLIF(resting_heart_rate, 0))), 0) AS restingHeartRate
			FROM (
			    SELECT
			        user_id, local_date_time, distance, calories, steps, duration,
			        heart_rate, heart_rate_variability, resting_heart_rate
			    FROM daily_wearables_data
			    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			    AND user_id = :userId

			    UNION ALL

			    SELECT
			        user_id, local_date_time, distance, calories, steps, duration,
			        heart_rate, heart_rate_variability, resting_heart_rate
			    FROM daily_internal_data
			    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			    AND user_id = :userId

			    UNION ALL

			    SELECT
			        user_id, local_date_time, distance, calories, steps, duration,
			        heart_rate, heart_rate_variability, resting_heart_rate
			    FROM daily_health_app_data
			    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			    AND user_id = :userId
			) AS filtered_data
			GROUP BY user_id, local_date_time
			""", nativeQuery = true)
	SummarisedAvgData findAvg(Long userId, LocalDateTime localDateTime);

}
