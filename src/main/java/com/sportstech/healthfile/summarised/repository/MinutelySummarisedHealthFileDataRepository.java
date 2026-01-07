package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.model.healthfile.summarised.MinutelySummarisedHealthFileData;

public interface MinutelySummarisedHealthFileDataRepository
		extends SportstechRepository<MinutelySummarisedHealthFileData, Long> {

	// @formatter:off

	@Query(value = """
			SELECT * FROM minutely_summarised_health_file_data
			WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			AND user_id = :userId
			""", nativeQuery = true)
	Optional<MinutelySummarisedHealthFileData> findByUserIdAndDate(@Param("userId") Long userId,
			@Param("localDateTime") LocalDateTime localDateTime);

	@Query(value = """
			SELECT
			    user_id,
			    DATE_TRUNC('hour', local_date_time) AS local_date_time,
			    COALESCE(SUM(distance), 0) AS distance,
			    COALESCE(SUM(calories), 0) AS calories,
			    COALESCE(SUM(steps), 0) AS steps,
			    COALESCE(SUM(duration), 0) AS duration,
			    COALESCE(AVG(NULLIF(heart_rate, 0)), 0) AS heartRate,
			    COALESCE(AVG(NULLIF(heart_rate_variability, 0)), 0) AS heartRateVariability,
			    COALESCE(AVG(NULLIF(resting_heart_rate, 0)), 0) AS restingHeartRate
			FROM minutely_summarised_health_file_data
			WHERE DATE_TRUNC('hour', local_date_time) = CAST(:localDateTime AS TIMESTAMP)
			AND user_id = :userId
			GROUP BY user_id, DATE_TRUNC('hour', local_date_time)
			""", nativeQuery = true)
	SummarisedAvgData fetchMinutelyAggregates(@Param("userId") Long userId,
			@Param("localDateTime") LocalDateTime localDateTime);

	@Query(value = """
			SELECT
			    COALESCE(internal.user_id, wearables.user_id, health_app.user_id) AS user_id,
			    COALESCE(internal.local_date_time, wearables.local_date_time, health_app.local_date_time) AS local_date_time,
			    COALESCE(
			        NULLIF(internal.distance, 0),
			        NULLIF(wearables.distance, 0),
			        NULLIF(health_app.distance, 0),
			        0
			    ) AS distance,
			    COALESCE(
			        NULLIF(internal.calories, 0),
			        NULLIF(wearables.calories, 0),
			        NULLIF(health_app.calories, 0),
			        0
			    ) AS calories,
			    COALESCE(
			        NULLIF(internal.steps, 0),
			        NULLIF(wearables.steps, 0),
			        NULLIF(health_app.steps, 0),
			        0
			    ) AS steps,
			    COALESCE(
			        NULLIF(internal.duration, 0),
			        NULLIF(wearables.duration, 0),
			        NULLIF(health_app.duration, 0),
			        0
			    ) AS duration,
			    COALESCE(
			        NULLIF(internal.heart_rate, 0),
			        NULLIF(wearables.heart_rate, 0),
			        NULLIF(health_app.heart_rate, 0),
			        0
			    ) AS heartRate,
			    COALESCE(
			        NULLIF(internal.heart_rate_variability, 0),
			        NULLIF(wearables.heart_rate_variability, 0),
			        NULLIF(health_app.heart_rate_variability, 0),
			        0
			    ) AS heartRateVariability,
			    COALESCE(
			        NULLIF(internal.resting_heart_rate, 0),
			        NULLIF(wearables.resting_heart_rate, 0),
			        NULLIF(health_app.resting_heart_rate, 0),
			        0
			    ) AS restingHeartRate
			FROM (
			    SELECT *
			    FROM minutely_internal_data
			    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			    AND user_id = :userId
			) AS internal
			FULL OUTER JOIN (
			    SELECT *
			    FROM minutely_wearables_data
			    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			    AND user_id = :userId
			) AS wearables
			ON internal.user_id = wearables.user_id
			AND internal.local_date_time = wearables.local_date_time
			FULL OUTER JOIN (
			    SELECT *
			    FROM minutely_health_app_data
			    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			    AND user_id = :userId
			) AS health_app
			ON internal.user_id = health_app.user_id
			AND internal.local_date_time = health_app.local_date_time
			""", nativeQuery = true)
	SummarisedAvgData findSummarised(@Param("userId") Long userId, @Param("localDateTime") LocalDateTime localDateTime);

}
