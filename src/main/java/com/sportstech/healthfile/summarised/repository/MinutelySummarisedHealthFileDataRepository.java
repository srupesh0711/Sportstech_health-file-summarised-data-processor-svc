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
	 
	@Query(value = "SELECT * FROM minutely_summarised_health_file_data WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId", nativeQuery = true)
	Optional<MinutelySummarisedHealthFileData> findByUserIdAndDate(@Param("userId") Long userId, @Param("localDateTime") LocalDateTime localDateTime);

	@Query(value = "SELECT \n"
			+ "    user_id,\n"
			+ "    DATE_TRUNC('hour', local_date_time) AS local_date_time,\n"
			+ "    COALESCE(SUM(distance), 0) AS distance,\n"
			+ "    COALESCE(SUM(calories), 0) AS calories,\n"
			+ "    COALESCE(SUM(steps), 0) AS steps,\n"
			+ "    COALESCE(SUM(duration), 0) AS duration,\n"
			+ "    COALESCE(AVG(NULLIF(heart_rate, 0)), 0) AS heartRate,\n"
			+ "    COALESCE(AVG(NULLIF(heart_rate_variability, 0)), 0) AS heartRateVariability,\n"
			+ "    COALESCE(AVG(NULLIF(resting_heart_rate, 0)), 0) AS restingHeartRate\n"
			+ "FROM \n"
			+ "    minutely_summarised_health_file_data\n"
			+ "WHERE \n"
			+ "    DATE_TRUNC('hour', local_date_time) = CAST(:localDateTime AS TIMESTAMP)\n"
			+ "    AND user_id = :userId\n"
			+ "GROUP BY \n"
			+ "    user_id, DATE_TRUNC('hour', local_date_time)\n"
			+ "", nativeQuery = true)
	SummarisedAvgData fetchMinutelyAggregates(@Param("userId") Long userId, @Param("localDateTime") LocalDateTime localDateTime);
	
	@Query(value = "SELECT \n"
			+ "    COALESCE(internal.user_id, wearables.user_id, health_app.user_id) AS user_id,\n"
			+ "    COALESCE(internal.local_date_time, wearables.local_date_time, health_app.local_date_time) AS local_date_time,\n"
			+ "    COALESCE(\n"
			+ "        NULLIF(internal.distance, 0),\n"
			+ "        NULLIF(wearables.distance, 0),\n"
			+ "        NULLIF(health_app.distance, 0),\n"
			+ "        0\n"
			+ "    ) AS distance,\n"
			+ "    COALESCE(\n"
			+ "        NULLIF(internal.calories, 0),\n"
			+ "        NULLIF(wearables.calories, 0),\n"
			+ "        NULLIF(health_app.calories, 0),\n"
			+ "        0\n"
			+ "    ) AS calories,\n"
			+ "    COALESCE(\n"
			+ "        NULLIF(internal.steps, 0),\n"
			+ "        NULLIF(wearables.steps, 0),\n"
			+ "        NULLIF(health_app.steps, 0),\n"
			+ "        0\n"
			+ "    ) AS steps,\n"
			+ "    COALESCE(\n"
			+ "        NULLIF(internal.duration, 0),\n"
			+ "        NULLIF(wearables.duration, 0),\n"
			+ "        NULLIF(health_app.duration, 0),\n"
			+ "        0\n"
			+ "    ) AS duration,\n"
			+ "    COALESCE(\n"
			+ "        NULLIF(internal.heart_rate, 0),\n"
			+ "        NULLIF(wearables.heart_rate, 0),\n"
			+ "        NULLIF(health_app.heart_rate, 0),\n"
			+ "        0\n"
			+ "    ) AS heartRate,\n"
			+ "    COALESCE(\n"
			+ "        NULLIF(internal.heart_rate_variability, 0),\n"
			+ "        NULLIF(wearables.heart_rate_variability, 0),\n"
			+ "        NULLIF(health_app.heart_rate_variability, 0),\n"
			+ "        0\n"
			+ "    ) AS heartRateVariability,\n"
			+ "    COALESCE(\n"
			+ "        NULLIF(internal.resting_heart_rate, 0),\n"
			+ "        NULLIF(wearables.resting_heart_rate, 0),\n"
			+ "        NULLIF(health_app.resting_heart_rate, 0),\n"
			+ "        0\n"
			+ "    ) AS restingHeartRate\n"
			+ "FROM (\n"
			+ "    SELECT *\n"
			+ "    FROM minutely_internal_data\n"
			+ "    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId\n"
			+ ") AS internal\n"
			+ "FULL OUTER JOIN (\n"
			+ "    SELECT *\n"
			+ "    FROM minutely_wearables_data\n"
			+ "    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId\n"
			+ ") AS wearables\n"
			+ "ON internal.user_id = wearables.user_id AND internal.local_date_time = wearables.local_date_time\n"
			+ "FULL OUTER JOIN (\n"
			+ "    SELECT *\n"
			+ "    FROM minutely_health_app_data\n"
			+ "    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId\n"
			+ ") AS health_app\n"
			+ "ON internal.user_id = health_app.user_id AND internal.local_date_time = health_app.local_date_time\n"
			+ "", nativeQuery = true)
	SummarisedAvgData findSummarised(@Param("userId") Long userId,  @Param("localDateTime") LocalDateTime localDateTime);

}
