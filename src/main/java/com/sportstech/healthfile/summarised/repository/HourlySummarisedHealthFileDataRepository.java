package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.model.healthfile.summarised.HourlySummarisedHealthFileData;

public interface HourlySummarisedHealthFileDataRepository
		extends SportstechRepository<HourlySummarisedHealthFileData, Long> {

	// @formatter:off
 
	@Query(value = "SELECT * FROM hourly_summarised_health_file_data WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId", nativeQuery = true)
	Optional<HourlySummarisedHealthFileData> findByUserIdAndDate(@Param("userId") Long userId, @Param("localDateTime") LocalDateTime localDateTime);

	
	@Query(value = "SELECT \n"
			+ "    user_id,\n"
			+ "    DATE_TRUNC('day', local_date_time) AS local_date_time,\n"
			+ "    COALESCE(SUM(distance), 0) AS distance,\n"
			+ "    COALESCE(SUM(calories), 0) AS calories,\n"
			+ "    COALESCE(SUM(steps), 0) AS steps,\n"
			+ "    COALESCE(SUM(duration), 0) AS duration,\n"
			+ "    COALESCE(AVG(NULLIF(heart_rate, 0)), 0) AS heartRate,\n"
			+ "    COALESCE(AVG(NULLIF(heart_rate_variability, 0)), 0) AS heartRateVariability,\n"
			+ "    COALESCE(AVG(NULLIF(resting_heart_rate, 0)), 0) AS restingHeartRate\n"
			+ "FROM \n"
			+ "    hourly_summarised_health_file_data\n"
			+ "WHERE \n"
			+ "    DATE_TRUNC('day', local_date_time) = CAST(:localDateTime AS DATE)\n"
			+ "    AND user_id = :userId\n"
			+ "GROUP BY \n"
			+ "    user_id, DATE_TRUNC('day', local_date_time)\n"
			+ "", nativeQuery = true)
	SummarisedAvgData fetchHourlyAggregates(@Param("userId") Long userId, @Param("localDateTime") LocalDateTime localDateTime);
	
	
	
	@Query(value = "SELECT \n"
			+ "    user_id,\n"
			+ "    local_date_time,\n"
			+ "    COALESCE(ROUND(AVG(NULLIF(distance, 0))), 0) AS distance,\n"
			+ "    COALESCE(ROUND(AVG(NULLIF(calories, 0))), 0) AS calories,\n"
			+ "    COALESCE(ROUND(AVG(NULLIF(duration, 0))), 0) AS duration,\n"
			+ "    COALESCE(ROUND(AVG(NULLIF(steps, 0))), 0) AS steps,\n"
			+ "    COALESCE(ROUND(AVG(NULLIF(heart_rate, 0))), 0) AS heartRate,\n"
			+ "    COALESCE(ROUND(AVG(NULLIF(heart_rate_variability, 0))), 0) AS heartRateVariability,\n"
			+ "    COALESCE(ROUND(AVG(NULLIF(resting_heart_rate, 0))), 0) AS restingHeartRate\n"
			+ "FROM (\n"
			+ "    SELECT \n"
			+ "        user_id, \n"
			+ "        local_date_time, \n"
			+ "        distance, \n"
			+ "        calories, \n"
			+ "        steps, \n"
			+ "        duration, \n"
			+ "        heart_rate, \n"
			+ "        heart_rate_variability, \n"
			+ "        resting_heart_rate\n"
			+ "    FROM hourly_wearables_data\n"
			+ "    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId\n"
			+ "\n"
			+ "    UNION ALL\n"
			+ "\n"
			+ "    SELECT \n"
			+ "        user_id, \n"
			+ "        local_date_time, \n"
			+ "        distance, \n"
			+ "        calories, \n"
			+ "        steps, \n"
			+ "        duration, \n"
			+ "        heart_rate, \n"
			+ "        heart_rate_variability, \n"
			+ "        resting_heart_rate\n"
			+ "    FROM hourly_internal_data\n"
			+ "    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId\n"
			+ "\n"
			+ "    UNION ALL\n"
			+ "\n"
			+ "    SELECT \n"
			+ "        user_id, \n"
			+ "        local_date_time, \n"
			+ "        distance, \n"
			+ "        calories, \n"
			+ "        steps, \n"
			+ "        duration, \n"
			+ "        heart_rate, \n"
			+ "        heart_rate_variability, \n"
			+ "        resting_heart_rate\n"
			+ "    FROM hourly_health_app_data\n"
			+ "    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId\n"
			+ ") AS filtered_data\n"
			+ "GROUP BY user_id, local_date_time\n"
			+ "", nativeQuery = true)
	SummarisedAvgData findAvg(@Param("userId") Long userId,  @Param("localDateTime") LocalDateTime localDateTime);

}
