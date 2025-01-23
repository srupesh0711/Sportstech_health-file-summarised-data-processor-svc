package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.healthfile.summarised.dto.SummarisedAvgData;
import com.sportstech.model.healthfile.summarised.WeeklySummarisedHealthFileData;

public interface WeeklySummarisedHealthFileDataRepository
		extends SportstechRepository<WeeklySummarisedHealthFileData, Long> {

//@formatter:off
	 
	@Query(value = "SELECT * FROM weekly_summarised_health_file_data WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId", nativeQuery = true)
	Optional<WeeklySummarisedHealthFileData> findByUserIdAndDate(@Param("userId") Long userId, @Param("localDateTime") LocalDateTime localDateTime);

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
			+ "    FROM weekly_wearables_data\n"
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
			+ "    FROM weekly_internal_data\n"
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
			+ "    FROM weekly_health_app_data\n"
			+ "    WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP) AND user_id = :userId\n"
			+ ") AS filtered_data\n"
			+ "GROUP BY user_id, local_date_time\n"
			+ "", nativeQuery = true)
	SummarisedAvgData findAvg(@Param("userId") Long userId,  @Param("localDateTime") LocalDateTime localDateTime);


}
