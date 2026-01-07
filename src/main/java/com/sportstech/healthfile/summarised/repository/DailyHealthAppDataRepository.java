package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.DailyHealthAppData;

@RepositoryRestResource(exported = false)
public interface DailyHealthAppDataRepository extends SportstechRepository<DailyHealthAppData, Long> {

	// @formatter:off

	@Query(value = """
			SELECT * FROM daily_health_app_data
			WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			AND user_id = :userId
			""", nativeQuery = true)
	Optional<DailyHealthAppData> findByUserIdAndDate(@Param("userId") Long userId,
			@Param("localDateTime") LocalDateTime localDateTime);

	@Query(value = """
			SELECT * FROM daily_health_app_data
			WHERE user_id = :userId
			""", nativeQuery = true)
	List<DailyHealthAppData> findByUserId(@Param("userId") Long userId);

}
