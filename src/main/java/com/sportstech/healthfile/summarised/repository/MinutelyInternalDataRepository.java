package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.MinutelyInternalData;

public interface MinutelyInternalDataRepository extends SportstechRepository<MinutelyInternalData, Long> {

	// @formatter:off

	@Query(value = """
			SELECT * FROM minutely_internal_data
			WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			AND user_id = :userId
			""", nativeQuery = true)
	Optional<MinutelyInternalData> findByUserIdAndDate(@Param("userId") Long userId,
			@Param("localDateTime") LocalDateTime localDateTime);

}
