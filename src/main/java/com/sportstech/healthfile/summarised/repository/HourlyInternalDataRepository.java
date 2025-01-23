package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.HourlyInternalData;

public interface HourlyInternalDataRepository extends SportstechRepository<HourlyInternalData, Long> {

	// @formatter:off
 
	@Query(value = "SELECT * \n"
			+ "FROM hourly_internal_data hid\n"
			+ "WHERE hid.user_id = :userId\n"
			+ "  AND hid.local_date_time >= CAST(:fromDate AS TIMESTAMP)\n"
			+ "  AND hid.local_date_time < CAST(:toDate AS TIMESTAMP)\n"
			+ "", nativeQuery = true)
	Optional<HourlyInternalData> findByUserIdAndDate(@Param("userId") Long userId,
			@Param("fromDate") LocalDateTime fromDate, @Param("toDate") LocalDateTime toDate);

}
