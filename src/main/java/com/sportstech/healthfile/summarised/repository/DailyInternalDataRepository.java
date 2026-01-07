package com.sportstech.healthfile.summarised.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.summarised.DailyInternalData;

@RepositoryRestResource(exported = false)
public interface DailyInternalDataRepository extends SportstechRepository<DailyInternalData, Long> {

	@Query(value = """
			SELECT * FROM daily_internal_data
			WHERE local_date_time = CAST(:localDateTime AS TIMESTAMP)
			AND user_id = :userId
			""", nativeQuery = true)
	Optional<DailyInternalData> findByUserIdAndDate(Long userId, LocalDateTime localDateTime);

}
