package com.sportstech.healthfile.summarised.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

@Data
@SuperBuilder
@AllArgsConstructor
@NoArgsConstructor
public class AvgSummarisationDTO {

	private Long count;

	private Double newValue;

	private Double compensation;

}
