package com.sportstech.healthfile.summarised.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import com.sportstech.config.language.SystemMessageHandler;
import com.sportstech.config.language.util.SystemMessageCodeConstants;
import com.sportstech.config.language.util.SystemMessageScopeConstants;
import com.sportstech.config.response.Response;
import com.sportstech.config.response.StandardResponseData;
import com.sportstech.healthfile.summarised.service.DataCorrectionService;
import com.sportstech.model.healthfile.dto.UserHealthSyncRequestDTO;

@RestController
public class DataCorrectionController {

	@Autowired
	private SystemMessageHandler systemMessageHandler;

	@Autowired
	private DataCorrectionService dataCorrectionService;

	@PostMapping(value = { "/data/correction", "/data/correction/" })
	public ResponseEntity<StandardResponseData<Object>> rideDataUpdate(@RequestBody UserHealthSyncRequestDTO request) {
		dataCorrectionService.correctData(request.getUserId(), request.getDate());
		return Response
				.standard(
						systemMessageHandler
								.getSystemMessage(SystemMessageCodeConstants.SUCCESS, SystemMessageScopeConstants.GLOBAL).getBody(),
						HttpStatus.OK, "ok");
	}

}
