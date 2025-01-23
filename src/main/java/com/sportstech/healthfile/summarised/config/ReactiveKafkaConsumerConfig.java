package com.sportstech.healthfile.summarised.config;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.reactive.ReactiveKafkaConsumerTemplate;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import com.sportstech.config.model.Event;
import com.sportstech.model.healthfile.kafka.SummarisedEventData;

import lombok.extern.slf4j.Slf4j;
import reactor.kafka.receiver.ReceiverOptions;

@Slf4j
@Configuration
public class ReactiveKafkaConsumerConfig {

	@Value("${kafka.topic.health.file.summarised.data.processor}")
	private String summarisedDataTopic;

	@Value("${spring.kafka.bootstrap-servers}")
	private List<String> bootstrapServers;

	@Value("${kafka.consumer.group.health.file.summarised.data.processor}")
	private String consumerGroupId;

	@Value("${spring.kafka.consumer.properties.max.poll.interval.ms}")
	private Integer maxPollIntervalMs;

	@Value("${spring.kafka.consumer.properties.max.poll.records}")
	private Integer maxPollRecords;

	@Value("${spring.kafka.properties.security.protocol}")
	private String securityProtocol;

	@Value("${spring.kafka.properties.sasl.mechanism}")
	private String saslMechanism;

	@Value("${spring.kafka.properties.sasl.jaas.config}")
	private String saslJaasConfig;

	@Bean
	ReceiverOptions<String, Event<SummarisedEventData>> kafkaReceiver() {
		Map<String, Object> props = new HashMap<>();
		log.info("Bootstrap Servers: {}", bootstrapServers);
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		props.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
		props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
		props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, Event.class);
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
		props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, maxPollIntervalMs);
		props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, securityProtocol);
		props.put(SaslConfigs.SASL_MECHANISM, saslMechanism);
		props.put(SaslConfigs.SASL_JAAS_CONFIG, saslJaasConfig);

		ReceiverOptions<String, Event<SummarisedEventData>> receiverOptions = ReceiverOptions
				.<String, Event<SummarisedEventData>>create(props);

		return receiverOptions.subscription(Collections.singleton(summarisedDataTopic));
	}

	@Bean
	ReactiveKafkaConsumerTemplate<String, Event<SummarisedEventData>> reactiveKafkaConsumer(
			ReceiverOptions<String, Event<SummarisedEventData>> kafkaReceiverOptions) {
		return new ReactiveKafkaConsumerTemplate<String, Event<SummarisedEventData>>(kafkaReceiverOptions);
	}

}
