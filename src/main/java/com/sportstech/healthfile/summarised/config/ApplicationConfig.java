package com.sportstech.healthfile.summarised.config;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.redisson.Redisson;
import org.redisson.api.RedissonReactiveClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@Configuration
@ComponentScan(basePackages = {
		"com.sportstech.config" }, excludeFilters = @ComponentScan.Filter(type = FilterType.REGEX, pattern = "com\\.sportstech\\.config\\.logging.*"))
@EnableJpaRepositories(basePackages = { "com.sportstech.healthfile.summarised.repository" })
public class ApplicationConfig {

	@Value("rediss://${redis.host}:${redis.port}")
	// @Value("redis://${redis.host}:${redis.port}")
	private String redisAddress;

	@Value("${redis.password}")
	private String redisPassword;

	@Bean("fixedThreadPool")
	ExecutorService fixedThreadPool() {
		return Executors.newFixedThreadPool(5);
	}

	@Bean
	RedissonReactiveClient redissonReactiveClient() {
		Config config = new Config();
		config.useClusterServers().setPassword(redisPassword).addNodeAddress(redisAddress);
		// config.useSingleServer().setPassword(redisPassword).setAddress(redisAddress);
		return Redisson.create(config).reactive();
	}

}
