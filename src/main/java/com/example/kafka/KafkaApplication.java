package com.example.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class KafkaApplication {

	public static void main(String[] args) {
		SpringApplication.run(KafkaApplication.class, args);
	}

	@Bean
	public ObjectMapper objectMapper() {
		ObjectMapper mapper = new ObjectMapper();
		mapper.registerModule(new JavaTimeModule());
		return mapper;
	}

	@Bean
	public org.apache.kafka.clients.admin.NewTopic eventsTopic() {
		return org.springframework.kafka.config.TopicBuilder.name("banking.payloads.events")
				.partitions(3)
				.replicas(1)
				.build();
	}

	@Bean
	public org.springframework.web.reactive.function.client.WebClient.Builder webClientBuilder(
			org.springframework.beans.factory.ObjectProvider<org.springframework.boot.web.reactive.function.client.WebClientCustomizer> customizerProvider) {
		org.springframework.web.reactive.function.client.WebClient.Builder builder = org.springframework.web.reactive.function.client.WebClient.builder();
		customizerProvider.orderedStream().forEach(customizer -> customizer.customize(builder));
		return builder;
	}

}
