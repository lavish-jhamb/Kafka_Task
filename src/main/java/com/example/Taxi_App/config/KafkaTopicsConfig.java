package com.example.Taxi_App.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaTopicsConfig {
    @Bean
    NewTopic input(@Value("${topics.input}") String name) {
        return new NewTopic(name, 3, (short) 2);
    }
    @Bean
    NewTopic output(@Value("${topics.output}") String name) {
        return new NewTopic(name, 3, (short) 2);
    }
}
