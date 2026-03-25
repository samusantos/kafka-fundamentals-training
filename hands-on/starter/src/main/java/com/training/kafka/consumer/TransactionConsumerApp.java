package com.training.kafka.consumer;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;

import java.io.IOException;
import java.util.Properties;

@SpringBootApplication(scanBasePackages = "com.training.kafka")
@Profile("consumer")
public class TransactionConsumerApp {

    public static void main(String[] args) {
        SpringApplication.run(TransactionConsumerApp.class, args);
    }

    @Bean(initMethod = "start")
    public TransactionConsumer transactionConsumer(@Value("${kafka.topics.transactions}") String topic) throws IOException {
        Properties properties = new Properties();
        properties.load(TransactionConsumerApp.class.getClassLoader().getResourceAsStream("consumer.properties"));
        return new TransactionConsumer(topic, properties);
    }
}
