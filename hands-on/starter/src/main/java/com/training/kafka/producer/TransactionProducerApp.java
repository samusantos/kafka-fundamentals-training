package com.training.kafka.producer;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;

import java.io.IOException;
import java.util.Properties;

@SpringBootApplication(scanBasePackages = "com.training.kafka")
@Profile("producer")
public class TransactionProducerApp {

    public static void main(String[] args) {
        SpringApplication.run(TransactionProducerApp.class, args);
    }

    @Bean(initMethod = "start")
    public TransactionProducer transactionProducer(@Value("${kafka.topics.transactions}") String topic) throws IOException {
        Properties properties = new Properties();
        properties.load(TransactionProducerApp.class.getClassLoader().getResourceAsStream("producer.properties"));
        return new TransactionProducer(topic, properties);
    }
}
