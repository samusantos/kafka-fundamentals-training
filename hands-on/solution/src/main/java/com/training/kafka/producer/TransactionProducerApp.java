package com.training.kafka.producer;

import com.training.kafka.model.Transaction;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.util.Properties;
import java.util.UUID;

@SpringBootApplication(scanBasePackages = "com.training.kafka")
public class TransactionProducerApp implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(TransactionProducerApp.class);

    public static void main(String[] args) {
        SpringApplication.run(TransactionProducerApp.class, args);
    }

    @Override
    public void run(String... args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 20; i++) {
                String accountId = "account-" + (i % 5);
                Transaction tx = new Transaction(
                    UUID.randomUUID().toString(),
                    accountId,
                    System.currentTimeMillis(),
                    (i + 1) * 100.0
                );

                ProducerRecord<String, String> record =
                    new ProducerRecord<>("transactions", accountId, tx.toString());

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        log.error("Error producing message", exception);
                    } else {
                        log.info("Sent to partition={}, offset={}",
                            metadata.partition(), metadata.offset());
                    }
                });

                Thread.sleep(500);
            }
            producer.flush();
            log.info("All messages sent!");
        }
    }
}
