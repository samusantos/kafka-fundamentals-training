package com.training.kafka.producer;

import com.training.kafka.model.Transaction;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.UUID;

public class TransactionProducer {

    private static final Logger log = LoggerFactory.getLogger(TransactionProducer.class);

    private final String topic;

    private final Properties properties;

    TransactionProducer(String topic, Properties properties) {
        this.topic = topic;
        this.properties = properties;
    }

    private void start() {
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            for (int i = 0; i < 20; i++) {
                String accountId = "account-" + (i % 5);
                Transaction tx = new Transaction(
                    UUID.randomUUID().toString(),
                    accountId,
                    System.currentTimeMillis(),
                    (i + 1) * 100.0
                );

                ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, accountId, tx.toString());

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
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
