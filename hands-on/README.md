# Kafka Fundamentals - Hands-on Workshop

## Prerequisites

- Docker and Docker Compose installed
- Java 17+
- Maven 3.8+
- An IDE (IntelliJ IDEA recommended)

---

## Part 1: Start Kafka (~5 min)

### 1.1 Start the infrastructure

```bash
cd hands-on
docker compose up -d
```

This starts:
- **ZooKeeper** on port 2181
- **Kafka Broker** on port 9092
- **Kafka UI** on port 8080

### 1.2 Verify everything is running

```bash
docker compose ps
```

All three containers should show a `running` status.

Open [http://localhost:8080](http://localhost:8080) in your browser to see the Kafka UI.

---

## Part 2: Kafka CLI Tools (~20 min)

First, open a shell inside the Kafka broker container:

```bash
docker exec -it kafka-training-broker bash
```

### 2.1 Create a topic

```bash
kafka-topics --bootstrap-server localhost:9092 \
  --create --topic transactions --partitions 3 --replication-factor 1
```

### 2.2 List topics

```bash
kafka-topics --bootstrap-server localhost:9092 --list
```

### 2.3 Describe a topic

```bash
kafka-topics --bootstrap-server localhost:9092 --describe --topic transactions
```

Notice the partition count, replication factor, and which broker is the leader for each partition.

### 2.4 Produce messages

Open a **new terminal** and start a console producer:

```bash
docker exec -it kafka-training-broker bash

kafka-console-producer --bootstrap-server localhost:9092 --topic transactions
```

Type a few messages (one per line) and press Enter after each:

```
hello kafka
this is my first message
another message
```

Press `Ctrl+C` to stop.

### 2.5 Consume messages

In another terminal:

```bash
docker exec -it kafka-training-broker bash

kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic transactions --from-beginning
```

You should see all the messages you produced. Press `Ctrl+C` to stop.

### 2.6 Produce with keys

```bash
kafka-console-producer --bootstrap-server localhost:9092 --topic transactions \
  --property parse.key=true --property key.separator=:
```

Type key:value pairs:

```
account-1:payment of 100
account-2:payment of 200
account-1:payment of 300
```

### 2.7 Consume with details

```bash
kafka-console-consumer --bootstrap-server localhost:9092 --topic transactions \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true
```

Notice how messages with the same key go to the same partition.

### 2.8 Consumer Groups via CLI

Start a consumer with a group:

```bash
kafka-console-consumer --bootstrap-server localhost:9092 --topic transactions \
  --group my-first-group --from-beginning
```

After it finishes reading, stop it (`Ctrl+C`) and check the group:

```bash
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group my-first-group
```

Notice the `CURRENT-OFFSET`, `LOG-END-OFFSET`, and `LAG` columns.

> **Tip:** See [cli-cheatsheet.md](cli-cheatsheet.md) for a quick reference of all CLI commands.

---

## Part 3: Build a Producer in Java (~25 min)

We'll build a Kafka producer from scratch using the plain Kafka client API with Spring Boot as the application runner.

### 3.1 Open the starter project

Open the `hands-on/starter` directory in your IDE. It contains:
- `pom.xml` with all required dependencies
- `Transaction.java` model class

### 3.2 Explore the model

Take a look at `src/main/java/com/training/kafka/model/Transaction.java`:

```java
public record Transaction(String id, String accountId, long timestamp, double amount) {
    @Override
    public String toString() {
        return String.format(
            "{\"id\":\"%s\",\"accountId\":\"%s\",\"timestamp\":%d,\"amount\":%.2f}",
            id, accountId, timestamp, amount
        );
    }
}
```

### 3.3 Create the Producer

Create a new file at `src/main/java/com/training/kafka/producer/TransactionProducerApp.java`:

```java
package com.training.kafka.producer;

import com.training.kafka.model.Transaction;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.util.Properties;
import java.util.UUID;

@SpringBootApplication
public class TransactionProducerApp implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(TransactionProducerApp.class);

    public static void main(String[] args) {
        SpringApplication.run(TransactionProducerApp.class, args);
    }

    @Override
    public void run(String... args) {
        // Step 1: Configure the producer
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName());

        // Step 2: Create the producer and send messages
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
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
```

### 3.4 Run the producer

```bash
cd hands-on/starter
mvn spring-boot:run -Pproducer
```

You should see log messages showing which partition and offset each message was sent to.

### 3.5 Verify in Kafka UI

Open [http://localhost:8080](http://localhost:8080) and navigate to the `transactions` topic to see your messages. Notice how messages with the same `accountId` key land in the same partition.

---

## Part 4: Build a Consumer in Java (~25 min)

### 4.1 Create the Consumer

Create a new file at `src/main/java/com/training/kafka/consumer/TransactionConsumerApp.java`:

```java
package com.training.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

@SpringBootApplication
public class TransactionConsumerApp implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(TransactionConsumerApp.class);

    public static void main(String[] args) {
        SpringApplication.run(TransactionConsumerApp.class, args);
    }

    @Override
    public void run(String... args) {
        // Step 1: Configure the consumer
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "transaction-processor");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Step 2: Create the consumer and start polling
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("transactions"));

            log.info("Consumer started. Waiting for messages...");

            while (true) {
                ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    log.info("Received: partition={}, offset={}, key={}, value={}",
                        record.partition(), record.offset(),
                        record.key(), record.value());
                }
            }
        }
    }
}
```

### 4.2 Run the consumer

```bash
cd hands-on/starter
mvn spring-boot:run -Pconsumer
```

The consumer will read all existing messages from the `transactions` topic (because of `auto.offset.reset=earliest`) and then wait for new messages.

### 4.3 Produce more messages

While the consumer is running, open a new terminal and run the producer again:

```bash
cd hands-on/starter
mvn spring-boot:run -Pproducer
```

Watch the consumer terminal — you should see the new messages arriving in real time.

---

## Part 5: Consumer Groups in Action (~15 min)

### 5.1 Delete the topic and recreate it

Let's start fresh to see consumer groups clearly:

```bash
docker exec -it kafka-training-broker bash

kafka-topics --bootstrap-server localhost:9092 --delete --topic transactions

kafka-topics --bootstrap-server localhost:9092 \
  --create --topic transactions --partitions 3 --replication-factor 1
```

### 5.2 Run 3 consumers in the same group

Open **three separate terminals** and run the consumer in each one:

```bash
cd hands-on/starter
mvn spring-boot:run -Pconsumer
```

All three consumers use the same `group.id=transaction-processor`, so Kafka will assign one partition to each consumer.

### 5.3 Produce messages

In another terminal, run the producer:

```bash
cd hands-on/starter
mvn spring-boot:run -Pproducer
```

Observe how messages are distributed across the three consumers. Each consumer only receives messages from its assigned partition(s).

### 5.4 Check consumer group status

```bash
docker exec -it kafka-training-broker bash

kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group transaction-processor
```

You should see each partition assigned to a different consumer.

### 5.5 Kill a consumer

Stop one of the three consumers (`Ctrl+C`). After a few seconds, observe:
- The remaining two consumers will **rebalance**
- One of them will pick up the partition from the dead consumer
- No messages are lost

### 5.6 (Optional) Add a second consumer group

Modify the `GROUP_ID_CONFIG` in your consumer code to `"audit-logger"` and run a single consumer. This second group will receive **all messages independently** from the first group.

---

## Cleanup

Stop all consumers, then tear down the infrastructure:

```bash
cd hands-on
docker compose down
```

---

## Bonus Challenges

If you finish early, try these:

1. **Custom partitioner**: Send all transactions above 1000 to partition 0
2. **Manual commit**: Disable auto-commit and call `commitSync()` after processing each batch
3. **Multiple topics**: Create a second topic and have the producer write to both
4. **Message headers**: Add custom headers to your producer records and read them in the consumer
