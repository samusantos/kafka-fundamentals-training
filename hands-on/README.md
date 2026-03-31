# Kafka Fundamentals - Hands-on Workshop

## Prerequisites

- Docker and Docker Compose installed
- Java 17+
- Maven 3.8+
- An IDE (IntelliJ IDEA recommended)

---

## Part 1: Start Kafka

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

## Run the producer

```bash
cd hands-on/starter
mvn spring-boot:run -Pproducer
```

## Run the consumer

```bash
cd hands-on/starter
mvn spring-boot:run -Pconsumer
```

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
