# Kafka CLI Cheatsheet

All commands below assume you are inside the Kafka broker container:

```bash
docker exec -it kafka-training-broker bash
```

## Topics

```bash
# Create a topic
kafka-topics --bootstrap-server localhost:9092 \
  --create --topic my-topic --partitions 3 --replication-factor 1

# List all topics
kafka-topics --bootstrap-server localhost:9092 --list

# Describe a topic
kafka-topics --bootstrap-server localhost:9092 --describe --topic my-topic

# Delete a topic
kafka-topics --bootstrap-server localhost:9092 --delete --topic my-topic
```

## Console Producer

```bash
# Produce messages (type messages, one per line, Ctrl+C to stop)
kafka-console-producer --bootstrap-server localhost:9092 --topic my-topic

# Produce with keys (key and value separated by ":")
kafka-console-producer --bootstrap-server localhost:9092 --topic my-topic \
  --property parse.key=true --property key.separator=:
```

## Console Consumer

```bash
# Consume new messages
kafka-console-consumer --bootstrap-server localhost:9092 --topic my-topic

# Consume from the beginning
kafka-console-consumer --bootstrap-server localhost:9092 --topic my-topic \
  --from-beginning

# Consume showing key, value, partition, and offset
kafka-console-consumer --bootstrap-server localhost:9092 --topic my-topic \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true

# Consume with a specific consumer group
kafka-console-consumer --bootstrap-server localhost:9092 --topic my-topic \
  --group my-group
```

## Consumer Groups

```bash
# List all consumer groups
kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Describe a consumer group (shows lag, offsets, partition assignment)
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group my-group

# Reset offsets to earliest
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group my-group --topic my-topic \
  --reset-offsets --to-earliest --execute
```

## Topic Configuration

```bash
# View topic configuration
kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name my-topic --describe

# Set retention to 1 hour
kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name my-topic \
  --alter --add-config retention.ms=3600000
```
