# Kafka Fundamentals Training

A 3-hour training session covering Kafka fundamentals with a theoretical presentation and a hands-on workshop.

## Structure

| Part | Duration | Description |
|------|----------|-------------|
| Theory | 1h30 | Slide-based presentation covering core Kafka concepts |
| Hands-on | 1h30 | Code-along workshop building a producer and consumer |

## Theory Topics

- What is Kafka & why use it
- High Level Architecture (brokers, topics, partitions, offsets, replication)
- Producers (serialization, partitioning, acknowledgments)
- Consumers (deserialization, poll loop, offset management)
- Consumer Groups (partition assignment, rebalancing, scaling)

## Hands-on Workshop

- Setting up Kafka locally with Docker
- Exploring Kafka CLI tools
- Building a Producer in Java
- Building a Consumer in Java
- Experimenting with Consumer Groups

## Getting Started

### Presentation

Open `presentation/index.html` in your browser, or serve it locally:

```bash
cd presentation
python3 -m http.server 8000
# Open http://localhost:8000
```

### Hands-on

See [hands-on/README.md](hands-on/README.md) for the full workshop guide.

## Prerequisites

- Docker and Docker Compose
- Java 17+
- Maven 3.8+
- An IDE (IntelliJ IDEA recommended)
