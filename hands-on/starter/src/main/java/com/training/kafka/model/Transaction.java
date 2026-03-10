package com.training.kafka.model;

public record Transaction(String id, String accountId, long timestamp, double amount) {

    @Override
    public String toString() {
        return String.format(
            "{\"id\":\"%s\",\"accountId\":\"%s\",\"timestamp\":%d,\"amount\":%.2f}",
            id, accountId, timestamp, amount
        );
    }
}
