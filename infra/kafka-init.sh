#!/bin/bash
set -e

echo "Waiting for Kafka to be ready..."
cub kafka-ready -b kafka:9092 1 40

echo "Creating topics..."
kafka-topics --bootstrap-server kafka:9092 --list

# Create trip-events topic
kafka-topics --bootstrap-server kafka:9092 \
  --create --if-not-exists \
  --topic trip-events \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=3600000

echo "Topics created:"
kafka-topics --bootstrap-server kafka:9092 --list
