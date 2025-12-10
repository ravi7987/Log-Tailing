#!/bin/bash

# Docker commands to spin up Kafka and Zookeeper containers
# Run these commands in order, or use docker-compose.yml (recommended)

# ============================================
# OPTION 1: Individual Docker Run Commands
# ============================================

# Step 1: Create a Docker network (if not exists)
docker network create kafka-network 2>/dev/null || echo "Network already exists"

# Step 2: Start Zookeeper container
docker run -d \
  --name kafka-zookeeper \
  --network kafka-network \
  -p 2181:2181 \
  -e ZOOKEEPER_CLIENT_PORT=2181 \
  -e ZOOKEEPER_TICK_TIME=2000 \
  confluentinc/cp-zookeeper:latest

# Wait for Zookeeper to be ready (optional, but recommended)
echo "Waiting for Zookeeper to start..."
sleep 10

# Step 3: Start Kafka container
docker run -d \
  --name kafka-broker \
  --network kafka-network \
  -p 9092:9092 \
  -p 9093:9093 \
  -e KAFKA_BROKER_ID=1 \
  -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://kafka:9093 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT_INTERNAL \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
  confluentinc/cp-kafka:latest

echo "Kafka and Zookeeper containers started!"
echo "Zookeeper: localhost:2181"
echo "Kafka: localhost:9092"

# ============================================
# OPTION 2: Using Docker Compose (Recommended)
# ============================================
# Simply run: docker-compose up -d
# Or: docker compose up -d (for newer Docker versions)

# ============================================
# Useful Management Commands
# ============================================

# View running containers
# docker ps

# View logs
# docker logs kafka-broker
# docker logs kafka-zookeeper

# Stop containers
# docker stop kafka-broker kafka-zookeeper

# Remove containers
# docker rm kafka-broker kafka-zookeeper

# Stop and remove containers (cleanup)
# docker stop kafka-broker kafka-zookeeper && docker rm kafka-broker kafka-zookeeper

# Using docker-compose:
# docker-compose down

