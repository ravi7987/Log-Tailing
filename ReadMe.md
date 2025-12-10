# Log Tailing Project - Comprehensive Documentation

## Table of Contents

1. [Project Overview](#project-overview)
2. [Architecture & Design Principles](#architecture--design-principles)
3. [MongoDB Change Streams](#mongodb-change-streams)
4. [Apache Kafka Message Queue](#apache-kafka-message-queue)
5. [Loose Coupling Architecture](#loose-coupling-architecture)
6. [System Components](#system-components)
7. [Event Flow & Data Pipeline](#event-flow--data-pipeline)
8. [Technology Stack](#technology-stack)
9. [Setup & Installation](#setup--installation)
10. [Usage Guide](#usage-guide)
11. [Error Handling & Resilience](#error-handling--resilience)
12. [Future Enhancements](#future-enhancements)

---

## Project Overview

The **Log Tailing Project** is a microservices-based event-driven system that demonstrates real-time data synchronization and event distribution using MongoDB Change Streams and Apache Kafka. The project showcases how to build loosely coupled microservices that communicate asynchronously through a message queue, enabling scalable and resilient distributed systems.

### Key Objectives

- **Real-time Event Capture**: Monitor MongoDB database changes in real-time using Change Streams
- **Event Distribution**: Distribute database change events to multiple consumers via Kafka
- **Loose Coupling**: Decouple Producer and Consumer microservices through asynchronous messaging
- **Scalability**: Enable horizontal scaling of consumers without affecting the producer
- **Resilience**: Handle failures gracefully with retry mechanisms and resume tokens

### Use Cases

- Real-time data replication across microservices
- Event sourcing and CQRS patterns
- Audit logging and change tracking
- Data synchronization between services
- Real-time analytics and monitoring

---

## Architecture & Design Principles

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Producer Microservice                        │
│                                                                 │
│  ┌──────────────────┐         ┌──────────────────────────┐    │
│  │ MongoDB          │────────▶│ ChangeStreamWorker       │    │
│  │ Database         │         │ (Event Listener)         │    │
│  └──────────────────┘         └──────────────────────────┘    │
│                                        │                        │
│                                        ▼                        │
│                              ┌──────────────────────────┐    │
│                              │ EventTransformationService│    │
│                              │ (Standardize Events)      │    │
│                              └──────────────────────────┘    │
│                                        │                        │
│                                        ▼                        │
│                              ┌──────────────────────────┐    │
│                              │ EventBridgeService       │    │
│                              │ (Orchestration Layer)    │    │
│                              └──────────────────────────┘    │
│                                        │                        │
│                                        ▼                        │
│                              ┌──────────────────────────┐    │
│                              │ KafkaProducer            │    │
│                              │ (Message Publisher)      │    │
│                              └──────────────────────────┘    │
└─────────────────────────────────────────────────────────────────┘
                                        │
                                        │ Kafka Topics
                                        │ (producer-tests.insert)
                                        │ (producer-tests.update)
                                        │ (producer-tests.delete)
                                        ▼
┌─────────────────────────────────────────────────────────────────┐
│                         Kafka Cluster                           │
│                                                                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │ Topic:       │  │ Topic:       │  │ Topic:       │         │
│  │ inserts      │  │ updates      │  │ deletes      │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└─────────────────────────────────────────────────────────────────┘
                                        │
                                        │ Kafka Consumers
                                        ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Consumer Microservices                        │
│                                                                 │
│  ┌──────────────────┐         ┌──────────────────────────┐    │
│  │ KafkaConsumer    │────────▶│ Event Logger / Handler   │    │
│  │ (Event Subscriber)│         │ (Business Logic)         │    │
│  └──────────────────┘         └──────────────────────────┘    │
└─────────────────────────────────────────────────────────────────┘
```

### Design Principles

1. **Event-Driven Architecture**: Services communicate through events rather than direct API calls
2. **Separation of Concerns**: Each microservice has a single, well-defined responsibility
3. **Asynchronous Communication**: Non-blocking message passing via Kafka
4. **Fault Tolerance**: Resume tokens ensure no event loss during failures
5. **Scalability**: Multiple consumers can process events independently
6. **Observability**: Comprehensive logging at every stage of event processing

---

## MongoDB Change Streams

### What are Change Streams?

MongoDB Change Streams provide a real-time stream of data changes (inserts, updates, deletes) occurring in a MongoDB database. They allow applications to react to database changes immediately without polling, similar to database triggers but at the application level.

### Key Features

- **Real-time Notifications**: Instant alerts when documents are modified
- **Resume Tokens**: Ability to resume from a specific point after disconnection
- **Filtering**: Pipeline-based filtering to watch specific collections or operations
- **Full Document Snapshots**: Option to retrieve complete document state for updates

### How Change Streams Work in This Project

#### 1. Change Stream Initialization

The `ChangeStreamWorker` class initializes a change stream on the `producer-tests` collection:

```typescript
const pipeline = [{ $match: { operationType: { $in: ['insert', 'update', 'delete'] } } }];
const options = {
  fullDocument: 'updateLookup', // Fetch complete document for updates
  resumeAfter: resumeToken      // Resume from last processed event
};
const changeStream = db.collection('producer-tests').watch(pipeline, options);
```

#### 2. Event Listening

The change stream emits events whenever a document is:
- **Inserted**: New document added to the collection
- **Updated**: Existing document modified
- **Deleted**: Document removed from the collection

#### 3. Resume Token Management

**Resume tokens** are MongoDB's mechanism for resuming change streams from a specific point:

- **Purpose**: Ensure no events are lost if the service crashes or restarts
- **Storage**: Persisted to `resume_token.json` after each successful event processing
- **Recovery**: On restart, the service loads the last resume token and continues from that point
- **Guarantee**: Events are only marked as processed after successful Kafka publishing

#### 4. Event Structure

Each change stream event contains:

```typescript
{
  _id: ResumeToken,              // Unique identifier for resuming
  operationType: 'insert' | 'update' | 'delete',
  documentKey: { _id: ObjectId }, // Document identifier
  fullDocument: {...},            // Complete document (for insert/update)
  updateDescription: {...},       // Changes made (for update)
  ns: { db: 'db', coll: 'collection' }
}
```

### Benefits of Change Streams

1. **Real-time Processing**: No polling overhead, immediate event delivery
2. **Efficiency**: Only processes actual changes, not full table scans
3. **Reliability**: Resume tokens ensure continuity across restarts
4. **Flexibility**: Pipeline-based filtering allows watching specific operations

---

## Apache Kafka Message Queue

### What is Apache Kafka?

Apache Kafka is a distributed event streaming platform designed for high-throughput, fault-tolerant, real-time data pipelines. It acts as a message broker that decouples producers and consumers.

### Key Concepts

#### 1. Topics

**Topics** are categories or feeds to which records are published. In this project:

- `producer-tests.insert`: Events for document insertions
- `producer-tests.update`: Events for document updates
- `producer-tests.delete`: Events for document deletions

**Why Separate Topics?**
- Allows consumers to subscribe only to relevant events
- Enables different processing logic per operation type
- Improves scalability and resource utilization

#### 2. Producers

**Producers** publish messages to Kafka topics. The `KafkaProducer` class:

- Connects to Kafka brokers
- Serializes events to JSON
- Publishes messages with document ID as the key (for partitioning)
- Adds metadata headers (eventId, operationType, source, version)

#### 3. Consumers

**Consumers** subscribe to topics and process messages. The `KafkaConsumer` class:

- Subscribes to multiple topics
- Processes messages asynchronously
- Maintains consumer group for load balancing
- Logs events for demonstration purposes

#### 4. Consumer Groups

**Consumer Groups** enable parallel processing:

- Multiple consumers in the same group share the workload
- Each partition is consumed by only one consumer in a group
- Enables horizontal scaling of consumers

### How Kafka Enables Loose Coupling

1. **Asynchronous Communication**: Producers don't wait for consumers
2. **Decoupling**: Services don't need to know about each other
3. **Buffering**: Kafka stores messages, allowing consumers to process at their own pace
4. **Scalability**: Add more consumers without modifying producers
5. **Fault Tolerance**: Messages persist even if consumers are temporarily unavailable

### Message Structure

Each Kafka message contains:

```typescript
{
  key: documentId,           // Used for partitioning
  value: JSON.stringify(transformedEvent), // Serialized event
  headers: {
    eventId: 'uuid',
    operationType: 'insert',
    source: 'producer-service',
    version: '1.0.0'
  }
}
```

---

## Loose Coupling Architecture

### What is Loose Coupling?

**Loose coupling** refers to a design approach where components have minimal dependencies on each other, enabling independent development, deployment, and scaling.

### How Loose Coupling is Achieved

#### 1. Event-Driven Communication

**Traditional Tight Coupling:**
```
Producer Service ──HTTP Request──▶ Consumer Service
     │                                  │
     └── Waits for Response ───────────┘
```

**Event-Driven Loose Coupling:**
```
Producer Service ──Publish Event──▶ Kafka ──Consume Event──▶ Consumer Service
     │                                                          │
     └── Continues immediately ────────────────────────────────┘
```

#### 2. No Direct Dependencies

- **Producer** doesn't know about Consumer services
- **Consumer** doesn't know about Producer implementation
- Both communicate only through Kafka topics
- Services can be developed, deployed, and scaled independently

#### 3. Asynchronous Processing

- Producer publishes events and continues immediately
- Consumer processes events at its own pace
- No blocking calls or synchronous waiting
- Services operate independently

#### 4. Message Contract

Services agree on:
- **Topic names**: Where events are published
- **Message format**: Standardized event structure
- **Schema versioning**: Backward compatibility

But NOT on:
- Implementation details
- Deployment schedules
- Technology stack (can use different languages/frameworks)

### Benefits of This Architecture

1. **Independent Development**: Teams can work on services separately
2. **Independent Deployment**: Deploy services without coordinating with others
3. **Horizontal Scaling**: Scale consumers independently based on load
4. **Fault Isolation**: Failure in one service doesn't cascade to others
5. **Technology Flexibility**: Services can use different technologies
6. **Easy Testing**: Mock Kafka for testing without real services

### Example: Adding a New Consumer

To add a new consumer service:

1. **No changes needed** in Producer service
2. **Simply subscribe** to Kafka topics
3. **Process events** according to your business logic
4. **Deploy independently** without affecting other services

This demonstrates true loose coupling!

---

## System Components

### Producer Microservice

#### 1. ChangeStreamWorker (`src/Utilities/ChangeStreamWorker.ts`)

**Responsibility**: Monitor MongoDB collection for changes

**Key Features**:
- Initializes MongoDB change stream
- Handles resume token persistence
- Routes events to EventBridgeService
- Manages stream lifecycle (start, stop, restart)
- Error handling and automatic recovery

**Key Methods**:
- `start(collection)`: Initialize change stream
- `handleEvent(event)`: Process incoming change events
- `handleError(err)`: Handle stream errors with retry
- `restart()`: Restart stream after disconnection

#### 2. EventTransformationService (`src/ServiceLayer/EventTransformationService.ts`)

**Responsibility**: Transform MongoDB events to standardized format

**Key Features**:
- Converts `ChangeStreamDocument` to `TransformedChangeEvent`
- Enriches events with metadata (eventId, timestamp, source, version)
- Validates transformed events
- Handles different operation types (insert, update, delete)

**Transformation Process**:
1. Extract document ID and resume token
2. Map MongoDB operation type to standardized enum
3. Extract full document (for insert/update)
4. Extract update description (for update)
5. Create metadata with UUID and timestamps
6. Validate event structure

#### 3. EventBridgeService (`src/ServiceLayer/EventBridgeService.ts`)

**Responsibility**: Orchestrate event flow from ChangeStream to Kafka

**Key Features**:
- Coordinates transformation and publishing
- Validates events before publishing
- Ensures Kafka producer is connected
- Handles errors and throws for retry logic

**Flow**:
```
ChangeStreamDocument → Transform → Validate → Publish to Kafka
```

#### 4. KafkaProducer (`src/Utilities/KafkaProducer.ts`)

**Responsibility**: Publish events to Kafka topics

**Key Features**:
- Singleton pattern for connection reuse
- Automatic connection management
- Topic selection based on operation type
- Message serialization and header management
- Error handling and retry logic

**Publishing Logic**:
- Determines topic from operation type
- Sets document ID as message key (for partitioning)
- Serializes event to JSON
- Adds metadata headers
- Publishes to Kafka

#### 5. gRPC Service (`src/ServiceLayer/EventGrpcService.ts` & `src/Loaders/GrpcLoader.ts`)

**Responsibility**: Provide gRPC interface for event publishing (optional)

**Key Features**:
- Protocol Buffer definitions (`proto/events.proto`)
- gRPC server initialization
- Event service implementation
- Can be used for direct service-to-service communication

### Consumer Microservice

#### 1. KafkaConsumer (`src/Utilities/KafkaConsumer.ts`)

**Responsibility**: Subscribe to Kafka topics and log events

**Key Features**:
- Subscribes to insert, update, and delete topics
- Processes messages asynchronously
- Logs event details (topic, partition, key, value, headers)
- Consumer group management

**Processing Flow**:
```
Kafka Message → Deserialize → Log Event Details
```

### Supporting Components

#### Configuration Management

- **ConfigLoader**: Loads environment variables and configuration
- **ConfigurationTypes**: TypeScript types for configuration
- **Environment Variables**: Kafka brokers, topics, MongoDB connection

#### Event Types (`src/CustomTypes/EventTypes.ts`)

Standardized event structure:
- `TransformedChangeEvent`: Complete event structure
- `OperationType`: Enum for operation types
- `EventMetadata`: Event metadata (ID, timestamp, source, version)
- `UpdateDescription`: Update-specific information
- `ValidationResult`: Validation feedback

---

## Event Flow & Data Pipeline

### Complete Event Journey

#### Step 1: Database Change
```
User/Application → MongoDB → Document Inserted/Updated/Deleted
```

#### Step 2: Change Stream Detection
```
MongoDB Change Stream → ChangeStreamWorker.handleEvent()
```
- Event captured with operation type, document key, full document
- Resume token extracted for persistence

#### Step 3: Event Transformation
```
ChangeStreamDocument → EventTransformationService.transformToStandardEvent()
```
- Document ID extracted
- Operation type mapped to enum
- Full document and update description extracted
- Metadata added (eventId, timestamp, source, version)
- Event validated

#### Step 4: Event Orchestration
```
TransformedChangeEvent → EventBridgeService.handleChangeStreamEvent()
```
- Event validated
- Kafka producer connected
- Event published to Kafka

#### Step 5: Kafka Publishing
```
TransformedChangeEvent → KafkaProducer.publishEvent()
```
- Topic selected based on operation type
- Message serialized to JSON
- Published with document ID as key
- Headers added for metadata

#### Step 6: Kafka Storage
```
Kafka Broker → Topic Partition → Message Stored
```
- Message stored in appropriate topic partition
- Partitioned by document ID (ensures order per document)
- Available for consumption

#### Step 7: Consumer Processing
```
Kafka Topic → KafkaConsumer → Event Logged
```
- Consumer subscribes to topics
- Messages consumed asynchronously
- Events logged with full details

### Event Processing Guarantees

1. **At-Least-Once Delivery**: Events are guaranteed to be delivered, but may be duplicated
2. **Ordering**: Events for the same document are processed in order (via partitioning)
3. **Resume Token**: Resume tokens ensure no events are lost during failures
4. **Validation**: Invalid events are rejected before publishing

### Error Handling Flow

```
Error in Transformation → Event Dropped, Resume Token NOT Saved
Error in Kafka Publishing → Exception Thrown, Resume Token NOT Saved
Error in Consumer → Consumer Retries, Kafka Maintains Offset
```

---

## Technology Stack

### Producer Microservice

- **Runtime**: Node.js with TypeScript
- **Framework**: Express.js (for HTTP endpoints)
- **Database**: MongoDB with Mongoose ODM
- **Change Streams**: MongoDB native change streams
- **Message Queue**: Apache Kafka (via kafkajs)
- **gRPC**: @grpc/grpc-js, @grpc/proto-loader
- **Dependency Injection**: TypeDI
- **Logging**: Console logging (can be upgraded to Winston/Pino)

### Consumer Microservice

- **Runtime**: Node.js with TypeScript
- **Framework**: Express.js
- **Message Queue**: Apache Kafka (via kafkajs)
- **Dependency Injection**: TypeDI

### Infrastructure

- **Message Broker**: Apache Kafka
- **Coordination**: Apache Zookeeper (for Kafka)
- **Containerization**: Docker & Docker Compose
- **Database**: MongoDB

---

## Setup & Installation

### Prerequisites

- Node.js (v16 or higher)
- Docker and Docker Compose
- MongoDB instance (local or remote)
- npm or yarn

### Step 1: Clone and Install Dependencies

```bash
# Navigate to project directory
cd "Log Tailing"

# Install Producer dependencies
cd Producer
npm install

# Install Consumer dependencies
cd ../Consumer
npm install
```

### Step 2: Start Kafka and Zookeeper

```bash
# From project root directory
docker-compose up -d

# Verify containers are running
docker ps
```

Expected output:
```
CONTAINER ID   IMAGE                          STATUS
xxx            confluentinc/cp-kafka:latest   Up
xxx            confluentinc/cp-zookeeper:latest Up
```

### Step 3: Configure Environment Variables

#### Producer `.env` File

Create `Producer/.env`:

```env
# Express Server
EXPRESS_SERVER_PORT=4040

# MongoDB
DATABASE=mongodb
DB_URL=mongodb://localhost:27017
DB_NAME=log_tailing_db
DB_USER=
DB_PASSWORD=

# Kafka Configuration
KAFKA_BROKERS=localhost:9092
KAFKA_CLIENT_ID=producer-service
KAFKA_TOPIC_INSERT=producer-tests.insert
KAFKA_TOPIC_UPDATE=producer-tests.update
KAFKA_TOPIC_DELETE=producer-tests.delete

# Application
APP_ENV=dev
APP_TYPE=default

# gRPC
GRPC_PORT=50051
```

#### Consumer `.env` File

Create `Consumer/.env`:

```env
# Express Server
EXPRESS_SERVER_PORT=4041

# Kafka Configuration
KAFKA_BROKERS=localhost:9092
KAFKA_CLIENT_ID=consumer-service
KAFKA_GROUP_ID=consumer-group
KAFKA_TOPIC_INSERT=producer-tests.insert
KAFKA_TOPIC_UPDATE=producer-tests.update
KAFKA_TOPIC_DELETE=producer-tests.delete

# Application
APP_ENV=dev
APP_TYPE=default
```

### Step 4: Start MongoDB

```bash
# Using Docker
docker run -d --name mongodb -p 27017:27017 mongo:latest

# Or use existing MongoDB instance
```

### Step 5: Start Services

#### Terminal 1: Producer Service

```bash
cd Producer
npm run dev
```

Expected output:
```
[ConfigLoader] Configuration loaded
[ExpressLoader] Express server started on port 4040
[DatabaseLoader] Connection to the database successful
[ChangeStreamWorker] Starting change stream for collection: producer-tests
[GrpcLoader] gRPC server listening on port 50051
```

#### Terminal 2: Consumer Service

```bash
cd Consumer
npm run dev
```

Expected output:
```
[ConfigLoader] Configuration loaded
[ExpressLoader] Express server started on port 4041
[KafkaEventLogger] Subscribed to topics: {...}
```

---

## Usage Guide

### Testing the System

#### 1. Create a Document in MongoDB

Using MongoDB Compass, MongoDB shell, or any MongoDB client:

```javascript
use log_tailing_db
db['producer-tests'].insertOne({
  file_id: 'test-123',
  category: 'example',
  createdAt: new Date()
})
```

#### 2. Observe Producer Logs

You should see in Producer logs:

```
[ChangeStreamWorker] Change event received: { operationType: 'insert', ... }
[EventTransformationService] Transforming event: {...}
[EventBridgeService] Event published to Kafka successfully: {...}
```

#### 3. Observe Consumer Logs

You should see in Consumer logs:

```
[KafkaEventLogger] Event received from producer: {
  topic: 'producer-tests.insert',
  partition: 0,
  key: '...documentId...',
  value: '{...serialized event...}',
  headers: {...}
}
```

### Testing Different Operations

#### Insert Operation

```javascript
db['producer-tests'].insertOne({
  file_id: 'insert-test',
  category: 'test'
})
```

**Expected Flow**:
- ChangeStreamWorker detects insert
- Event transformed with `operationType: INSERT`
- Published to `producer-tests.insert` topic
- Consumer logs the insert event

#### Update Operation

```javascript
db['producer-tests'].updateOne(
  { file_id: 'insert-test' },
  { $set: { category: 'updated' } }
)
```

**Expected Flow**:
- ChangeStreamWorker detects update
- Event transformed with `operationType: UPDATE`
- Includes `updateDescription` with changed fields
- Published to `producer-tests.update` topic
- Consumer logs the update event

#### Delete Operation

```javascript
db['producer-tests'].deleteOne({ file_id: 'insert-test' })
```

**Expected Flow**:
- ChangeStreamWorker detects delete
- Event transformed with `operationType: DELETE`
- Published to `producer-tests.delete` topic
- Consumer logs the delete event

### Verifying Resume Tokens

After processing events, check `Producer/resume_token.json`:

```json
{
  "_data": "...base64-encoded-resume-token..."
}
```

This token ensures the service can resume from the last processed event after restart.

### Monitoring Kafka Topics

Using Kafka CLI tools (if installed):

```bash
# List topics
kafka-topics --bootstrap-server localhost:9092 --list

# Describe topic
kafka-topics --bootstrap-server localhost:9092 --describe --topic producer-tests.insert

# Consume messages (for debugging)
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic producer-tests.insert --from-beginning
```

---

## Error Handling & Resilience

### Producer Error Handling

#### 1. Change Stream Errors

**Scenario**: MongoDB connection lost

**Handling**:
- `handleError()` method catches errors
- Automatically restarts change stream after 2 seconds
- Resume token ensures no events are lost

#### 2. Transformation Errors

**Scenario**: Invalid event structure

**Handling**:
- Event validation fails
- Event dropped, resume token NOT saved
- Error logged, processing continues

#### 3. Kafka Publishing Errors

**Scenario**: Kafka broker unavailable

**Handling**:
- Exception thrown from `publishEvent()`
- Resume token NOT saved
- ChangeStreamWorker can retry on next event
- KafkaJS retries automatically (configurable)

### Consumer Error Handling

#### 1. Kafka Connection Errors

**Scenario**: Kafka broker unavailable

**Handling**:
- Consumer automatically retries connection
- KafkaJS handles reconnection internally
- Messages remain in Kafka until consumed

#### 2. Message Processing Errors

**Scenario**: Error processing a message

**Handling**:
- Error logged
- Consumer continues processing next message
- Can implement dead letter queue for failed messages

### Resilience Features

1. **Resume Tokens**: Ensure no events lost during Producer restarts
2. **Automatic Retries**: KafkaJS retries failed operations
3. **Connection Pooling**: Reuse Kafka connections
4. **Graceful Shutdown**: Proper cleanup on service termination
5. **Health Checks**: Monitor service health (can be extended)

---

## Future Enhancements

### 1. Enhanced Error Handling

- **Dead Letter Queue**: Route failed events to DLQ for manual inspection
- **Circuit Breaker**: Temporarily stop publishing if Kafka is consistently unavailable
- **Retry Policies**: Configurable retry strategies with exponential backoff

### 2. Monitoring & Observability

- **Metrics**: Track events published/consumed per second
- **Distributed Tracing**: Add correlation IDs for request tracing
- **Health Endpoints**: REST endpoints for service health checks
- **Alerting**: Notify on high error rates or consumer lag

### 3. Schema Evolution

- **Schema Registry**: Use Confluent Schema Registry for schema management
- **Versioning**: Support multiple event schema versions
- **Backward Compatibility**: Ensure old consumers can process new events

### 4. Advanced Kafka Features

- **Compression**: Enable message compression (snappy/gzip)
- **Batching**: Batch multiple events before publishing
- **Partitioning Strategy**: Optimize partition count for throughput
- **Replication**: Increase replication factor for production

### 5. Consumer Enhancements

- **Business Logic Processing**: Implement actual business logic instead of just logging
- **Idempotency**: Track processed events to prevent duplicates
- **Batch Processing**: Process multiple events in batches
- **Parallel Processing**: Process events in parallel with worker threads

### 6. Security

- **Kafka Authentication**: SASL/SCRAM authentication
- **TLS Encryption**: Encrypt Kafka communication
- **ACLs**: Access control lists for topic access
- **Data Masking**: Mask sensitive data in events

### 7. Testing

- **Unit Tests**: Test individual components
- **Integration Tests**: Test end-to-end event flow
- **Load Tests**: Test system under high load
- **Chaos Engineering**: Test resilience to failures

---

## Conclusion

The Log Tailing Project demonstrates a production-ready event-driven architecture using MongoDB Change Streams and Apache Kafka. Key achievements:

1. **Real-time Event Processing**: Immediate reaction to database changes
2. **Loose Coupling**: Independent, scalable microservices
3. **Resilience**: Fault-tolerant with resume tokens and retries
4. **Scalability**: Horizontal scaling of consumers
5. **Maintainability**: Clean separation of concerns

This architecture can be extended for various use cases including event sourcing, CQRS, real-time analytics, and distributed data synchronization.

---

## Additional Resources

- [MongoDB Change Streams Documentation](https://docs.mongodb.com/manual/changeStreams/)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [KafkaJS Documentation](https://kafka.js.org/)
- [gRPC Documentation](https://grpc.io/docs/)

---

**Document Version**: 1.0  
**Last Updated**: December 2024  
**Author**: Log Tailing Project Team

