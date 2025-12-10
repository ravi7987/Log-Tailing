import { Kafka, logLevel, type Producer, type Message } from 'kafkajs';
import Config from '../Loaders/ConfigLoader';
import type { TransformedChangeEvent } from '../CustomTypes/EventTypes';
import { OperationType } from '../CustomTypes/EventTypes';

/**
 * KafkaProducer
 *
 * Thin wrapper around kafkajs Producer that:
 * - Reads configuration from Config.env
 * - Provides convenience methods for publishing TransformedChangeEvent instances
 * - Manages connect / disconnect lifecycle
 */
class KafkaProducer {
	private static instance: KafkaProducer | null = null;
	private kafka: Kafka;
	private producer: Producer;
	private isConnected = false;

	private constructor() {
		const { kafkaBrokers, kafkaClientId } = Config.env;

		this.kafka = new Kafka({
			clientId: kafkaClientId,
			brokers: kafkaBrokers,
			logLevel: logLevel.INFO,
		});

		this.producer = this.kafka.producer();
	}

	/**
	 * Get singleton instance. Assumes Config.init() has already run.
	 */
	public static getInstance(): KafkaProducer {
		if (!KafkaProducer.instance) {
			KafkaProducer.instance = new KafkaProducer();
		}
		return KafkaProducer.instance;
	}

	/**
	 * Connect the underlying Kafka producer.
	 */
	public async connect(): Promise<void> {
		if (this.isConnected) return;

		// eslint-disable-next-line no-console
		console.log('[KafkaProducer] Connecting to Kafka...');
		await this.producer.connect();
		this.isConnected = true;
		// eslint-disable-next-line no-console
		console.log('[KafkaProducer] Connected to Kafka');
	}

	/**
	 * Disconnect the underlying Kafka producer.
	 */
	public async disconnect(): Promise<void> {
		if (!this.isConnected) return;

		// eslint-disable-next-line no-console
		console.log('[KafkaProducer] Disconnecting from Kafka...');
		await this.producer.disconnect();
		this.isConnected = false;
		// eslint-disable-next-line no-console
		console.log('[KafkaProducer] Disconnected from Kafka');
	}

	/**
	 * Publish a single TransformedChangeEvent to the appropriate topic based on operation type.
	 */
	public async publishEvent(event: TransformedChangeEvent): Promise<void> {
		const topic = this.resolveTopic(event.operationType);

		const message: Message = {
			key: event.documentId,
			value: JSON.stringify(event),
			headers: {
				eventId: event.metadata.eventId,
				operationType: event.operationType,
				source: event.metadata.source,
				version: event.metadata.version,
			},
		};

		// eslint-disable-next-line no-console
		console.log('[KafkaProducer] Publishing event to Kafka:', {
			topic,
			key: message.key,
			operationType: event.operationType,
		});

		await this.producer.send({
			topic,
			messages: [message],
		});
	}

	/**
	 * Determine which topic to use based on the operation type.
	 */
	private resolveTopic(operationType: OperationType): string {
		const { kafkaTopicInsert, kafkaTopicUpdate, kafkaTopicDelete } = Config.env;

		switch (operationType) {
			case OperationType.INSERT:
				return kafkaTopicInsert;
			case OperationType.UPDATE:
				return kafkaTopicUpdate;
			case OperationType.DELETE:
				return kafkaTopicDelete;
			default:
				// Fallback to insert topic if we get an unknown type; should not normally happen.
				return kafkaTopicInsert;
		}
	}
}

export default KafkaProducer;
