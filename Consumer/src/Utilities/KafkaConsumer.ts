import { Kafka, logLevel, Consumer, EachMessagePayload } from 'kafkajs';
import Config from '../Loaders/ConfigLoader';

/**
 * Simple Kafka consumer that subscribes to the Producer topics and logs
 * any events it receives. This is meant as a basic example / debugging tool.
 */
class KafkaEventLogger {
	private static consumer: Consumer | null = null;

	public static async start(): Promise<void> {
		// Ensure configuration is loaded
		const { kafkaBrokers, kafkaClientId, kafkaGroupId, kafkaTopicInsert, kafkaTopicUpdate, kafkaTopicDelete } =
			Config.env;

		const kafka = new Kafka({
			clientId: kafkaClientId || 'consumer-service',
			brokers: kafkaBrokers && kafkaBrokers.length > 0 ? kafkaBrokers : ['localhost:9092'],
			logLevel: logLevel.INFO,
		});

		const consumer = kafka.consumer({
			groupId: kafkaGroupId || 'consumer-group',
		});

		await consumer.connect();

		// Subscribe to the same topics Producer uses
		await consumer.subscribe({ topic: kafkaTopicInsert || 'producer-tests.insert', fromBeginning: false });
		await consumer.subscribe({ topic: kafkaTopicUpdate || 'producer-tests.update', fromBeginning: false });
		await consumer.subscribe({ topic: kafkaTopicDelete || 'producer-tests.delete', fromBeginning: false });

		console.log('[KafkaEventLogger] Subscribed to topics:', {
			insert: kafkaTopicInsert,
			update: kafkaTopicUpdate,
			delete: kafkaTopicDelete,
		});

		await consumer.run({
			eachMessage: async ({ topic, partition, message }: EachMessagePayload) => {
				const key = message.key?.toString();
				const value = message.value?.toString();
				const headers =
					message.headers &&
					Object.fromEntries(
						Object.entries(message.headers).map(([k, v]) => [k, v ? v.toString() : undefined])
					);

				console.log('[KafkaEventLogger] Event received from producer:', {
					topic,
					partition,
					key,
					value,
					headers,
				});
			},
		});

		KafkaEventLogger.consumer = consumer;
	}

	public static async stop(): Promise<void> {
		if (!KafkaEventLogger.consumer) return;
		console.log('[KafkaEventLogger] Disconnecting Kafka consumer...');
		await KafkaEventLogger.consumer.disconnect();
		KafkaEventLogger.consumer = null;
	}
}

export default KafkaEventLogger;
