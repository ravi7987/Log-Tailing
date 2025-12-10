import { Service } from 'typedi';
import type { ChangeStreamDocument } from 'mongodb';
import EventTransformationService from './EventTransformationService';
import type { TransformedChangeEvent, ValidationResult } from '../CustomTypes/EventTypes';
import KafkaProducer from '../Utilities/KafkaProducer';

/**
 * EventBridgeService
 *
 * Orchestrates the flow:
 * MongoDB ChangeStreamDocument -> TransformedChangeEvent -> Kafka
 *
 * Responsibilities:
 * - Transform raw MongoDB events into standardized events
 * - Validate transformed events
 * - Ensure Kafka producer is connected
 * - Publish events to Kafka
 */
@Service()
class EventBridgeService {
	constructor(private readonly transformer: EventTransformationService) {}

	/**
	 * Handle a MongoDB change stream event coming from ChangeStreamWorker.
	 *
	 * This method is intentionally side-effectful: if any step fails,
	 * it throws, allowing the caller to decide whether to persist the
	 * resume token or retry.
	 */
	public async handleChangeStreamEvent(
		event: ChangeStreamDocument<Record<string, unknown>>,
		collection: string
	): Promise<TransformedChangeEvent> {
		// Transform to standardized event
		const transformed = this.transformer.transformToStandardEvent(event, collection);

		// Validate event
		const validation: ValidationResult = this.transformer.validateEvent(transformed);
		if (!validation.valid) {
			// eslint-disable-next-line no-console
			console.warn('[EventBridgeService] Dropping invalid event:', {
				errors: validation.errors,
				eventPreview: {
					operationType: transformed.operationType,
					collection: transformed.collection,
					documentId: transformed.documentId,
				},
			});
			throw new Error(`Transformed event is invalid: ${validation.errors.join(', ')}`);
		}

		// Publish to Kafka
		const producer = KafkaProducer.getInstance();
		await producer.connect();
		await producer.publishEvent(transformed);

		// eslint-disable-next-line no-console
		console.log('[EventBridgeService] Event published to Kafka successfully:', {
			eventId: transformed.metadata.eventId,
			operationType: transformed.operationType,
			documentId: transformed.documentId,
		});

		return transformed;
	}
}

export default EventBridgeService;


