import { Service } from 'typedi';
import type { ChangeStreamDocument } from 'mongodb';
import {
	TransformedChangeEvent,
	OperationType,
	EventMetadata,
	UpdateDescription,
	ValidationResult,
} from '../CustomTypes/EventTypes';
import { v4 as uuidv4 } from 'uuid';

/**
 * Service responsible for transforming MongoDB change stream events
 * into a standardized format suitable for distribution via Kafka/gRPC.
 *
 * This service:
 * - Converts MongoDB change stream documents to standardized event format
 * - Enriches events with metadata (timestamps, correlation IDs, etc.)
 * - Validates transformed events
 * - Handles different operation types (insert, update, delete)
 */
@Service()
class EventTransformationService {
	private readonly SOURCE_SERVICE = 'producer-service';
	private readonly EVENT_VERSION = '1.0.0';

	/**
	 * Transform a MongoDB change stream event into a standardized event format.
	 *
	 * @param event - The MongoDB change stream document
	 * @param collection - The collection name where the change occurred
	 * @param correlationId - Optional correlation ID for distributed tracing
	 * @returns The transformed event ready for publishing
	 * @throws Error if the event cannot be transformed
	 */
	public transformToStandardEvent(
		event: ChangeStreamDocument<Record<string, unknown>>,
		collection: string,
		correlationId?: string
	): TransformedChangeEvent {
		console.log('[EventTransformationService] Transforming event:', {
			operationType: event.operationType,
			collection,
			hasDocumentKey: 'documentKey' in event,
		});

		// Extract document ID
		const documentId = this.extractDocumentId(event);
		if (!documentId) {
			throw new Error('Cannot transform event: document ID is missing');
		}

		// Extract resume token
		const resumeToken = this.extractResumeToken(event);
		if (!resumeToken) {
			throw new Error('Cannot transform event: resume token is missing');
		}

		// Map operation type
		const operationType = this.mapOperationType(event.operationType);
		if (!operationType) {
			throw new Error(`Unsupported operation type: ${event.operationType}`);
		}

		// Extract full document (for insert and update operations)
		const fullDocument = this.extractFullDocument(event, operationType);

		// Extract update description (for update operations)
		const updateDescription = this.extractUpdateDescription(event, operationType);

		// Create metadata
		const metadata = this.createMetadata(correlationId);

		// Build transformed event
		const transformedEvent: TransformedChangeEvent = {
			operationType,
			collection,
			documentId,
			resumeToken: JSON.stringify(resumeToken),
			metadata,
			...(fullDocument && { fullDocument }),
			...(updateDescription && { updateDescription }),
		};

		console.log('[EventTransformationService] Event transformed successfully:', {
			eventId: metadata.eventId,
			operationType,
			documentId,
		});

		return transformedEvent;
	}

	/**
	 * Extract document ID from the change stream event.
	 * Handles different event types that may have documentKey in different formats.
	 */
	private extractDocumentId(event: ChangeStreamDocument<Record<string, unknown>>): string | null {
		if ('documentKey' in event && event.documentKey) {
			const docKey = event.documentKey as { _id?: unknown };
			if (docKey._id) {
				return String(docKey._id);
			}
		}

		// Fallback: try to extract from fullDocument
		if ('fullDocument' in event && event.fullDocument) {
			const fullDoc = event.fullDocument as Record<string, unknown>;
			if (fullDoc._id) {
				return String(fullDoc._id);
			}
		}

		return null;
	}

	/**
	 * Extract resume token from the change stream event.
	 * The resume token is stored in the _id field of the event.
	 */
	private extractResumeToken(event: ChangeStreamDocument<Record<string, unknown>>): unknown | null {
		return event._id || null;
	}

	/**
	 * Map MongoDB operation type to our standardized OperationType enum.
	 */
	private mapOperationType(operationType: string): OperationType | null {
		switch (operationType) {
			case 'insert':
				return OperationType.INSERT;
			case 'update':
				return OperationType.UPDATE;
			case 'delete':
				return OperationType.DELETE;
			default:
				return null;
		}
	}

	/**
	 * Extract full document from the event.
	 * Only available for insert and update operations with fullDocument option.
	 */
	private extractFullDocument(
		event: ChangeStreamDocument<Record<string, unknown>>,
		operationType: OperationType
	): Record<string, unknown> | undefined {
		// Full document is typically available for insert and update operations
		if (operationType === OperationType.DELETE) {
			return undefined;
		}

		if ('fullDocument' in event && event.fullDocument) {
			return event.fullDocument as Record<string, unknown>;
		}

		return undefined;
	}

	/**
	 * Extract update description from update events.
	 * Contains information about which fields were modified.
	 */
	private extractUpdateDescription(
		event: ChangeStreamDocument<Record<string, unknown>>,
		operationType: OperationType
	): UpdateDescription | undefined {
		if (operationType !== OperationType.UPDATE) {
			return undefined;
		}

		if ('updateDescription' in event && event.updateDescription) {
			const updateDesc = event.updateDescription as {
				updatedFields?: Record<string, unknown>;
				removedFields?: string[];
				truncatedArrays?: Array<{ field: string; newSize: number }>;
			};

			const description: UpdateDescription = {};

			if (updateDesc.updatedFields) {
				description.updatedFields = updateDesc.updatedFields;
			}

			if (updateDesc.removedFields && updateDesc.removedFields.length > 0) {
				description.removedFields = updateDesc.removedFields;
			}

			if (updateDesc.truncatedArrays && updateDesc.truncatedArrays.length > 0) {
				description.truncatedArrays = updateDesc.truncatedArrays;
			}

			return Object.keys(description).length > 0 ? description : undefined;
		}

		return undefined;
	}

	/**
	 * Create metadata for the event.
	 * Includes event ID, timestamp, source service, version, and optional correlation ID.
	 */
	private createMetadata(correlationId?: string): EventMetadata {
		return {
			eventId: uuidv4(),
			timestamp: new Date().toISOString(),
			source: this.SOURCE_SERVICE,
			version: this.EVENT_VERSION,
			...(correlationId && { correlationId }),
		};
	}

	/**
	 * Validate a transformed event to ensure it meets all requirements.
	 *
	 * @param event - The transformed event to validate
	 * @returns Validation result with errors if any
	 */
	public validateEvent(event: TransformedChangeEvent): ValidationResult {
		const errors: string[] = [];

		// Validate operation type
		if (!Object.values(OperationType).includes(event.operationType)) {
			errors.push(`Invalid operation type: ${event.operationType}`);
		}

		// Validate collection name
		if (!event.collection || event.collection.trim().length === 0) {
			errors.push('Collection name is required');
		}

		// Validate document ID
		if (!event.documentId || event.documentId.trim().length === 0) {
			errors.push('Document ID is required');
		}

		// Validate resume token
		if (!event.resumeToken || event.resumeToken.trim().length === 0) {
			errors.push('Resume token is required');
		}

		// Validate metadata
		if (!event.metadata) {
			errors.push('Metadata is required');
		} else {
			if (!event.metadata.eventId || event.metadata.eventId.trim().length === 0) {
				errors.push('Event ID in metadata is required');
			}
			if (!event.metadata.timestamp) {
				errors.push('Timestamp in metadata is required');
			}
			if (!event.metadata.source || event.metadata.source.trim().length === 0) {
				errors.push('Source in metadata is required');
			}
			if (!event.metadata.version || event.metadata.version.trim().length === 0) {
				errors.push('Version in metadata is required');
			}
		}

		// Validate operation-specific requirements
		if (event.operationType === OperationType.INSERT || event.operationType === OperationType.UPDATE) {
			if (!event.fullDocument) {
				errors.push(`Full document is required for ${event.operationType} operations`);
			}
		}

		if (event.operationType === OperationType.UPDATE) {
			// Update operations should have either fullDocument or updateDescription
			if (!event.fullDocument && !event.updateDescription) {
				errors.push('Update operations require either fullDocument or updateDescription');
			}
		}

		const isValid = errors.length === 0;

		if (!isValid) {
			console.warn('[EventTransformationService] Event validation failed:', {
				eventId: event.metadata?.eventId,
				errors,
			});
		}

		return {
			valid: isValid,
			errors,
		};
	}

	/**
	 * Serialize a transformed event to JSON string.
	 * This is the format that will be sent to Kafka.
	 *
	 * @param event - The transformed event
	 * @returns JSON string representation
	 */
	public serializeEvent(event: TransformedChangeEvent): string {
		try {
			return JSON.stringify(event);
		} catch (error) {
			console.error('[EventTransformationService] Failed to serialize event:', error);
			throw new Error('Failed to serialize event to JSON');
		}
	}

	/**
	 * Deserialize a JSON string back to a transformed event.
	 * Useful for testing and debugging.
	 *
	 * @param jsonString - JSON string representation
	 * @returns Transformed event object
	 */
	public deserializeEvent(jsonString: string): TransformedChangeEvent {
		try {
			const parsed = JSON.parse(jsonString) as TransformedChangeEvent;
			return parsed;
		} catch (error) {
			console.error('[EventTransformationService] Failed to deserialize event:', error);
			throw new Error('Failed to deserialize event from JSON');
		}
	}
}

export default EventTransformationService;
