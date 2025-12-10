/**
 * Event Types for Change Stream Event Transformation
 * These types represent the standardized format for events that will be
 * published to Kafka and consumed by other microservices.
 */

/**
 * Enumeration of MongoDB change stream operation types
 */
export enum OperationType {
	INSERT = 'insert',
	UPDATE = 'update',
	DELETE = 'delete',
}

/**
 * Metadata associated with each event for tracing and debugging
 */
export interface EventMetadata {
	/** Unique identifier for this event (correlation ID) */
	eventId: string;
	/** Timestamp when the event was created (ISO 8601) */
	timestamp: string;
	/** Source microservice identifier */
	source: string;
	/** Event schema version for compatibility */
	version: string;
	/** Optional correlation ID for distributed tracing */
	correlationId?: string;
	/** Optional parent event ID for event chains */
	parentEventId?: string;
}

/**
 * Update description details for update operations
 */
export interface UpdateDescription {
	/** Fields that were updated */
	updatedFields?: Record<string, unknown>;
	/** Fields that were removed */
	removedFields?: string[];
	/** Array of field names that were truncated */
	truncatedArrays?: Array<{ field: string; newSize: number }>;
}

/**
 * Standardized change event structure
 * This is the transformed format that will be serialized and sent to Kafka
 */
export interface TransformedChangeEvent {
	/** Type of operation (insert, update, delete) */
	operationType: OperationType;
	/** MongoDB collection name where the change occurred */
	collection: string;
	/** Document ID that was affected */
	documentId: string;
	/** Full document snapshot (for insert and update operations) */
	fullDocument?: Record<string, unknown>;
	/** Update description (only for update operations) */
	updateDescription?: UpdateDescription;
	/** MongoDB resume token for this event */
	resumeToken: string;
	/** Event metadata for tracing and debugging */
	metadata: EventMetadata;
}

/**
 * Validation result for transformed events
 */
export interface ValidationResult {
	/** Whether the event is valid */
	valid: boolean;
	/** Array of validation error messages (if any) */
	errors: string[];
}
