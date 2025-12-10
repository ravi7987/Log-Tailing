import { Service } from 'typedi';
import type * as grpc from '@grpc/grpc-js';
import type { ChangeStreamDocument } from 'mongodb';
import EventTransformationService from './EventTransformationService';
import type { TransformedChangeEvent } from '../CustomTypes/EventTypes';

/**
 * EventGrpcService
 *
 * This service will eventually host business logic for handling gRPC
 * requests and bridging them to Kafka or other messaging systems.
 *
 * For now, it provides a method to handle a single ChangeStreamDocument
 * and return a transformed event, which can be used by the gRPC
 * implementation in GrpcLoader when we wire them together.
 */
@Service()
class EventGrpcService {
	constructor(private readonly transformer: EventTransformationService) {}

	/**
	 * Handle an incoming change stream event and transform it
	 * into the standardized event format.
	 */
	public handleChangeStreamEvent(
		event: ChangeStreamDocument<Record<string, unknown>>,
		collection: string,
		correlationId?: string
	): TransformedChangeEvent {
		return this.transformer.transformToStandardEvent(event, collection, correlationId);
	}

	/**
	 * Placeholder for future gRPC handler integration.
	 * This is where we will accept PublishEvent requests over gRPC,
	 * validate them, and route them into Kafka.
	 */
	public async handleGrpcPublishEvent(
		call: grpc.ServerUnaryCall<any, any>,
		callback: grpc.sendUnaryData<any>
	): Promise<void> {
		try {
			// For now just acknowledge the request and log it.
			// eslint-disable-next-line no-console
			console.log('[EventGrpcService] Received gRPC PublishEvent request:', call.request);

			callback(null, {
				success: true,
				message: 'Event received (EventGrpcService stub).',
			});
		} catch (error) {
			// eslint-disable-next-line no-console
			console.error('[EventGrpcService] Error handling PublishEvent:', error);
			callback(
				{
					name: 'Internal',
					code: 13, // grpc.status.INTERNAL
					message: 'Internal server error while handling PublishEvent',
				} as unknown as grpc.ServiceError,
				null
			);
		}
	}
}

export default EventGrpcService;
