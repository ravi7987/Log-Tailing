import path from 'node:path';
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';

const PROTO_PATH = path.join(__dirname, '../../proto/events.proto');

// gRPC server wrapper responsible for hosting the EventService
class GrpcLoader {
	private static server: grpc.Server | null = null;

	public static async init(port: number = 50051): Promise<void> {
		if (GrpcLoader.server) {
			return;
		}

		const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
			keepCase: true,
			longs: String,
			enums: String,
			defaults: true,
			oneofs: true,
		});

		const protoDescriptor = grpc.loadPackageDefinition(packageDefinition) as unknown as {
			events: {
				EventService: grpc.ServiceClientConstructor;
			};
		};

		const server = new grpc.Server();

		// Temporary no-op implementation; will be wired to EventTransformationService and Kafka later
		server.addService((protoDescriptor.events.EventService as any).service, {
			PublishEvent: (call: grpc.ServerUnaryCall<any, any>, callback: grpc.sendUnaryData<any>) => {
				// For now just log and ACK
				// eslint-disable-next-line no-console
				console.log('[GrpcLoader] Received PublishEvent request:', call.request);
				callback(null, { success: true, message: 'Event received (stub implementation).' });
			},
		});

		const bindAddress = `0.0.0.0:${port}`;

		await new Promise<void>((resolve, reject) => {
			server.bindAsync(bindAddress, grpc.ServerCredentials.createInsecure(), (err, boundPort) => {
				if (err) {
					// eslint-disable-next-line no-console
					console.error('[GrpcLoader] Failed to bind gRPC server:', err);
					return reject(err);
				}
				// eslint-disable-next-line no-console
				console.log(`[GrpcLoader] gRPC server listening on port ${boundPort}`);
				resolve();
			});
		});

		server.start();
		GrpcLoader.server = server;

		process.on('SIGINT', async () => {
			// eslint-disable-next-line no-console
			console.log('[GrpcLoader] Shutting down gRPC server...');
			await GrpcLoader.shutdown();
			process.exit(0);
		});
	}

	public static async shutdown(): Promise<void> {
		if (!GrpcLoader.server) return;

		await new Promise<void>((resolve) => {
			GrpcLoader.server!.tryShutdown((err) => {
				if (err) {
					// eslint-disable-next-line no-console
					console.error('[GrpcLoader] Error during gRPC server shutdown:', err);
				} else {
					// eslint-disable-next-line no-console
					console.log('[GrpcLoader] gRPC server shutdown complete');
				}
				resolve();
			});
		});

		GrpcLoader.server = null;
	}
}

export default GrpcLoader;
