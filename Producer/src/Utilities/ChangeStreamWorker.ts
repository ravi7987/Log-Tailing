import fs from 'node:fs';
import path from 'node:path';
import type { ChangeStream, ChangeStreamDocument, ChangeStreamOptions, ResumeToken } from 'mongodb';
import mongoose from 'mongoose';
import { Container } from 'typedi';
import EventBridgeService from '../ServiceLayer/EventBridgeService';

// Store the resume token one directory above dist to avoid bundler cleanup.
const TOKEN_PATH = path.join(__dirname, '../../resume_token.json');

/**
 * Load persisted resume token so that the change stream can resume from the last processed event.
 * Returns null when the file does not exist or the payload is malformed.
 */
const loadResumeToken = (): ResumeToken | null => {
	console.log('[ChangeStreamWorker] Loading resume token from:', TOKEN_PATH);
	if (!fs.existsSync(TOKEN_PATH)) {
		console.log('[ChangeStreamWorker] Resume token file not found, starting fresh');
		return null;
	}
	try {
		const token = JSON.parse(fs.readFileSync(TOKEN_PATH, 'utf8'));
		console.log('[ChangeStreamWorker] Resume token loaded successfully');
		return token;
	} catch (err) {
		// Corrupted token should not block the service; fall back to a cold start.
		console.warn('[ChangeStreamWorker] Failed to load resume token, starting fresh:', err);
		return null;
	}
};

/**
 * Persist the latest resume token so that we can continue after crashes or restarts.
 * Any serialization failure is allowed to bubble up because the stream can not safely continue.
 */
const saveResumeToken = (token: ResumeToken) => {
	try {
		fs.writeFileSync(TOKEN_PATH, JSON.stringify(token), 'utf8');
		console.log('[ChangeStreamWorker] Resume token saved successfully');
	} catch (err) {
		console.error('[ChangeStreamWorker] Failed to save resume token:', err);
		throw err;
	}
};

/**
 * Centralized helper that encapsulates MongoDB change stream lifecycle management.
 * Consumers call `start` once per process; the class handles automatic restarts, graceful shutdown,
 * and persistence of resume tokens behind the scenes.
 */
class ChangeStreamWorker {
	private static changeStream: ChangeStream | null = null;
	private static collectionName: string = 'producer-tests';

	/**
	 * Start watching the provided collection for insert/update/delete operations.
	 * Automatically resumes from a stored token when available.
	 */
	public static start(collection = 'producer-tests') {
		ChangeStreamWorker.collectionName = collection;
		console.log('[ChangeStreamWorker] Starting change stream for collection:', collection);
		const pipeline = [{ $match: { operationType: { $in: ['insert', 'update', 'delete'] } } }];
		console.log('[ChangeStreamWorker] Pipeline configured:', JSON.stringify(pipeline));

		const resumeToken = loadResumeToken();
		const options: ChangeStreamOptions = {
			fullDocument: 'updateLookup', // fetch the latest document snapshot for updates
			...(resumeToken ? { resumeAfter: resumeToken } : {}),
		};
		console.log('[ChangeStreamWorker] Change stream options:', {
			fullDocument: options.fullDocument,
			hasResumeToken: !!resumeToken,
		});

		const db = mongoose.connection;
		console.log('[ChangeStreamWorker] MongoDB connection state:', db.readyState);
		ChangeStreamWorker.changeStream = db.collection(collection).watch(pipeline, options);
		console.log(`[ChangeStreamWorker] Change stream started on '${collection}'...`);

		ChangeStreamWorker.changeStream.on('change', ChangeStreamWorker.handleEvent);
		ChangeStreamWorker.changeStream.on('error', ChangeStreamWorker.handleError);
		ChangeStreamWorker.changeStream.on('end', ChangeStreamWorker.restart);
		console.log('[ChangeStreamWorker] Event listeners attached');

		// Ensure graceful shutdown when the process receives ctrl+c or equivalent termination signal.
		process.on('SIGINT', ChangeStreamWorker.shutdown);
		console.log('[ChangeStreamWorker] SIGINT handler registered');
	}

	/**
	 * Route every change event through a consistent handler.
	 * Delegates to EventBridgeService to transform and publish the event,
	 * and persists the resume token only after successful processing.
	 */
	private static handleEvent(event: ChangeStreamDocument<Record<string, unknown>>) {
		try {
			console.log('[ChangeStreamWorker] Change event received:', {
				operationType: event.operationType,
				documentKey: 'documentKey' in event ? event.documentKey : undefined,
				hasFullDocument: 'fullDocument' in event ? !!event.fullDocument : false,
				resumeToken: event._id,
			});

			// Delegate to EventBridgeService for transformation and Kafka publish
			const bridge = Container.get(EventBridgeService);
			bridge
				.handleChangeStreamEvent(event, ChangeStreamWorker.collectionName)
				.then(() => {
					if (event._id) {
						console.log('[ChangeStreamWorker] Saving resume token after successful processing');
						saveResumeToken(event._id);
					} else {
						console.warn('[ChangeStreamWorker] Event missing resume token (_id)');
					}
				})
				.catch((bridgeError) => {
					console.error('[ChangeStreamWorker] Error in EventBridgeService:', bridgeError);
				});
		} catch (err) {
			console.error('[ChangeStreamWorker] Error handling change event:', err);
			if (err instanceof Error) {
				console.error('[ChangeStreamWorker] Error stack:', err.stack);
			}
		}
	}

	/**
	 * Generic error handler that restarts the watcher after a short delay.
	 * This keeps the producer resilient against transient network outages.
	 */
	private static handleError(err: Error) {
		console.error('[ChangeStreamWorker] Change stream error:', {
			message: err.message,
			name: err.name,
			stack: err.stack,
		});
		console.log('[ChangeStreamWorker] Scheduling restart in 2000ms...');
		setTimeout(() => {
			console.log('[ChangeStreamWorker] Executing scheduled restart...');
			ChangeStreamWorker.restart();
		}, 2000);
	}

	/**
	 * Restart the watcher. This is invoked when MongoDB closes the stream or when we trigger a retry.
	 */
	private static restart() {
		console.warn('[ChangeStreamWorker] Change stream ended. Restarting...');
		ChangeStreamWorker.stop()
			.then(() => {
				console.log('[ChangeStreamWorker] Stream stopped, starting new stream...');
				ChangeStreamWorker.start();
			})
			.catch((err) => {
				console.error('[ChangeStreamWorker] Error during restart:', err);
			});
	}

	/**
	 * Close the existing change stream if there is one.
	 * Safe to call multiple times because the reference is nulled after closing.
	 */
	public static async stop() {
		if (ChangeStreamWorker.changeStream) {
			console.log('[ChangeStreamWorker] Closing change stream...');
			try {
				await ChangeStreamWorker.changeStream.close();
				console.log('[ChangeStreamWorker] Change stream closed successfully');
			} catch (err) {
				console.error('[ChangeStreamWorker] Error closing change stream:', err);
			}
			ChangeStreamWorker.changeStream = null;
		} else {
			console.log('[ChangeStreamWorker] No active change stream to stop');
		}
	}

	/**
	 * Graceful process shutdown hook. Ensures MongoDB cursors are closed before exiting.
	 */
	private static async shutdown() {
		console.log('[ChangeStreamWorker] Shutting down change stream...');
		await ChangeStreamWorker.stop();
		console.log('[ChangeStreamWorker] Shutdown complete, exiting process');
		process.exit(0);
	}
}

export default ChangeStreamWorker;
