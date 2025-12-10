import Config from './ConfigLoader';
import ExpressApplication from './ExpressLoader';
import DatabaseLoader from './DatabaseLoader';
import KafkaEventLogger from '../Utilities/KafkaConsumer';

class Application {
	constructor() {}

	private _clearConsole(): void {
		process.stdout.write('\x1B[2J\x1B[0f');
	}

	public async bootstrap() {
		await Config.init();

		ExpressApplication.init();

		await DatabaseLoader.init();

		// Start Kafka consumer to log events from Producer
		KafkaEventLogger.start().catch((err) => {
			// eslint-disable-next-line no-console
			console.error('[Application] Failed to start Kafka event logger:', err);
		});
	}
}

export default Application;
