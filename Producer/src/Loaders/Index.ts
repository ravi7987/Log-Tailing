import Config from './ConfigLoader';
import ExpressApplication from './ExpressLoader';
import DatabaseLoader from './DatabaseLoader';
import GrpcLoader from './GrpcLoader';

class Application {
	constructor() {}

	private _clearConsole(): void {
		process.stdout.write('\x1B[2J\x1B[0f');
	}

	public async bootstrap() {
		await Config.init();

		ExpressApplication.init();

		await DatabaseLoader.init();

		// Initialize gRPC server (non-blocking)
		GrpcLoader.init().catch((err) => {
			// eslint-disable-next-line no-console
			console.error('[Application] Failed to initialize gRPC server:', err);
		});
	}
}

export default Application;
