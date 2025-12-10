import * as Path from 'path';
import Os from 'os';
import * as DotEnv from 'dotenv';
import { existsSync as ExistsSync, promises as FsPromises } from 'fs';
import { AppEnv, AppType } from '../EnumsAndConstants/Configuration';
import { ApplicationConfiguration } from '../CustomTypes/ConfigurationTypes';

/* 
    Access configuration environment file on the basis of operating system platform
    add more tertiary conditions on the basis of OS 
*/

let CONFIG_FILE_PATH = Os.platform() === 'win32' ? Path.join(__dirname, '../../.env') : '/opt/env/ondc-server/.env';

class Config {
	/* static property env will be available to all the instances of the class Config */
	public static env: ApplicationConfiguration;

	/* creates payload to be assigned to the static class member env */
	public static async config(): Promise<ApplicationConfiguration> {
		// const isConfigFileExists = ExistsSync(CONFIG_FILE_PATH);

		// if (!!!isConfigFileExists) {
		// 	throw new Error("Config file path does not exists");
		// }

		// DotEnv.config({ path: CONFIG_FILE_PATH });

		const serverPort = process.env.EXPRESS_SERVER_PORT ? parseInt(process.env.EXPRESS_SERVER_PORT) : 4040;
		const dataBase = process.env.DATABASE || '';
		const databaseURL = process.env.DB_URL || '';
		const databaseName = process.env.DB_NAME || '';
		const databaseUser = process.env.DB_USER || '';
		const databasePassword = process.env.DB_PASSWORD || '';
		const applicationEnv = (process.env.APP_ENV as AppEnv) || AppEnv.Dev;
		const applicationType = (process.env.APP_TYPE as AppType) || AppType.Default;
		const kafkaBrokers = (process.env.KAFKA_BROKERS || 'localhost:9092')
			.split(',')
			.map((broker) => broker.trim())
			.filter((broker) => broker.length > 0);
		const kafkaClientId = process.env.KAFKA_CLIENT_ID || 'producer-service';
		const kafkaGroupId = process.env.KAFKA_GROUP_ID || 'consumer-group';
		const kafkaTopicInsert = process.env.KAFKA_TOPIC_INSERT || 'producer-tests.insert';
		const kafkaTopicUpdate = process.env.KAFKA_TOPIC_UPDATE || 'producer-tests.update';
		const kafkaTopicDelete = process.env.KAFKA_TOPIC_DELETE || 'producer-tests.delete';

		return {
			serverPort,
			dataBase,
			databaseURL,
			databaseName,
			databaseUser,
			databasePassword,
			applicationEnv,
			applicationType,
			kafkaBrokers,
			kafkaClientId,
			kafkaGroupId,
			kafkaTopicInsert,
			kafkaTopicUpdate,
			kafkaTopicDelete,
		};
	}

	/* assigns configuration payload to the static property env */
	public static async init(): Promise<void> {
		this.env = await this.config();
	}
}

export default Config;
