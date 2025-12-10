import { Service } from 'typedi';
import producerTestModel from '../Schemas/ProducerTestSchema';

@Service()
export class ProducerTestRepository {
	constructor() {}

	public createProducerTest = async (file_id: string, category: string) => {
		try {
			const producerTest = await producerTestModel.create({ file_id, category });
			console.log('producerTest', producerTest);
			return producerTest;
		} catch (error) {
			throw error instanceof Error ? error : new Error(String(error));
		}
	};
}
