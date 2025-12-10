import { Service } from 'typedi';
import { ProducerTestRepository } from '../RepositoryLayer/ProducerTestRepository';

@Service()
class ClientService {
	constructor(private readonly producerTestRepository: ProducerTestRepository) {}

	public testService = async (file_id: string, category: string) => {
		try {
			const producerTest = await this.producerTestRepository.createProducerTest(file_id, category);
			return producerTest;
		} catch (error) {
			throw error instanceof Error ? error : new Error(String(error));
		}
	};
}

export default ClientService;
