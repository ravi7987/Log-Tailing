import { Service } from 'typedi';
import { Request, Response, NextFunction } from 'express';
import ClientService from '../ServiceLayer/ClientServices';

@Service()
class ClientController {
	constructor(private readonly clientService: ClientService) {}

	public testController = async (request: Request, Response: Response) => {
		try {
			const { file_id, category } = request.body;

			if (!file_id || !category) {
				return Response.status(400).json({ message: 'File ID and category are required' });
			}

			const serviceResponse = await this.clientService.testService(file_id, category);

			return Response.status(200).json(serviceResponse);
		} catch (error) {
			return Response.status(500).json({ message: 'Internal server error' });
		}
	};
}

export default ClientController;
