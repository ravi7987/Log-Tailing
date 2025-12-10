import mongoose, { Schema, SchemaTypes } from 'mongoose';

/*
 *  Schema for storing catalogs as per city and parent category
 */
const producerTestSchema = new Schema(
	{
		file_id: {
			type: String,
			required: true,
		},
		category: {
			type: String,
			required: true,
		},
	},
	{
		versionKey: false,
	}
);

const producerTestModel = mongoose.model('producer-test', producerTestSchema);

export default producerTestModel;
