package com.amarnetake.ProductsMicroservice.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import com.amarnetake.ProductsMicroservice.model.CreateProductRestModel;
import com.amarnetake.core.ProductCreatedEvent;

@Service
@Primary
public class ProductServiceImpl2Synchronous implements ProductService{

	//Designed to send messages or publish events to kafka topic. It is a small wrapper around kafka producer.
		//A message in kafka is a key-value pair. We can specify the data types of keyvalue pair while declaration using generics.
		//In our use case Key datatype is String and Value datatype is ProductCreatedEvent
		KafkaTemplate<String,ProductCreatedEvent> kafkaTemplate; 
		
		
		private final Logger LOGGER = LoggerFactory.getLogger(this.getClass());
		
		@Autowired
		public ProductServiceImpl2Synchronous(KafkaTemplate<String,ProductCreatedEvent> kafkaTemplate) {
			this.kafkaTemplate = kafkaTemplate;
		}
		
		
		@Override
		public String createProduct(CreateProductRestModel productRestModel) throws Exception{
			//So this class shall create product into the database and then publish event to the kafka topic and will return product id as return value
			String productId = java.util.UUID.randomUUID().toString();
			
			//Assume that we persisted this product into the database
			
			LOGGER.info("*******************Before publishing the Product Created Event*******************");
			//Now let's publish an event/message to product-created-event-topic
			ProductCreatedEvent productCreatedEvent = new ProductCreatedEvent(productId, productRestModel.getTitle(), 
																productRestModel.getPrice(), 
																productRestModel.getQuantity());
			
			//Now here we are publishing message synchronously as we have attached get() method in the end of the chain.
			SendResult<String, ProductCreatedEvent> result= kafkaTemplate.send("product-created-events-topic",
																				productId, 
																				productCreatedEvent).get(); 
			
			//Once we synchronously publish message and collect the acknowledgement response in result variable, we can
			//use it to read from it the Topic Name, Partition number where the message is stored in the topic, offset, and
			//timestamp. This information can be useful for debugging and monitoring purpose.
			//e.g., You can use offset value to track position of record in the topic partition, you can use timestamp to measure
			//latency or throughput of the Producer.
			LOGGER.info("Partition: "+result.getRecordMetadata().partition());
			LOGGER.info("Topic Name: "+result.getRecordMetadata().topic());
			LOGGER.info("Offset: "+result.getRecordMetadata().offset());
			LOGGER.info("Timestamp: "+result.getRecordMetadata().timestamp());
			
			
			
			LOGGER.info("*******************Returning Product Id*******************");
			return productId;
		}
}
