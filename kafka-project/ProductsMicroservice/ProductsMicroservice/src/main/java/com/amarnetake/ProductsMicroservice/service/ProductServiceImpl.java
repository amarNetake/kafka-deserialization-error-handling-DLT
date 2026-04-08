package com.amarnetake.ProductsMicroservice.service;

import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import com.amarnetake.ProductsMicroservice.model.CreateProductRestModel;
import com.amarnetake.core.ProductCreatedEvent;

@Service
public class ProductServiceImpl implements ProductService{
	
	//Designed to send messages or publish events to kafka topic. It is a small wrapper around kafka producer.
	//A message in kafka is a key-value pair. We can specify the data types of keyvalue pair while declaration using generics.
	//In our use case Key datatype is String and Value datatype is ProductCreatedEvent
	KafkaTemplate<String,ProductCreatedEvent> kafkaTemplate; 
	
	
	private final Logger LOGGER = LoggerFactory.getLogger(this.getClass());
	
	@Autowired
	public ProductServiceImpl(KafkaTemplate<String,ProductCreatedEvent> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}



	@Override
	public String createProduct(CreateProductRestModel productRestModel) {
		//So this class shall create product into the database and then publish event to the kafka topic and will return product id as return value
		String productId = java.util.UUID.randomUUID().toString();
		
		//Assume that we persisted this product into the database
		
		//Now let's publish an event to product-created-event-topic
		ProductCreatedEvent productCreatedEvent = new ProductCreatedEvent(productId, productRestModel.getTitle(), 
															productRestModel.getPrice(), 
															productRestModel.getQuantity());
		
		//To publish event to kafka topic we can use a special client provided by spring that is KafkaTemplate
		//kafkaTemplate.send(topic,key,value)-This will send/publish the message "Asynchronously" and will not wait for acknowledgement to proceed
		//There are various other send() options you can explore by typing kafkaTemplate.send() and look at all the options
		CompletableFuture<SendResult<String, ProductCreatedEvent>> future= kafkaTemplate.send("product-created-events-topic", productId, productCreatedEvent); 
		//So, if I send this message "Asynchronously and it fails to be persisted in kafka topic, the client application will not know about it, because in response we anyway are returning product id via http.
		//Ideally I do want to confirm that the message was persisted successfully.
		//CompletableFuture represents a future result of Asynchronous computation. It is used to perform operations asynchronously and then
		//return result of that operation when it is complete. To handle that result when operation is complete we can use whenComplete() method.
		
		//If error happens during above asynchronous operation cannot be catched by client side as this is asynchronous.
		//This error will be captured in future in our Log file but client will receive success message along with productId even before anything happens.
		future.whenComplete((result,exception)->{
			if(exception != null) {
				//Event object likely not persisted in kafka topic
				LOGGER.error("*******************Failed to publish message: %s *******************".formatted(exception.getMessage()));
			}
			else {
				//Event successfully published to kafka topic
				LOGGER.info("*******************Message sent successfully: %s *******************".formatted(result.getRecordMetadata()));
			}
		});
		
		//If you do want to block this operation and do want to complete the asynchronous operation before proceeding further and block it until then
		//future.join(); //This method will block the current thread until future object is complete and returns the result of computation.
		
		LOGGER.info("*******************Returning Product Id*******************");
		return productId;
	}

}
