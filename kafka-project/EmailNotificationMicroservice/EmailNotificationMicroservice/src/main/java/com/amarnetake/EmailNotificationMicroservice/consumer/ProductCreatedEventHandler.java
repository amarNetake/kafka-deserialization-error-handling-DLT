package com.amarnetake.EmailNotificationMicroservice.consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.amarnetake.core.ProductCreatedEvent;

@Component

// @KafkaListener can be placed either on:
// 1. Class level → then multiple methods can handle different payloads using @KafkaHandler
// 2. Method level → simplest and most commonly used approach 
//
// Here we are using CLASS level annotation.
//
// topics = "product-created-events-topic" → this consumer will subscribe to this Kafka topic
// groupId (if not provided here) is picked from application.properties
//
// IMPORTANT:
// - Consumers with same group-id share the load (each partition handled by one consumer)
// - Consumers with different group-id receive ALL messages independently (pub-sub behavior)
//
// Kafka DOES NOT delete messages after consumption.
// Messages are retained for configured retention period (default: 7 days)

@KafkaListener(topics = "product-created-events-topic")
public class ProductCreatedEventHandler {

    private final Logger LOGGER = LoggerFactory.getLogger(this.getClass());

    // @KafkaHandler is used when @KafkaListener is placed at CLASS level
    // Each method handles a specific type of message (based on payload type)
    //
    // Spring Kafka uses message type (from headers or config) to decide which method to call
    //
    // IMPORTANT:
    // - Method is automatically invoked when a message arrives
    // - No manual polling required
    // - Message is deserialized before reaching here (using configured deserializer)

    @KafkaHandler
    public void handle(ProductCreatedEvent productCreatedEvent) {

        // This method is called whenever a new message of type ProductCreatedEvent is received
        //
        // OFFSET:
        // Kafka tracks offset per (consumer-group, topic, partition)
        // After successful processing, offset is committed automatically (by default)
        //
        // ORDER GUARANTEE:
        // - Order is guaranteed within a partition
        // - No guarantee across partitions
        //
        // ERROR HANDLING:
        // - If exception occurs, message can be retried depending on config
        // - Can be sent to Dead Letter Topic (DLT) in production setups
        //
        // BEST PRACTICE:
        // - Keep this method lightweight
        // - Delegate business logic to service layer

        LOGGER.info("Received a new event: {}", productCreatedEvent.getTitle());
    }
}