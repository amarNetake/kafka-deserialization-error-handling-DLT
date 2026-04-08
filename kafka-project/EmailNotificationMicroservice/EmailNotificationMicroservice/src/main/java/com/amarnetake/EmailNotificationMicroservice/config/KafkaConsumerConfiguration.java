package com.amarnetake.EmailNotificationMicroservice.config;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import com.amarnetake.core.ProductCreatedEvent;


@Configuration
public class KafkaConsumerConfiguration {

    @Autowired
    Environment environment;

    // Used to read values from application.properties
    // Example: bootstrap servers, group-id, trusted packages etc.


    @Bean
    ConsumerFactory<String, Object> consumerFactory(){

        // This map holds all Kafka consumer configuration properties
        Map<String, Object> config = new HashMap<>();

        // Kafka broker addresses (where Kafka is running)
        // Consumer will connect to these brokers to fetch messages
        config.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            environment.getProperty("spring.kafka.consumer.bootstrap-servers")
        );

        // Deserializer for message KEY
        // Kafka stores data in byte[] → this converts byte[] → String
        config.put(
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class
        );

        // Deserializer for message VALUE
        // Converts JSON → Java Object
        // Here we are using Jackson-based deserialization
//        config.put(
//            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
//            JacksonJsonDeserializer.class
//        );
        
     // To handle deserialization errors safely:
        //
        // Without ErrorHandlingDeserializer:
        // - Deserialization failure throws exception immediately
        // - Offset is not committed
        // - Consumer gets stuck in infinite retry loop
        //
        // With ErrorHandlingDeserializer:
        // - It catches deserialization errors
        // - Wraps them instead of crashing the consumer
        //
        // IMPORTANT:
        // - It does NOT itself skip the message or increment offset
        // - Actual behavior (skip / retry / send to DLQ) is controlled by the
        //   Kafka Listener Container's ErrorHandler configuration, i.e., method we defined/created just below in this class which takes the object of this class as an arguement
        //
        // NOTE: ErrorHandlingDeserializer is just a wrapper.
        // We must also configure the actual deserializer (e.g., JacksonJsonDeserializer)
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);


        // Tell ErrorHandlingDeserializer which actual deserializer to use
        config.put(
            ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS,
            JacksonJsonDeserializer.class
        );


        // Tell Jackson which class to map JSON into
        // If message does not match this structure, deserialization will fail
        // and ErrorHandlingDeserializer will capture that failure
        // VALUE_DEFAULT_TYPE is:
        //❌ NOT a validation implies even if you pass a valid JSON but not of type ProductCreatedEvent it will still accept
        // Even if JSON contains some extra fields which are not in ProductCreatedEvent or some fields are missing still it will accept
        //But if Json contains key x then the type of key and the type of it's value must match to the type defined in ProductCreatedEvent.
        config.put(
            JacksonJsonDeserializer.VALUE_DEFAULT_TYPE,
            ProductCreatedEvent.class
        );
        
        // Security: restrict which packages are allowed during deserialization
        // Prevents malicious class injection attacks
        config.put(
            JacksonJsonDeserializer.TRUSTED_PACKAGES,
            environment.getProperty("spring.kafka.consumer.properties.spring.json.trusted.packages")
        );

        // Consumer group ID
        // All consumers with same group-id:
        // - share partitions (load balancing)
        // - each message processed only once per group
        config.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            environment.getProperty("spring.kafka.consumer.group-id")
        );

        // ConsumerFactory is responsible for:
        // - creating KafkaConsumer instances
        // - applying all above configs to each consumer
        return new DefaultKafkaConsumerFactory<>(config);
    }


    @Bean
    ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            KafkaTemplate<String, Object> kafkaTemplate) {

        // ============================================================
        // STEP 1: DeadLetterPublishingRecoverer
        // ============================================================
        // This component is responsible for publishing failed messages
        // to a Dead Letter Topic (DLT).
        //
        // WHY KafkaTemplate is needed?
        // - KafkaTemplate is used to PRODUCE messages to Kafka Topic
        // - When a message fails processing, we need to SEND it to another topic (DLT)
        // - DeadLetterPublishingRecoverer internally uses KafkaTemplate to publish that failed record to DLT
        //
        // Default behavior:
        // - Sends message to: <original-topic>-dlt
        // Example:
        // - product-created-events-topic → product-created-events-topic-dlt
        //
        // It also preserves:
        // - original key
        // - original value
        // - headers (including exception details)
        //
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaTemplate);


        // ============================================================
        // STEP 2: BackOff (Retry Strategy)
        // ============================================================
        // Defines:
        // - How many times to retry
        // - Delay between retries
        //
        // FixedBackOff(1000L, 3):
        // - Retry 3 times
        // - Wait 1 second between retries
        //
        // Flow:
        // 1st failure → retry after 1 sec
        // 2nd failure → retry after 1 sec
        // 3rd failure → retry after 1 sec
        // After retries exhausted → send to DLT
        //
        // If you use (0, 0):
        // - No retry
        // - Directly send to DLT
        //
        FixedBackOff backOff = new FixedBackOff(1000L, 3);


        // ============================================================
        // STEP 3: DefaultErrorHandler
        // ============================================================
        // This is the core error handler used by Kafka listener container
        //
        // Responsibilities:
        // - Handles exceptions during message processing
        // - Retries failed messages (based on BackOff)
        // - After retries exhausted → delegates to DeadLetterPublishingRecoverer
        //
        // VERY IMPORTANT:
        // - It does NOT blindly skip messages
        // - It controls retry + recovery behavior
        //
        // OFFSET BEHAVIOR:
        // - On failure → offset is NOT committed
        // - Partition is "rewound" to reprocess the same message
        // - After successful processing OR after sending to DLT → offset moves forward
        //
        DefaultErrorHandler errorHandler =
                new DefaultErrorHandler(recoverer, backOff);


        // ============================================================
        // 🧠 STEP 4: Listener Container Factory
        // ============================================================
        // This factory is used internally by @KafkaListener
        // It creates listener containers (threads) that:
        // - Poll messages from Kafka
        // - Deserialize them
        // - Invoke your listener method
        //
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();


        // ============================================================
        // STEP 5: Attach ConsumerFactory
        // ============================================================
        // This tells the container:
        // - How to create Kafka consumers
        // - What configs to use (bootstrap servers, deserializers, group-id etc.)
        //
        factory.setConsumerFactory(consumerFactory);


        // ============================================================
        // STEP 6: Register Error Handler
        // ============================================================
        // This is CRITICAL
        //
        // If any exception occurs during:
        // - Deserialization (via ErrorHandlingDeserializer)
        // - Business logic inside @KafkaListener
        //
        // Then:
        // - DefaultErrorHandler is invoked
        //
        // Flow:
        // Message consumed
        //   ↓
        // Processing fails
        //   ↓
        // Retry (based on BackOff)
        //   ↓
        // If still fails:
        //   ↓
        // DeadLetterPublishingRecoverer sends message to DLT
        //   ↓
        // Offset is committed → consumer moves forward
        //
        factory.setCommonErrorHandler(errorHandler);


        // ============================================================
        // STEP 7: Concurrency (Optional but important)
        // ============================================================
        // You can control number of parallel threads
        // Example:
        // factory.setConcurrency(3);
        //
        // Meaning:
        // - 3 threads consuming in parallel
        // - Max = number of partitions
        //


        // ============================================================
        // FINAL RESULT
        // ============================================================
        // - Consumer will NOT get stuck in infinite loop
        // - Failed messages will NOT be lost
        // - They will be:
        //     → retried
        //     → then sent to DLT
        // - System becomes:
        //     → fault tolerant
        //     → observable
        //     → production ready
        //
        return factory;
    }
 
    @Bean
    KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory){

        // ============================================================
        // 🧠 WHAT IS KafkaTemplate?
        // ============================================================
        // KafkaTemplate is a high-level abstraction over Kafka Producer.
        // It simplifies sending messages to Kafka topics.
        //
        // Instead of manually creating KafkaProducer and managing:
        // - connections
        // - serialization
        // - retries
        //
        // We use KafkaTemplate which provides:
        // - send() methods
        // - async publishing
        // - callback support (success/failure)
        //
        // ============================================================
        // 🧠 WHY DO WE NEED IT HERE?
        // ============================================================
        // In our case, KafkaTemplate is used by:
        // → DeadLetterPublishingRecoverer
        //
        // Flow:
        // Consumer fails → ErrorHandler → Recoverer → KafkaTemplate → DLT
        //
        // So KafkaTemplate acts as a PRODUCER to publish failed messages
        // into Dead Letter Topic (DLT)
        //
        // ============================================================
        // 🧠 WHY ProducerFactory IS REQUIRED?
        // ============================================================
        // KafkaTemplate internally needs a KafkaProducer instance.
        // ProducerFactory is responsible for:
        // - creating KafkaProducer instances
        // - applying all producer configurations
        //
        // So KafkaTemplate uses ProducerFactory to:
        // → get producer → send message to Kafka (DLT)
        //
        return new KafkaTemplate<>(producerFactory);
    }



    @Bean
    ProducerFactory<String, Object> producerFactory(){

        // ============================================================
        // 🧠 PURPOSE OF ProducerFactory
        // ============================================================
        // Responsible for creating KafkaProducer instances with given configs
        //
        // Every time KafkaTemplate needs a producer,
        // it uses this factory to create/configure it
        //

        Map<String, Object> config = new HashMap<>();


        // ============================================================
        // 🧠 BOOTSTRAP SERVERS
        // ============================================================
        // Kafka broker addresses to which producer connects
        //
        // ⚠️ BEST PRACTICE:
        // - Use spring.kafka.producer.bootstrap-servers
        // - Not consumer config (even though it may work)
        //
        config.put(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            environment.getProperty("spring.kafka.consumer.bootstrap-servers")
            // Better:
            // environment.getProperty("spring.kafka.producer.bootstrap-servers")
        );


        // ============================================================
        // 🧠 KEY SERIALIZER
        // ============================================================
        // Converts message key → byte[]
        //
        // Here:
        // - Key is String → converted using StringSerializer
        //
        config.put(
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class
        );


        // ============================================================
        // 🧠 VALUE SERIALIZER
        // ============================================================
        // Converts Java Object → JSON → byte[]
        //
        // Since we are sending failed messages (objects) to DLT,
        // we need JSON serialization
        //
        // JacksonJsonSerializer:
        // - Converts Java object → JSON
        //
        config.put(
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            JacksonJsonSerializer.class
        );


        // ============================================================
        // 🧠 OPTIONAL BUT IMPORTANT (PRODUCTION SETTINGS)
        // ============================================================

        // Reliability: wait for all replicas to acknowledge
        // config.put(ProducerConfig.ACKS_CONFIG, "all");

        // Retry sending message if failure occurs
        // config.put(ProducerConfig.RETRIES_CONFIG, 3);

        // Ensure idempotent producer (no duplicate messages)
        // config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);


        // ============================================================
        // 🧠 RETURN FACTORY
        // ============================================================
        // This factory will be used by KafkaTemplate
        // to create producers for sending messages (DLT)
        //
        return new DefaultKafkaProducerFactory<>(config);
    }
}