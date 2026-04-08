package com.amarnetake.ProductsMicroservice.config;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import com.amarnetake.core.ProductCreatedEvent;

@Configuration
public class KafkaConfig {
	
	@Value("${spring.kafka.producer.bootstrap-servers}")
	private String bootstrapServers;
	
	@Value("${spring.kafka.producer.key-serializer}")
	private String keySerializer;
	
	@Value("${spring.kafka.producer.value-serializer}")
	private String valueSerializer;
	
	@Value("${spring.kafka.producer.acks}")
	private String acks;
	
	@Value("${spring.kafka.producer.properties.delivery.timeout.ms}")
	private String deliveryTimeout;
	
	@Value("${spring.kafka.producer.properties.linger.ms}")
	private String linger;
	
	@Value("${spring.kafka.producer.properties.request.timeout.ms}")
	private String requestTimeout;
	
	@Value("${spring.kafka.producer.properties.enable.idempotence}")
	private Boolean idempotence;
	
	@Value("${spring.kafka.producer.properties.max.in.flight.requests.per.connections}")
	private Integer inflightRequests;
	
	@Bean
	Map<String, Object> producerConfigs(){
		Map<String, Object> config = new HashMap<>();
		
		config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, keySerializer);
		config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);
		config.put(ProducerConfig.ACKS_CONFIG, acks);
		config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeout);
		config.put(ProducerConfig.LINGER_MS_CONFIG, linger);
		config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeout);
		config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, idempotence); //Also make sure acks=all and retries > 0(satisfied by default unless set explicitly) and max.in.flights <= 5(is 5 by default which satisfies the requirement)
		config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, inflightRequests);
		
		return config;
	}
	
	//I will create a bean that will create a factory object that will use above ProducerConfig properties to create kafka producer
	@Bean
	ProducerFactory<String, ProductCreatedEvent> producerFactory(){
		//This method will be responsible for creating the ProducerFactory object that will create Kafka producer instances
		return new DefaultKafkaProducerFactory<>(producerConfigs());
	}
	
	
	//Bean for creating KafkaTemplate object which will be used to send messages to kafka topic
	@Bean
	KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate(){
		//This way then we can inject the KafkaTemplate bean into other classes that need to send messages to Kafka topic
		return new KafkaTemplate<String, ProductCreatedEvent>(producerFactory());
	}
	
	@Bean
	NewTopic createTopic() {
		return TopicBuilder.name("product-created-events-topic")
						.partitions(3)
						.replicas(3)  //Replicas number of copy of data/message/event stored of different brokers. 
						.configs(Map.of("min.insync.replicas","2")) //Minimum number of replicas that must acknowledge WRITE operation, 
																	//for any write operation to be considered successful. Slow WRITES, but more reliability
						.build();
	}
}
//Number of replicas should always be less than or equal to number of brokers in your Kafka cluster.
//More the number of replicas better fault-tolerance.
//More the number of replicas more the storage requirement and network traffic increases between brokers.
