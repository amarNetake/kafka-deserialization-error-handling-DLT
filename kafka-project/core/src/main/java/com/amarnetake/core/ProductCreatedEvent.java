package com.amarnetake.core;

import java.math.BigDecimal;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@AllArgsConstructor
@NoArgsConstructor  
//NoArgsConstructor is needed for de-serialization purpose, because when Kafka producer publishes this event object, it will be
//serialized to byte array and consumer microservice will need to de-serialize this message using the same ProductCreatedEvent class and
//the deserialization process typically requires NoArgsConstructor to create instance of this class before it can populate member variables.
@Getter
@Setter
public class ProductCreatedEvent {
	
	private String productId; 
	private String title;
	private BigDecimal price;
	private Integer quantity;
}
