package com.amarnetake.ProductsMicroservice.model;

import java.math.BigDecimal;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class CreateProductRestModel {
	
	private String title;
	
	private BigDecimal price;
	
	private Integer quantity;
}
