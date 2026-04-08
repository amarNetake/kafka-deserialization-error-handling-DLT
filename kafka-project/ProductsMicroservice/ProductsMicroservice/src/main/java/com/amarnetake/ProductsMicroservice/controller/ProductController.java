package com.amarnetake.ProductsMicroservice.controller;



import java.util.Date;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.amarnetake.ProductsMicroservice.model.CreateProductRestModel;
import com.amarnetake.ProductsMicroservice.service.ProductService;

@RestController
@RequestMapping("/products")
public class ProductController {
	
	ProductService productService;
	
	private final Logger LOGGER = LoggerFactory.getLogger(this.getClass());
	@Autowired
	public ProductController(ProductService productService) {
		super();
		this.productService = productService;
	}


	@PostMapping
	public ResponseEntity<Object> createProduct(@RequestBody CreateProductRestModel product){
		String productId;
		try {
			productId = productService.createProduct(product);
		}
		catch(Exception e) {
			LOGGER.error(e.getMessage(), e);
			return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
								 .body(new ErrorMessage(new Date(), e.getMessage(), "/products"));
		}
		
		return ResponseEntity.status(HttpStatus.CREATED).body(productId);
	}
}
