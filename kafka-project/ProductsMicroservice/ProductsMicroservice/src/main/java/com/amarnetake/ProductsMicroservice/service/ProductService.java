package com.amarnetake.ProductsMicroservice.service;

import com.amarnetake.ProductsMicroservice.model.CreateProductRestModel;

public interface ProductService {
	
	public String createProduct(CreateProductRestModel productRestModel) throws Exception;
}
