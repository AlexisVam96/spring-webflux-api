package com.bolsadeideas.spring_boot_webflux_apirest.app.dao;

import org.springframework.data.mongodb.repository.ReactiveMongoRepository;

import com.bolsadeideas.spring_boot_webflux_apirest.app.documents.Producto;

import reactor.core.publisher.Mono;

public interface ProductoDao extends ReactiveMongoRepository<Producto, String>{
	
	public Mono<Producto> findByNombre(String nombre);

}
