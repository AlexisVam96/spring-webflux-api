package com.bolsadeideas.spring_boot_webflux_apirest.app.dao;

import org.springframework.data.mongodb.repository.ReactiveMongoRepository;

import com.bolsadeideas.spring_boot_webflux_apirest.app.documents.Categoria;

public interface CategoriaDao extends ReactiveMongoRepository<Categoria, String>{

}
