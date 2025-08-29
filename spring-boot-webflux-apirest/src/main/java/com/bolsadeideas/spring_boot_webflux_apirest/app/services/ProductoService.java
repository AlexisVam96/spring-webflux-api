package com.bolsadeideas.spring_boot_webflux_apirest.app.services;

import org.springframework.stereotype.Service;

import com.bolsadeideas.spring_boot_webflux_apirest.app.documents.Categoria;
import com.bolsadeideas.spring_boot_webflux_apirest.app.documents.Producto;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Service
public interface ProductoService {
	
	public Flux<Producto> findAll();
	
	public Flux<Producto> findAllWithNameUpperCase();
	
	public Flux<Producto> findAllWithNameUpperCaseRepeat();
	
	public Mono<Producto> findById(String id);
	
	public Mono<Producto> findByNombre(String nombre);
	
	public Mono<Producto> save(Producto producto);
	
	public Mono<Void> delete(Producto producto);
	
	public Flux<Categoria> findAllCategoria();

	public Mono<Categoria> findCategoriaById(String id);
	
	public Mono<Categoria> saveCategoria(Categoria categoria);
}
