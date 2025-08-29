package com.bolsadeideas.spring_boot_webflux_apirest.app;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;
import com.bolsadeideas.spring_boot_webflux_apirest.app.handler.ProductoHandler;

import static org.springframework.web.reactive.function.server.RouterFunctions.route;
import static org.springframework.web.reactive.function.server.RequestPredicates.*;

@Configuration
public class RouterFunctionConfig {
	
	@Bean
	public RouterFunction<ServerResponse> routes(ProductoHandler handler){
		return route(GET("/api/v2/productos").or(GET("/api/v3/productos")), request -> handler.list(request))
				.andRoute(GET("/api/v2/productos/{id}"), handler::detail)
				.andRoute(POST("/api/v2/productos"), handler::save)
				.andRoute(PUT("/api/v2/productos/{id}"), handler::update)
				.andRoute(DELETE("/api/v2/productos/{id}"), handler::delete)
				.andRoute(POST("/api/v2/productos/upload/{id}"), handler::upload)
				.andRoute(POST("/api/v2/productos/crear"), handler::saveWithPhoto);
	}
}
