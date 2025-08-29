package com.bolsadeideas.spring_webflux_client.app;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

import com.bolsadeideas.spring_webflux_client.app.handler.ProductoHandler;

@Configuration
public class RouterConfig {

	@Bean
	public RouterFunction<ServerResponse> rutas(ProductoHandler handler){
		return RouterFunctions.route(RequestPredicates.GET("/api/client"), handler::list)
				.andRoute(RequestPredicates.GET("/api/client/{id}"), handler::viewDetail)
				.andRoute(RequestPredicates.POST("/api/client"), handler::save)
				.andRoute(RequestPredicates.PUT("/api/client/{id}"), handler::update)
				.andRoute(RequestPredicates.DELETE("/api/client/{id}"), handler::delete)
				.andRoute(RequestPredicates.POST("/api/client/upload/{id}"), handler::upload);
	}
}
