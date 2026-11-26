package com.pedidos360.catalog.kafka;

import com.pedidos360.catalog.kafka.domain.InventoryStreamingDomainService;
import com.pedidos360.catalog.kafka.dto.InventoryStreamingEventDTO;
import com.pedidos360.catalog.kafka.producer.InventoryKafkaProducer;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Endpoints REST de streaming y analítica de inventario en ms-pedidos360-catalogo.
 */
@RestController
@RequestMapping("/api/catalog/kafka")
public class CatalogKafkaController {

    public static final String TOPIC_INVENTARIO = "pedidos360.inventario.eventos";

    private final InventoryKafkaProducer inventoryKafkaProducer;
    private final InventoryStreamingDomainService domainService;

    public CatalogKafkaController(InventoryKafkaProducer inventoryKafkaProducer,
                                  InventoryStreamingDomainService domainService) {
        this.inventoryKafkaProducer = inventoryKafkaProducer;
        this.domainService = domainService;
    }

    @PostMapping("/inventory")
    public ResponseEntity<Map<String, Object>> publishInventoryEvent(
            @Valid @RequestBody InventoryStreamingEventDTO dto) {
        inventoryKafkaProducer.publicarEventoInventario(dto);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "mensaje", "Evento DTO de inventario publicado en Kafka",
                "topico", TOPIC_INVENTARIO,
                "evento", dto
        ));
    }

    @GetMapping("/metrics")
    public ResponseEntity<Map<String, Object>> metrics() {
        return ResponseEntity.ok(domainService.obtenerMetricasInventario());
    }

    @GetMapping("/health")
    public String health() {
        return "Módulo de Streaming Kafka en Catálogo operativo";
    }
}
