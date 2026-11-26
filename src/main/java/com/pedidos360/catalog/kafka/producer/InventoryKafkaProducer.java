package com.pedidos360.catalog.kafka.producer;

import com.pedidos360.catalog.kafka.dto.InventoryStreamingEventDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Productor tipado de Apache Kafka en ms-pedidos360-catalogo.
 * Publica eventos de inventario con key = "producto-{id}" hacia pedidos360.inventario.eventos
 * sin afectar la operación en BD ni el flujo paralelo de RabbitMQ si el broker falla.
 */
@Component
public class InventoryKafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(InventoryKafkaProducer.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String inventarioTopic;

    public InventoryKafkaProducer(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${app.kafka.topics.inventario-eventos.name:pedidos360.inventario.eventos}") String inventarioTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.inventarioTopic = inventarioTopic;
    }

    public void publicarEventoInventario(InventoryStreamingEventDTO dto) {
        String key = dto.getProductId() != null ? "producto-" + dto.getProductId() : null;
        try {
            var future = (key != null)
                    ? kafkaTemplate.send(inventarioTopic, key, dto)
                    : kafkaTemplate.send(inventarioTopic, dto);

            if (future != null) {
                future.whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("[KAFKA-CATALOG-PRODUCER] Fallo asíncrono al enviar a {}: {}", inventarioTopic, ex.getMessage());
                    } else if (result != null && result.getRecordMetadata() != null) {
                        log.info("[KAFKA-CATALOG-PRODUCER] Publicado en topic={} partition={} offset={} key={} payload={}",
                                inventarioTopic,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset(),
                                key,
                                dto);
                    }
                });
            }
        } catch (Exception ex) {
            log.error("[KAFKA-CATALOG-PRODUCER] Kafka no disponible para topic={} (catálogo y RabbitMQ siguen operativos): {}",
                    inventarioTopic, ex.getMessage());
        }
    }
}
