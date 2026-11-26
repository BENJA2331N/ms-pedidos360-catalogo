package com.pedidos360.catalog.kafka.consumer;

import com.pedidos360.catalog.kafka.domain.InventoryStreamingDomainService;
import com.pedidos360.catalog.kafka.dto.InventoryStreamingEventDTO;
import com.pedidos360.catalog.kafka.dto.OrderStreamingEventDTO;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.stream.Collectors;

/**
 * Consumidores Kafka (@KafkaListener) en ms-pedidos360-catalogo sobre ambos tópicos.
 * Separa la recepción/validación de mensajes de la lógica de negocio en {@link InventoryStreamingDomainService}.
 */
@Component
public class CatalogKafkaConsumers {

    private static final Logger log = LoggerFactory.getLogger(CatalogKafkaConsumers.class);

    private final InventoryStreamingDomainService domainService;
    private final Validator validator;

    public CatalogKafkaConsumers(InventoryStreamingDomainService domainService, Validator validator) {
        this.domainService = domainService;
        this.validator = validator;
    }

    @KafkaListener(
            topics = "${app.kafka.topics.inventario-eventos.name:pedidos360.inventario.eventos}",
            groupId = "${app.kafka.groups.alertas-inventario:pedidos360-catalogo-alertas-group}",
            containerFactory = "inventoryKafkaListenerContainerFactory",
            concurrency = "3"
    )
    public void consumirAlertasInventario(
            @Payload(required = false) InventoryStreamingEventDTO dto,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key) {

        log.info("[KAFKA-CATALOG-CONSUMER:ALERTAS] topic={} partition={} offset={} key={} payload={}",
                topic, partition, offset, key != null ? key : "(sin key)", dto);
        validar(dto, "InventoryStreamingEventDTO");
        domainService.evaluarMovimientoInventario(dto);
    }

    @KafkaListener(
            topics = "${app.kafka.topics.ordenes-eventos.name:pedidos360.ordenes.eventos}",
            groupId = "${app.kafka.groups.demanda-ordenes:pedidos360-catalogo-demanda-group}",
            containerFactory = "orderKafkaListenerContainerFactory"
    )
    public void consumirDemandaOrdenes(
            @Payload(required = false) OrderStreamingEventDTO dto,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key) {

        log.info("[KAFKA-CATALOG-CONSUMER:DEMANDA] topic={} partition={} offset={} key={} payload={}",
                topic, partition, offset, key != null ? key : "(sin key)", dto);
        validar(dto, "OrderStreamingEventDTO");
        domainService.registrarDemandaDeOrden(dto);
    }

    @KafkaListener(
            topics = "${app.kafka.topics.inventario-eventos.dlt:pedidos360.inventario.eventos.DLT}",
            groupId = "${app.kafka.groups.dlt:pedidos360-catalogo-dlt-group}",
            containerFactory = "dltKafkaListenerContainerFactory"
    )
    public void registrarMensajeEnDltInventario(
            @Payload(required = false) String rawPayload,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key) {

        log.error("[KAFKA-DLT-INVENTARIO] Mensaje fallido registrado en DLT | topic={} partition={} offset={} key={} payload={}",
                topic, partition, offset, key != null ? key : "(sin key)", rawPayload);
    }

    private <T> void validar(T dto, String tipo) {
        if (dto == null) {
            throw new IllegalArgumentException(tipo + " nulo recibido desde Kafka");
        }
        Set<ConstraintViolation<T>> errores = validator.validate(dto);
        if (!errores.isEmpty()) {
            String detalle = errores.stream()
                    .map(v -> v.getPropertyPath() + ": " + v.getMessage())
                    .collect(Collectors.joining(", "));
            throw new IllegalArgumentException("Payload inválido en " + tipo + " -> " + detalle);
        }
    }
}
