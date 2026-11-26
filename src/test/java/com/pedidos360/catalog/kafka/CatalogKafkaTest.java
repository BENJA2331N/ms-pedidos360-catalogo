package com.pedidos360.catalog.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.catalog.kafka.consumer.CatalogKafkaConsumers;
import com.pedidos360.catalog.kafka.domain.InventoryStreamingDomainService;
import com.pedidos360.catalog.kafka.dto.InventoryStreamingEventDTO;
import com.pedidos360.catalog.kafka.dto.OrderStreamingEventDTO;
import com.pedidos360.catalog.kafka.producer.InventoryKafkaProducer;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(CatalogKafkaController.class)
@Import(InventoryStreamingDomainService.class)
class CatalogKafkaTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private InventoryStreamingDomainService domainService;

    @MockBean
    private InventoryKafkaProducer inventoryKafkaProducer;

    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    @Test
    @DisplayName("POST /api/catalog/kafka/inventory valida DTO y publica en Kafka")
    void postValidInventoryEvent() throws Exception {
        InventoryStreamingEventDTO dto = new InventoryStreamingEventDTO(
                1L, "Laptop Dell", "DESCUENTO_STOCK", 2, 3, "test");

        mockMvc.perform(post("/api/catalog/kafka/inventory")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(dto)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.topico").value(CatalogKafkaController.TOPIC_INVENTARIO));

        verify(inventoryKafkaProducer).publicarEventoInventario(any(InventoryStreamingEventDTO.class));
    }

    @Test
    @DisplayName("POST /api/catalog/kafka/inventory rechaza DTO inválido con 400")
    void postInvalidInventoryEventReturns400() throws Exception {
        InventoryStreamingEventDTO invalid = new InventoryStreamingEventDTO();

        mockMvc.perform(post("/api/catalog/kafka/inventory")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalid)))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(inventoryKafkaProducer);
    }

    @Test
    @DisplayName("GET /api/catalog/kafka/health responde operativo")
    void healthEndpoint() throws Exception {
        mockMvc.perform(get("/api/catalog/kafka/health"))
                .andExpect(status().isOk())
                .andExpect(content().string("Módulo de Streaming Kafka en Catálogo operativo"));
    }

    @Test
    @DisplayName("Consumidores de catálogo procesan alertas de stock crítico, demanda de órdenes y validan payloads")
    void consumersProcessAlertsAndDemandAndRejectCorrupt() {
        CatalogKafkaConsumers consumers = new CatalogKafkaConsumers(domainService, validator);

        InventoryStreamingEventDTO lowStock = new InventoryStreamingEventDTO(
                4L, "SSD NVMe", "DESCUENTO_STOCK", 3, 2, "test");
        consumers.consumirAlertasInventario(lowStock, CatalogKafkaController.TOPIC_INVENTARIO, 0, 1L, "producto-4");

        OrderStreamingEventDTO orderDto = new OrderStreamingEventDTO();
        orderDto.setEventId(UUID.randomUUID().toString());
        orderDto.setOrderId(22L);
        orderDto.setClienteId("cli-22");
        orderDto.setEstado("CREADO");
        orderDto.setTotal(new BigDecimal("59990"));
        orderDto.setCantidadItems(3);
        orderDto.setTimestamp(Instant.now().toString());
        consumers.consumirDemandaOrdenes(orderDto, "pedidos360.ordenes.eventos", 1, 0L, "orden-22");

        Map<String, Object> metricas = domainService.obtenerMetricasInventario();
        assertTrue(((Number) metricas.get("alertasStockCritico")).longValue() >= 1L);
        assertEquals(3L, ((Number) metricas.get("itemsDemandadosEnOrdenes")).longValue());

        assertThrows(IllegalArgumentException.class, () ->
                consumers.consumirAlertasInventario(new InventoryStreamingEventDTO(),
                        CatalogKafkaController.TOPIC_INVENTARIO, 0, 2L, null));
    }

    @Test
    @DisplayName("InventoryKafkaProducer envía con key por producto y aísla caídas del broker")
    void producerSendsWithProductKeyAndIsolatesErrors() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> template = mock(KafkaTemplate.class);
        when(template.send(anyString(), anyString(), any())).thenReturn(CompletableFuture.completedFuture(null));

        InventoryKafkaProducer producer = new InventoryKafkaProducer(template, CatalogKafkaController.TOPIC_INVENTARIO);
        InventoryStreamingEventDTO dto = new InventoryStreamingEventDTO(
                7L, "Webcam HD", "ALTA_PRODUCTO", 12, 12, "test");

        producer.publicarEventoInventario(dto);
        verify(template).send(eq(CatalogKafkaController.TOPIC_INVENTARIO), eq("producto-7"), eq(dto));

        when(template.send(anyString(), anyString(), any())).thenThrow(new RuntimeException("Kafka down"));
        assertDoesNotThrow(() -> producer.publicarEventoInventario(dto));
    }
}
