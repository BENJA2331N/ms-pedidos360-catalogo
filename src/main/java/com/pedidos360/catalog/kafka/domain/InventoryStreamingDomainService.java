package com.pedidos360.catalog.kafka.domain;

import com.pedidos360.catalog.kafka.dto.InventoryStreamingEventDTO;
import com.pedidos360.catalog.kafka.dto.OrderStreamingEventDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Servicio de dominio de inventario desacoplado de la infraestructura @KafkaListener.
 * Evalúa alertas de reposición crítica y monitorea la demanda global proveniente de órdenes.
 */
@Service
public class InventoryStreamingDomainService {

    private static final Logger log = LoggerFactory.getLogger(InventoryStreamingDomainService.class);
    private static final int UMBRAL_STOCK_CRITICO = 5;

    private final AtomicLong movimientosProcesados = new AtomicLong(0);
    private final AtomicLong alertasStockCritico = new AtomicLong(0);
    private final AtomicLong itemsDemandadosEnOrdenes = new AtomicLong(0);
    private final Deque<String> alertasRecientes = new ConcurrentLinkedDeque<>();

    public void evaluarMovimientoInventario(InventoryStreamingEventDTO evento) {
        if ("SIMULAR_FALLO_TRANSITORIO".equalsIgnoreCase(evento.getOrigen())) {
            throw new RuntimeException("Fallo transitorio simulado en evaluación de alertas de stock");
        }

        movimientosProcesados.incrementAndGet();
        if (evento.getStockRestante() != null && evento.getStockRestante() < UMBRAL_STOCK_CRITICO) {
            alertasStockCritico.incrementAndGet();
            String alerta = String.format("STOCK CRÍTICO en producto #%d ('%s'): %d unidades tras %s",
                    evento.getProductId(), evento.getProductoNombre(),
                    evento.getStockRestante(), evento.getTipoMovimiento());
            alertasRecientes.addFirst(alerta);
            while (alertasRecientes.size() > 30) {
                alertasRecientes.removeLast();
            }
            log.warn("[DOMINIO-INVENTARIO] {}", alerta);
        } else {
            log.info("[DOMINIO-INVENTARIO] Movimiento registrado | productoId={} mov={} stockRestante={}",
                    evento.getProductId(), evento.getTipoMovimiento(), evento.getStockRestante());
        }
    }

    public void registrarDemandaDeOrden(OrderStreamingEventDTO ordenEvento) {
        if ("CREADO".equalsIgnoreCase(ordenEvento.getEstado()) && ordenEvento.getCantidadItems() != null) {
            long total = itemsDemandadosEnOrdenes.addAndGet(ordenEvento.getCantidadItems());
            log.info("[DOMINIO-DEMANDA] Orden #{} sumó {} líneas de demanda (acumulado={})",
                    ordenEvento.getOrderId(), ordenEvento.getCantidadItems(), total);
        }
    }

    public Map<String, Object> obtenerMetricasInventario() {
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("movimientosProcesados", movimientosProcesados.get());
        res.put("alertasStockCritico", alertasStockCritico.get());
        res.put("itemsDemandadosEnOrdenes", itemsDemandadosEnOrdenes.get());
        res.put("ultimasAlertas", List.copyOf(alertasRecientes));
        return res;
    }
}
