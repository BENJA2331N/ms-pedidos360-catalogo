package com.pedidos360.catalog.service;

import com.pedidos360.catalog.dto.ProductRequestDTO;
import com.pedidos360.catalog.dto.ProductResponseDTO;
import com.pedidos360.catalog.dto.StockUpdateDTO;
import com.pedidos360.catalog.exception.InsufficientStockException;
import com.pedidos360.catalog.exception.ProductNotFoundException;
import com.pedidos360.catalog.kafka.dto.InventoryStreamingEventDTO;
import com.pedidos360.catalog.kafka.producer.InventoryKafkaProducer;
import com.pedidos360.catalog.messaging.producer.CatalogStockProducer;
import com.pedidos360.catalog.model.Product;
import com.pedidos360.catalog.repository.ProductRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@Transactional
public class ProductService {

    private final ProductRepository productRepository;
    private final CatalogStockProducer catalogStockProducer;
    private final InventoryKafkaProducer inventoryKafkaProducer;

    public ProductService(ProductRepository productRepository, CatalogStockProducer catalogStockProducer) {
        this(productRepository, catalogStockProducer, null);
    }

    @Autowired
    public ProductService(ProductRepository productRepository,
                          CatalogStockProducer catalogStockProducer,
                          InventoryKafkaProducer inventoryKafkaProducer) {
        this.productRepository = productRepository;
        this.catalogStockProducer = catalogStockProducer;
        this.inventoryKafkaProducer = inventoryKafkaProducer;
    }

    @Transactional(readOnly = true)
    public List<ProductResponseDTO> findAll() {
        return productRepository.findByActivoTrue()
                .stream()
                .map(ProductResponseDTO::fromEntity)
                .toList();
    }

    @Transactional(readOnly = true)
    public ProductResponseDTO findById(Long id) {
        Product product = productRepository.findByIdAndActivoTrue(id)
                .orElseThrow(() -> new ProductNotFoundException(id));
        return ProductResponseDTO.fromEntity(product);
    }

    public ProductResponseDTO create(ProductRequestDTO dto) {
        Product product = new Product();
        product.setNombre(dto.getNombre());
        product.setDescripcion(dto.getDescripcion());
        product.setPrecio(dto.getPrecio());
        product.setStock(dto.getStock());
        product.setActivo(true);

        Product saved = productRepository.save(product);
        emitirEventoKafkaInventario(saved, "ALTA_PRODUCTO", saved.getStock());
        return ProductResponseDTO.fromEntity(saved);
    }

    public ProductResponseDTO update(Long id, ProductRequestDTO dto) {
        Product product = productRepository.findByIdAndActivoTrue(id)
                .orElseThrow(() -> new ProductNotFoundException(id));

        product.setNombre(dto.getNombre());
        product.setDescripcion(dto.getDescripcion());
        product.setPrecio(dto.getPrecio());
        product.setStock(dto.getStock());

        Product updated = productRepository.save(product);
        emitirEventoKafkaInventario(updated, "ACTUALIZACION_PRODUCTO", updated.getStock());
        return ProductResponseDTO.fromEntity(updated);
    }

    public void delete(Long id) {
        Product product = productRepository.findByIdAndActivoTrue(id)
                .orElseThrow(() -> new ProductNotFoundException(id));

        // Soft delete: no borramos el registro físicamente
        product.setActivo(false);
        productRepository.save(product);
        emitirEventoKafkaInventario(product, "BAJA_LOGICA", 0);
    }

    public void decreaseStock(Long id, int cantidad) {
        if (cantidad <= 0) {
            throw new IllegalArgumentException("La cantidad a descontar debe ser mayor a 0");
        }

        Product product = productRepository.findByIdAndActivoTrue(id)
                .orElseThrow(() -> new ProductNotFoundException(id));

        if (product.getStock() - cantidad < 0) {
            throw new InsufficientStockException(id, product.getStock(), cantidad);
        }

        product.setStock(product.getStock() - cantidad);
        Product saved = productRepository.save(product);

        // Evento asíncrono de inventario/stock (desacoplado: no afecta la lógica si RabbitMQ falla)
        catalogStockProducer.publicarEventoStock(new StockUpdateDTO(
                saved.getId(),
                saved.getNombre(),
                cantidad,
                saved.getStock()
        ));

        // Evento de streaming en Apache Kafka (sin alterar RabbitMQ)
        emitirEventoKafkaInventario(saved, "DESCUENTO_STOCK", cantidad);
    }

    private void emitirEventoKafkaInventario(Product product, String tipoMovimiento, Integer cantidadMovida) {
        if (inventoryKafkaProducer != null && product != null && product.getId() != null) {
            inventoryKafkaProducer.publicarEventoInventario(new InventoryStreamingEventDTO(
                    product.getId(),
                    product.getNombre(),
                    tipoMovimiento,
                    cantidadMovida != null ? cantidadMovida : 0,
                    product.getStock() != null ? product.getStock() : 0,
                    "ms-pedidos360-catalogo"
            ));
        }
    }
}
