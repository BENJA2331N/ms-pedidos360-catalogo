package com.pedidos360.catalog.kafka.config;

import com.pedidos360.catalog.kafka.dto.InventoryStreamingEventDTO;
import com.pedidos360.catalog.kafka.dto.OrderStreamingEventDTO;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Configuración centralizada de Apache Kafka en ms-pedidos360-catalogo.
 * Declara los parámetros de gobernanza de ambos tópicos, serializers JSON portables,
 * ErrorHandlingDeserializer, reintentos con FixedBackOff y enrutamiento a DLT.
 */
@Configuration
public class KafkaCatalogConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaCatalogConfig.class);

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    @Value("${app.kafka.topics.inventario-eventos.name:pedidos360.inventario.eventos}")
    private String inventarioTopic;

    @Value("${app.kafka.topics.inventario-eventos.dlt:pedidos360.inventario.eventos.DLT}")
    private String inventarioDltTopic;

    @Value("${app.kafka.topics.inventario-eventos.partitions:3}")
    private int inventarioPartitions;

    @Value("${app.kafka.topics.inventario-eventos.replicas:1}")
    private int inventarioReplicas;

    @Value("${app.kafka.topics.inventario-eventos.retention-ms:259200000}")
    private String inventarioRetentionMs;

    @Value("${app.kafka.topics.inventario-eventos.cleanup-policy:compact,delete}")
    private String inventarioCleanupPolicy;

    @Value("${app.kafka.topics.ordenes-eventos.name:pedidos360.ordenes.eventos}")
    private String ordenesTopic;

    @Value("${app.kafka.topics.ordenes-eventos.dlt:pedidos360.ordenes.eventos.DLT}")
    private String ordenesDltTopic;

    @Bean
    public NewTopic catalogInventarioEventosTopic() {
        return TopicBuilder.name(inventarioTopic)
                .partitions(inventarioPartitions)
                .replicas(inventarioReplicas)
                .config(TopicConfig.RETENTION_MS_CONFIG, inventarioRetentionMs)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, inventarioCleanupPolicy)
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.5")
                .build();
    }

    @Bean
    public NewTopic catalogInventarioEventosDltTopic() {
        return TopicBuilder.name(inventarioDltTopic)
                .partitions(inventarioPartitions)
                .replicas(inventarioReplicas)
                .config(TopicConfig.RETENTION_MS_CONFIG, "1209600000")
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .build();
    }

    @Bean
    public NewTopic catalogOrdenesEventosTopic() {
        return TopicBuilder.name(ordenesTopic)
                .partitions(3)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, "604800000")
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1")
                .build();
    }

    @Bean
    public NewTopic catalogOrdenesEventosDltTopic() {
        return TopicBuilder.name(ordenesDltTopic)
                .partitions(3)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, "1209600000")
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .build();
    }

    @Bean
    public ProducerFactory<String, Object> catalogKafkaProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);

        JsonSerializer<Object> jsonSerializer = new JsonSerializer<>();
        jsonSerializer.setAddTypeInfo(false);

        Map<Class<?>, org.apache.kafka.common.serialization.Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(Object.class, jsonSerializer);

        return new DefaultKafkaProducerFactory<>(props, new StringSerializer(), new DelegatingByTypeSerializer(delegates, true));
    }

    @Bean
    public KafkaTemplate<String, Object> catalogKafkaTemplate(ProducerFactory<String, Object> catalogKafkaProducerFactory) {
        return new KafkaTemplate<>(catalogKafkaProducerFactory);
    }

    @Bean
    public CommonErrorHandler catalogKafkaErrorHandler(KafkaTemplate<String, Object> catalogKafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                catalogKafkaTemplate,
                (record, ex) -> {
                    log.error("[KAFKA-DLT-CATALOGO] Desviando mensaje fallido a {}.DLT | partition={} offset={} key={} causa={}",
                            record.topic(), record.partition(), record.offset(), record.key(), ex.getMessage());
                    return new TopicPartition(record.topic() + ".DLT", record.partition());
                }
        );

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2L));
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class, DeserializationException.class);
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("[KAFKA-RETRY-CATALOGO] Reintento #{} en topic={} partition={} offset={} motivo={}",
                        deliveryAttempt, record.topic(), record.partition(), record.offset(), ex.getMessage())
        );
        return errorHandler;
    }

    @Bean
    public ConsumerFactory<String, InventoryStreamingEventDTO> catalogInventoryConsumerFactory() {
        JsonDeserializer<InventoryStreamingEventDTO> jsonDeserializer = new JsonDeserializer<>(InventoryStreamingEventDTO.class, false);
        jsonDeserializer.addTrustedPackages("*");
        ErrorHandlingDeserializer<InventoryStreamingEventDTO> valueDeserializer = new ErrorHandlingDeserializer<>(jsonDeserializer);
        return new DefaultKafkaConsumerFactory<>(baseConsumerConfigs(), new StringDeserializer(), valueDeserializer);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, InventoryStreamingEventDTO> inventoryKafkaListenerContainerFactory(
            ConsumerFactory<String, InventoryStreamingEventDTO> catalogInventoryConsumerFactory,
            CommonErrorHandler catalogKafkaErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, InventoryStreamingEventDTO> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(catalogInventoryConsumerFactory);
        factory.setCommonErrorHandler(catalogKafkaErrorHandler);
        return factory;
    }

    @Bean
    public ConsumerFactory<String, OrderStreamingEventDTO> catalogOrderConsumerFactory() {
        JsonDeserializer<OrderStreamingEventDTO> jsonDeserializer = new JsonDeserializer<>(OrderStreamingEventDTO.class, false);
        jsonDeserializer.addTrustedPackages("*");
        ErrorHandlingDeserializer<OrderStreamingEventDTO> valueDeserializer = new ErrorHandlingDeserializer<>(jsonDeserializer);
        return new DefaultKafkaConsumerFactory<>(baseConsumerConfigs(), new StringDeserializer(), valueDeserializer);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderStreamingEventDTO> orderKafkaListenerContainerFactory(
            ConsumerFactory<String, OrderStreamingEventDTO> catalogOrderConsumerFactory,
            CommonErrorHandler catalogKafkaErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, OrderStreamingEventDTO> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(catalogOrderConsumerFactory);
        factory.setCommonErrorHandler(catalogKafkaErrorHandler);
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> dltKafkaListenerContainerFactory() {
        ConsumerFactory<String, String> dltFactory = new DefaultKafkaConsumerFactory<>(
                baseConsumerConfigs(), new StringDeserializer(), new StringDeserializer());
        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(dltFactory);
        return factory;
    }

    private Map<String, Object> baseConsumerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return props;
    }
}
