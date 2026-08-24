package org.reactivecommons.async.starter.impl.common.rabbit;

import lombok.RequiredArgsConstructor;
import lombok.extern.java.Log;
import org.reactivecommons.api.domain.DomainEventBus;
import org.reactivecommons.async.api.DirectAsyncGateway;
import org.reactivecommons.async.commons.converters.json.ObjectMapperSupplier;
import org.reactivecommons.async.rabbit.ConnectionFactoryCustomizer;
import org.reactivecommons.async.rabbit.RabbitMQBrokerProviderFactory;
import org.reactivecommons.async.rabbit.communications.UnroutableMessageNotifier;
import org.reactivecommons.async.rabbit.communications.UnroutableMessageProcessor;
import org.reactivecommons.async.rabbit.config.RabbitProperties;
import org.reactivecommons.async.rabbit.config.RabbitPropertiesAutoConfig;
import org.reactivecommons.async.rabbit.config.props.AsyncPropsDomain;
import org.reactivecommons.async.rabbit.config.props.AsyncRabbitPropsDomainProperties;
import org.reactivecommons.async.rabbit.converters.json.RabbitJacksonMessageConverter;
import org.reactivecommons.async.rabbit.discard.RabbitMQDiscardProviderConfig;
import org.reactivecommons.async.rabbit.lifecycle.DefaultRabbitConnectionRefresher;
import org.reactivecommons.async.rabbit.lifecycle.EventLoopGroupLifecycleManager;
import org.reactivecommons.async.rabbit.lifecycle.RabbitConnectionRefresher;
import org.reactivecommons.async.starter.config.ConnectionManager;
import org.reactivecommons.async.starter.config.DomainHandlers;
import org.reactivecommons.async.starter.listeners.CommandsListenerConfig;
import org.reactivecommons.async.starter.listeners.EventsListenerConfig;
import org.reactivecommons.async.starter.listeners.NotificationEventsListenerConfig;
import org.reactivecommons.async.starter.listeners.QueriesListenerConfig;
import org.reactivecommons.async.starter.listeners.QueueListenerConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import java.time.Duration;

@Log
@Configuration
@RequiredArgsConstructor
@EnableConfigurationProperties({RabbitPropertiesAutoConfig.class, AsyncRabbitPropsDomainProperties.class})
@Import({AsyncPropsDomain.class, RabbitMQBrokerProviderFactory.class, RabbitMQDiscardProviderConfig.class})
public class RabbitMQConfig {

    @Bean
    @ConditionalOnMissingBean(RabbitJacksonMessageConverter.class)
    public RabbitJacksonMessageConverter messageConverter(ObjectMapperSupplier objectMapperSupplier) {
        return new RabbitJacksonMessageConverter(objectMapperSupplier.get());
    }

    @Bean
    @ConditionalOnMissingBean(AsyncPropsDomain.RabbitSecretFiller.class)
    public AsyncPropsDomain.RabbitSecretFiller defaultRabbitSecretFiller() {
        return (ignoredDomain, ignoredProps) -> {
        };
    }

    @Bean
    @ConditionalOnMissingBean(RabbitProperties.class)
    public RabbitProperties defaultRabbitProperties(RabbitPropertiesAutoConfig properties,
                                                    ObjectMapperSupplier supplier) {
        return supplier.get().convertValue(properties, RabbitProperties.class);
    }

    @Bean
    @ConditionalOnMissingBean(UnroutableMessageNotifier.class)
    public UnroutableMessageNotifier defaultUnroutableMessageNotifier() {
        return new UnroutableMessageNotifier();
    }

    @Bean
    @ConditionalOnMissingBean(UnroutableMessageProcessor.class)
    UnroutableMessageProcessor defaultUnroutableMessageProcessor(UnroutableMessageNotifier notifier) {
        final UnroutableMessageProcessor factory = new UnroutableMessageProcessor();
        notifier.listenToUnroutableMessages(factory);
        return factory;
    }

    @Bean
    @ConditionalOnMissingBean(ConnectionFactoryCustomizer.class)
    public ConnectionFactoryCustomizer defaultConnectionFactoryCustomizer() {
        return (connectionFactory, asyncProps) -> connectionFactory;
    }

    @Bean
    @ConditionalOnMissingBean(EventLoopGroupLifecycleManager.class)
    public EventLoopGroupLifecycleManager eventLoopGroupLifecycleManager() {
        return new EventLoopGroupLifecycleManager();
    }

    @Bean
    @ConditionalOnMissingBean(RabbitConnectionRefresher.class)
    public RabbitConnectionRefresher rabbitConnectionRefresher(ConnectionManager connectionManager,
                                                                DomainHandlers domainHandlers,
                                                                AsyncPropsDomain asyncPropsDomain,
                                                                RabbitMQBrokerProviderFactory brokerProviderFactory,
                                                                ObjectProvider<DomainEventBus> domainEventBus,
                                                                ObjectProvider<DirectAsyncGateway> directAsyncGateway,
                                                                ObjectProvider<CommandsListenerConfig> commandsListenerConfig,
                                                                ObjectProvider<EventsListenerConfig> eventsListenerConfig,
                                                                ObjectProvider<NotificationEventsListenerConfig> notificationEventsListenerConfig,
                                                                ObjectProvider<QueriesListenerConfig> queriesListenerConfig,
                                                                ObjectProvider<QueueListenerConfig> queueListenerConfig) {
        return new DefaultRabbitConnectionRefresher(connectionManager, domainHandlers, asyncPropsDomain,
                brokerProviderFactory, domainEventBus, directAsyncGateway, commandsListenerConfig,
                eventsListenerConfig, notificationEventsListenerConfig, queriesListenerConfig, queueListenerConfig,
                Duration.ofSeconds(10));
    }

}
