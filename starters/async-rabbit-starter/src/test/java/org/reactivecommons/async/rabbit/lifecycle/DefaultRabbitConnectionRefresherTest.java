package org.reactivecommons.async.rabbit.lifecycle;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.reactivecommons.api.domain.DomainEventBus;
import org.reactivecommons.async.api.DirectAsyncGateway;
import org.reactivecommons.async.commons.HandlerResolver;
import org.reactivecommons.async.rabbit.RabbitMQBrokerProvider;
import org.reactivecommons.async.rabbit.RabbitMQBrokerProviderFactory;
import org.reactivecommons.async.rabbit.RabbitMQSetupUtils;
import org.reactivecommons.async.rabbit.config.props.AsyncProps;
import org.reactivecommons.async.rabbit.config.props.AsyncPropsDomain;
import org.reactivecommons.async.starter.broker.BrokerProvider;
import org.reactivecommons.async.starter.broker.DiscardProvider;
import org.reactivecommons.async.starter.config.ConnectionManager;
import org.reactivecommons.async.starter.config.DomainHandlers;
import org.reactivecommons.async.starter.exceptions.InvalidConfigurationException;
import org.reactivecommons.async.starter.listeners.CommandsListenerConfig;
import org.reactivecommons.async.starter.listeners.EventsListenerConfig;
import org.reactivecommons.async.starter.listeners.NotificationEventsListenerConfig;
import org.reactivecommons.async.starter.listeners.QueriesListenerConfig;
import org.reactivecommons.async.starter.listeners.QueueListenerConfig;
import org.reactivecommons.async.starter.senders.GenericDirectAsyncGateway;
import org.reactivecommons.async.starter.senders.GenericDomainEventBus;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.reactivecommons.async.api.HandlerRegistry.DEFAULT_DOMAIN;

@ExtendWith(MockitoExtension.class)
class DefaultRabbitConnectionRefresherTest {

    private static final String DOMAIN = "billing";

    private final ConnectionManager connectionManager = new ConnectionManager();
    private final DomainHandlers domainHandlers = new DomainHandlers();
    private final AsyncProps props = new AsyncProps();

    @Mock
    private AsyncPropsDomain asyncPropsDomain;
    @Mock
    private RabbitMQBrokerProviderFactory brokerProviderFactory;
    @Mock
    private RabbitMQBrokerProvider oldProvider;
    @Mock
    private RabbitMQBrokerProvider newProvider;
    @Mock
    private HandlerResolver resolver;
    @Mock
    private ObjectProvider<DomainEventBus> domainEventBusProvider;
    @Mock
    private ObjectProvider<DirectAsyncGateway> directAsyncGatewayProvider;
    @Mock
    private ObjectProvider<CommandsListenerConfig> commandsListenerConfig;
    @Mock
    private ObjectProvider<EventsListenerConfig> eventsListenerConfig;
    @Mock
    private ObjectProvider<NotificationEventsListenerConfig> notificationEventsListenerConfig;
    @Mock
    private ObjectProvider<QueriesListenerConfig> queriesListenerConfig;
    @Mock
    private ObjectProvider<QueueListenerConfig> queueListenerConfig;

    private DefaultRabbitConnectionRefresher refresher;

    @BeforeEach
    void setUp() {
        refresher = new DefaultRabbitConnectionRefresher(connectionManager, domainHandlers, asyncPropsDomain,
                brokerProviderFactory, domainEventBusProvider, directAsyncGatewayProvider, commandsListenerConfig,
                eventsListenerConfig, notificationEventsListenerConfig, queriesListenerConfig, queueListenerConfig,
                Duration.ofMillis(300));
    }

    @Test
    void shouldRefreshConnectionAndRewireEverything() {
        connectionManager.addDomain(DOMAIN, oldProvider);
        domainHandlers.add(DOMAIN, resolver);
        when(asyncPropsDomain.getProps(DOMAIN)).thenReturn(props);

        DirectAsyncGateway newGateway = mock(DirectAsyncGateway.class);
        DomainEventBus newBus = mock(DomainEventBus.class);
        when(newProvider.getDirectAsyncGateway()).thenReturn(newGateway);
        when(newProvider.getDomainBus()).thenReturn(newBus);

        GenericDirectAsyncGateway genericGateway = mock(GenericDirectAsyncGateway.class);
        GenericDomainEventBus genericBus = mock(GenericDomainEventBus.class);
        when(directAsyncGatewayProvider.getIfAvailable()).thenReturn(genericGateway);
        when(domainEventBusProvider.getIfAvailable()).thenReturn(genericBus);

        when(commandsListenerConfig.getIfAvailable()).thenReturn(mock(CommandsListenerConfig.class));
        when(eventsListenerConfig.getIfAvailable()).thenReturn(mock(EventsListenerConfig.class));
        when(notificationEventsListenerConfig.getIfAvailable()).thenReturn(mock(NotificationEventsListenerConfig.class));
        when(queriesListenerConfig.getIfAvailable()).thenReturn(mock(QueriesListenerConfig.class));
        when(queueListenerConfig.getIfAvailable()).thenReturn(mock(QueueListenerConfig.class));

        RabbitMQSetupUtils.EvictedConnection evicted =
                new RabbitMQSetupUtils.EvictedConnection(mock(ConnectionFactory.class), Mono.just(mock(Connection.class)));

        try (MockedStatic<RabbitMQSetupUtils> utils = mockStatic(RabbitMQSetupUtils.class)) {
            utils.when(() -> RabbitMQSetupUtils.evictConnectionCache(props)).thenReturn(evicted);
            when(brokerProviderFactory.getProvider(eq(DOMAIN), eq(props), any(DiscardProvider.class)))
                    .thenReturn(newProvider);
            utils.when(() -> RabbitMQSetupUtils.getCachedConnection(props)).thenReturn(Mono.just(mock(Connection.class)));

            StepVerifier.create(refresher.refreshConnection(DOMAIN)).verifyComplete();
        }

        verify(oldProvider).disposeAllListeners();
        verify(oldProvider).closeResources();

        verify(newProvider).listenCommands(resolver);
        verify(newProvider).listenDomainEvents(resolver);
        verify(newProvider).listenNotificationEvents(resolver);
        verify(newProvider).listenQueries(resolver);
        verify(newProvider).listenQueues(resolver);

        verify(genericGateway).replaceDomain(DOMAIN, newGateway);
        verify(genericBus).replaceDomain(DOMAIN, newBus);

        assertThat(connectionManager.getProviders().get(DOMAIN)).isSameAs(newProvider);
    }

    @Test
    void shouldOnlyInvokeListenersForAvailableConfigs() {
        connectionManager.addDomain(DOMAIN, oldProvider);
        domainHandlers.add(DOMAIN, resolver);
        when(asyncPropsDomain.getProps(DOMAIN)).thenReturn(props);
        when(commandsListenerConfig.getIfAvailable()).thenReturn(mock(CommandsListenerConfig.class));

        RabbitMQSetupUtils.EvictedConnection evicted =
                new RabbitMQSetupUtils.EvictedConnection(mock(ConnectionFactory.class), Mono.just(mock(Connection.class)));

        try (MockedStatic<RabbitMQSetupUtils> utils = mockStatic(RabbitMQSetupUtils.class)) {
            utils.when(() -> RabbitMQSetupUtils.evictConnectionCache(props)).thenReturn(evicted);
            when(brokerProviderFactory.getProvider(eq(DOMAIN), eq(props), any(DiscardProvider.class)))
                    .thenReturn(newProvider);
            utils.when(() -> RabbitMQSetupUtils.getCachedConnection(props)).thenReturn(Mono.just(mock(Connection.class)));

            StepVerifier.create(refresher.refreshConnection(DOMAIN)).verifyComplete();
        }

        verify(newProvider).listenCommands(resolver);
        verify(newProvider, never()).listenDomainEvents(resolver);
        verify(newProvider, never()).listenNotificationEvents(resolver);
        verify(newProvider, never()).listenQueries(resolver);
        verify(newProvider, never()).listenQueues(resolver);
    }

    @Test
    void shouldFailWhenDomainIsNotAConfiguredRabbitProvider() {
        BrokerProvider<?> nonRabbitProvider = mock(BrokerProvider.class);
        connectionManager.addDomain(DOMAIN, nonRabbitProvider);
        when(asyncPropsDomain.getProps(DOMAIN)).thenReturn(props);

        StepVerifier.create(refresher.refreshConnection(DOMAIN))
                .expectErrorMatches(e -> e instanceof IllegalStateException
                        && e.getMessage().contains("is not a configured RabbitMQ domain"))
                .verify();
    }

    @Test
    void shouldPropagateErrorWhenDomainIsNotConfigured() {
        when(asyncPropsDomain.getProps(DOMAIN))
                .thenThrow(new InvalidConfigurationException("Domain " + DOMAIN + " id not defined"));

        StepVerifier.create(refresher.refreshConnection(DOMAIN))
                .expectError(InvalidConfigurationException.class)
                .verify();
    }

    @Test
    void shouldRejectConcurrentRefreshForSameDomain() {
        connectionManager.addDomain(DOMAIN, oldProvider);
        when(asyncPropsDomain.getProps(DOMAIN)).thenReturn(props);

        try (MockedStatic<RabbitMQSetupUtils> utils = mockStatic(RabbitMQSetupUtils.class)) {
            utils.when(() -> RabbitMQSetupUtils.evictConnectionCache(props))
                    .thenReturn(new RabbitMQSetupUtils.EvictedConnection(null, null));
            when(brokerProviderFactory.getProvider(eq(DOMAIN), eq(props), any(DiscardProvider.class)))
                    .thenReturn(newProvider);
            utils.when(() -> RabbitMQSetupUtils.getCachedConnection(props)).thenReturn(Mono.never());

            Disposable firstSubscription = refresher.refreshConnection(DOMAIN).subscribe();
            try {
                StepVerifier.create(refresher.refreshConnection(DOMAIN))
                        .expectErrorMatches(e -> e instanceof IllegalStateException
                                && e.getMessage().contains("already in progress"))
                        .verify();
            } finally {
                firstSubscription.dispose();
            }
        }
    }

    @Test
    void shouldRestoreCacheWhenVerificationTimesOut() {
        connectionManager.addDomain(DOMAIN, oldProvider);
        when(asyncPropsDomain.getProps(DOMAIN)).thenReturn(props);

        RabbitMQSetupUtils.EvictedConnection evicted =
                new RabbitMQSetupUtils.EvictedConnection(mock(ConnectionFactory.class), Mono.just(mock(Connection.class)));

        try (MockedStatic<RabbitMQSetupUtils> utils = mockStatic(RabbitMQSetupUtils.class)) {
            utils.when(() -> RabbitMQSetupUtils.evictConnectionCache(props)).thenReturn(evicted);
            when(brokerProviderFactory.getProvider(eq(DOMAIN), eq(props), any(DiscardProvider.class)))
                    .thenReturn(newProvider);
            // Simulates the verification timeout firing (rather than relying on the real .timeout() operator,
            // which schedules its error on a separate parallel-scheduler thread outside this thread-local static mock).
            utils.when(() -> RabbitMQSetupUtils.getCachedConnection(props))
                    .thenReturn(Mono.error(new java.util.concurrent.TimeoutException("simulated")));

            StepVerifier.create(refresher.refreshConnection(DOMAIN))
                    .expectErrorMatches(e -> e instanceof IllegalStateException
                            && e.getMessage().contains("Failed to verify"))
                    .verify();

            utils.verify(() -> RabbitMQSetupUtils.restoreConnectionCache(props, evicted));
        }

        verify(oldProvider, never()).disposeAllListeners();
        assertThat(connectionManager.getProviders().get(DOMAIN)).isSameAs(oldProvider);
    }

    @Test
    void shouldRestoreCacheWhenBrokerProviderFactoryThrows() {
        connectionManager.addDomain(DOMAIN, oldProvider);
        when(asyncPropsDomain.getProps(DOMAIN)).thenReturn(props);

        RabbitMQSetupUtils.EvictedConnection evicted =
                new RabbitMQSetupUtils.EvictedConnection(mock(ConnectionFactory.class), Mono.just(mock(Connection.class)));
        RuntimeException boom = new RuntimeException("bad credentials");

        try (MockedStatic<RabbitMQSetupUtils> utils = mockStatic(RabbitMQSetupUtils.class)) {
            utils.when(() -> RabbitMQSetupUtils.evictConnectionCache(props)).thenReturn(evicted);
            when(brokerProviderFactory.getProvider(eq(DOMAIN), eq(props), any(DiscardProvider.class)))
                    .thenThrow(boom);

            StepVerifier.create(refresher.refreshConnection(DOMAIN))
                    .expectErrorMatches(e -> e == boom)
                    .verify();

            utils.verify(() -> RabbitMQSetupUtils.restoreConnectionCache(props, evicted));
        }

        verify(oldProvider, never()).disposeAllListeners();
    }

    @Test
    void shouldRejectRefreshingDefaultDomainWhenAnotherDomainSharesDiscardNotifier() {
        AsyncProps sharedProps = new AsyncProps();
        sharedProps.setEnabled(true);
        sharedProps.setUseDiscardNotifierPerDomain(false);
        when(asyncPropsDomain.entrySet()).thenReturn(Map.of("other-domain", sharedProps).entrySet());

        StepVerifier.create(refresher.refreshConnection(DEFAULT_DOMAIN))
                .expectErrorMatches(e -> e instanceof IllegalStateException
                        && e.getMessage().contains("shares its discard notifier"))
                .verify();
    }

    @Test
    void shouldAllowRefreshingDefaultDomainWhenOtherDomainsUseDiscardNotifierPerDomain() {
        AsyncProps otherProps = new AsyncProps();
        otherProps.setEnabled(true);
        otherProps.setUseDiscardNotifierPerDomain(true);
        when(asyncPropsDomain.entrySet()).thenReturn(Map.of("other-domain", otherProps).entrySet());
        when(asyncPropsDomain.getProps(DEFAULT_DOMAIN)).thenReturn(props);
        connectionManager.addDomain(DEFAULT_DOMAIN, oldProvider);
        domainHandlers.add(DEFAULT_DOMAIN, resolver);

        RabbitMQSetupUtils.EvictedConnection evicted =
                new RabbitMQSetupUtils.EvictedConnection(mock(ConnectionFactory.class), Mono.just(mock(Connection.class)));

        try (MockedStatic<RabbitMQSetupUtils> utils = mockStatic(RabbitMQSetupUtils.class)) {
            utils.when(() -> RabbitMQSetupUtils.evictConnectionCache(props)).thenReturn(evicted);
            when(brokerProviderFactory.getProvider(eq(DEFAULT_DOMAIN), eq(props), any(DiscardProvider.class)))
                    .thenReturn(newProvider);
            utils.when(() -> RabbitMQSetupUtils.getCachedConnection(props)).thenReturn(Mono.just(mock(Connection.class)));

            StepVerifier.create(refresher.refreshConnection(DEFAULT_DOMAIN)).verifyComplete();
        }

        assertThat(connectionManager.getProviders().get(DEFAULT_DOMAIN)).isSameAs(newProvider);
    }
}
