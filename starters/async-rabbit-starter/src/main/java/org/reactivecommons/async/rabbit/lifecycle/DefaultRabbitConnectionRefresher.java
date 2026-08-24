package org.reactivecommons.async.rabbit.lifecycle;

import com.rabbitmq.client.Connection;
import lombok.extern.java.Log;
import org.reactivecommons.api.domain.DomainEventBus;
import org.reactivecommons.async.api.DirectAsyncGateway;
import org.reactivecommons.async.commons.HandlerResolver;
import org.reactivecommons.async.rabbit.RabbitMQBrokerProvider;
import org.reactivecommons.async.rabbit.RabbitMQBrokerProviderFactory;
import org.reactivecommons.async.rabbit.RabbitMQSetupUtils;
import org.reactivecommons.async.rabbit.config.props.AsyncProps;
import org.reactivecommons.async.rabbit.config.props.AsyncPropsDomain;
import org.reactivecommons.async.starter.broker.BrokerProvider;
import org.reactivecommons.async.starter.config.ConnectionManager;
import org.reactivecommons.async.starter.config.DomainHandlers;
import org.reactivecommons.async.starter.listeners.CommandsListenerConfig;
import org.reactivecommons.async.starter.listeners.EventsListenerConfig;
import org.reactivecommons.async.starter.listeners.NotificationEventsListenerConfig;
import org.reactivecommons.async.starter.listeners.QueriesListenerConfig;
import org.reactivecommons.async.starter.listeners.QueueListenerConfig;
import org.reactivecommons.async.starter.senders.GenericDirectAsyncGateway;
import org.reactivecommons.async.starter.senders.GenericDomainEventBus;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;

import static org.reactivecommons.async.api.HandlerRegistry.DEFAULT_DOMAIN;

@Log
public class DefaultRabbitConnectionRefresher implements RabbitConnectionRefresher {

    private final ConnectionManager connectionManager;
    private final DomainHandlers domainHandlers;
    private final AsyncPropsDomain asyncPropsDomain;
    private final RabbitMQBrokerProviderFactory brokerProviderFactory;
    private final ObjectProvider<DomainEventBus> domainEventBusProvider;
    private final ObjectProvider<DirectAsyncGateway> directAsyncGatewayProvider;
    private final ObjectProvider<CommandsListenerConfig> commandsListenerConfig;
    private final ObjectProvider<EventsListenerConfig> eventsListenerConfig;
    private final ObjectProvider<NotificationEventsListenerConfig> notificationEventsListenerConfig;
    private final ObjectProvider<QueriesListenerConfig> queriesListenerConfig;
    private final ObjectProvider<QueueListenerConfig> queueListenerConfig;
    private final Duration verificationTimeout;

    private final Map<String, Boolean> refreshInProgress = new ConcurrentHashMap<>();

    public DefaultRabbitConnectionRefresher(ConnectionManager connectionManager, DomainHandlers domainHandlers,
                                            AsyncPropsDomain asyncPropsDomain,
                                            RabbitMQBrokerProviderFactory brokerProviderFactory,
                                            ObjectProvider<DomainEventBus> domainEventBusProvider,
                                            ObjectProvider<DirectAsyncGateway> directAsyncGatewayProvider,
                                            ObjectProvider<CommandsListenerConfig> commandsListenerConfig,
                                            ObjectProvider<EventsListenerConfig> eventsListenerConfig,
                                            ObjectProvider<NotificationEventsListenerConfig> notificationEventsListenerConfig,
                                            ObjectProvider<QueriesListenerConfig> queriesListenerConfig,
                                            ObjectProvider<QueueListenerConfig> queueListenerConfig,
                                            Duration verificationTimeout) {
        this.connectionManager = connectionManager;
        this.domainHandlers = domainHandlers;
        this.asyncPropsDomain = asyncPropsDomain;
        this.brokerProviderFactory = brokerProviderFactory;
        this.domainEventBusProvider = domainEventBusProvider;
        this.directAsyncGatewayProvider = directAsyncGatewayProvider;
        this.commandsListenerConfig = commandsListenerConfig;
        this.eventsListenerConfig = eventsListenerConfig;
        this.notificationEventsListenerConfig = notificationEventsListenerConfig;
        this.queriesListenerConfig = queriesListenerConfig;
        this.queueListenerConfig = queueListenerConfig;
        this.verificationTimeout = verificationTimeout;
    }

    @Override
    public Mono<Void> refreshConnection(String domain) {
        return Mono.defer(() -> {
            if (Boolean.TRUE.equals(refreshInProgress.putIfAbsent(domain, Boolean.TRUE))) {
                return Mono.error(new IllegalStateException(
                        "A connection refresh is already in progress for domain '" + domain + "'"));
            }
            return doRefresh(domain).doFinally(signal -> refreshInProgress.remove(domain));
        });
    }

    private Mono<Void> doRefresh(String domain) {
        if (DEFAULT_DOMAIN.equals(domain)) {
            String sharingDomain = findDomainSharingDefaultDiscardNotifier();
            if (sharingDomain != null) {
                return Mono.error(new IllegalStateException(
                        "Cannot refresh domain '" + DEFAULT_DOMAIN + "': domain '" + sharingDomain
                                + "' shares its discard notifier (useDiscardNotifierPerDomain=false), and its "
                                + "discard sender cannot be rebuilt by this hook. Set useDiscardNotifierPerDomain=true "
                                + "for all domains to allow refreshing '" + DEFAULT_DOMAIN
                                + "', or refresh a non-default domain instead."));
            }
        }

        final AsyncProps props;
        final RabbitMQBrokerProvider oldProvider;
        try {
            props = asyncPropsDomain.getProps(domain);
            BrokerProvider<?> rawOldProvider = connectionManager.getProviders().get(domain);
            if (!(rawOldProvider instanceof RabbitMQBrokerProvider casted)) {
                return Mono.error(new IllegalStateException(
                        "Domain '" + domain + "' is not a configured RabbitMQ domain"));
            }
            oldProvider = casted;
        } catch (RuntimeException e) {
            return Mono.error(e);
        }

        RabbitMQSetupUtils.EvictedConnection evicted = RabbitMQSetupUtils.evictConnectionCache(props);
        final RabbitMQBrokerProvider newProvider;
        try {
            newProvider = (RabbitMQBrokerProvider) brokerProviderFactory.getProvider(
                    domain, props, oldProvider::discardNotifier);
        } catch (RuntimeException e) {
            RabbitMQSetupUtils.restoreConnectionCache(props, evicted);
            return Mono.error(e);
        }

        return RabbitMQSetupUtils.getCachedConnection(props)
                .timeout(verificationTimeout)
                .then()
                .onErrorMap(err -> {
                    RabbitMQSetupUtils.restoreConnectionCache(props, evicted);
                    return new IllegalStateException(
                            "Failed to verify the new RabbitMQ connection for domain '" + domain
                                    + "' within " + verificationTimeout + "; the previous connection was kept alive"
                                    + " and is still serving traffic. NOTE: the failed connection attempt may keep "
                                    + "retrying in the background indefinitely.", err);
                })
                .then(Mono.defer(() -> teardownOld(domain, oldProvider, evicted)))
                .then(Mono.<Void>fromRunnable(() -> commitSwap(domain, newProvider)))
                .then();
    }

    private void commitSwap(String domain, RabbitMQBrokerProvider newProvider) {
        HandlerResolver resolver = domainHandlers.get(domain);
        if (commandsListenerConfig.getIfAvailable() != null) {
            newProvider.listenCommands(resolver);
        }
        if (eventsListenerConfig.getIfAvailable() != null) {
            newProvider.listenDomainEvents(resolver);
        }
        if (notificationEventsListenerConfig.getIfAvailable() != null) {
            newProvider.listenNotificationEvents(resolver);
        }
        if (queriesListenerConfig.getIfAvailable() != null) {
            newProvider.listenQueries(resolver);
        }
        if (queueListenerConfig.getIfAvailable() != null) {
            newProvider.listenQueues(resolver);
        }

        // getDirectAsyncGateway() also triggers listenReplies() as an existing side effect - do not call it separately.
        DirectAsyncGateway directAsyncGateway = directAsyncGatewayProvider.getIfAvailable();
        if (directAsyncGateway instanceof GenericDirectAsyncGateway generic) {
            generic.replaceDomain(domain, newProvider.getDirectAsyncGateway());
        }
        DomainEventBus domainEventBus = domainEventBusProvider.getIfAvailable();
        if (domainEventBus instanceof GenericDomainEventBus generic) {
            generic.replaceDomain(domain, newProvider.getDomainBus());
        }

        connectionManager.addDomain(domain, newProvider);
        log.info("RabbitMQ connection refreshed for domain '" + domain + "'");
    }

    /**
     * Disposes the old domain's listeners and closes its underlying AMQP connection, AWAITING the close
     * within this reactive chain (not fire-and-forget) before the caller proceeds to declare the new
     * domain's listeners. This is required, not optional: {@code notification}/{@code reply} listeners use
     * exclusive queues tied to the owning connection — if the new connection tries to redeclare them before
     * the old connection has actually finished closing on the broker, the declare fails with
     * RESOURCE_LOCKED. Awaiting the close here guarantees the broker has already freed those queues.
     * <p>
     * Trade-off: this creates a brief window, for the whole domain, with no active listener while the old
     * connection closes and the new one's listeners are being declared. Accepted deliberately in exchange for
     * correctness of the exclusive queues, rather than only rebuilding non-exclusive listeners ahead of time.
     */
    private Mono<Void> teardownOld(String domain, RabbitMQBrokerProvider oldProvider,
                                   RabbitMQSetupUtils.EvictedConnection evicted) {
        oldProvider.disposeAllListeners();
        oldProvider.closeResources();
        if (evicted.isEmpty()) {
            return Mono.empty();
        }
        return evicted.connectionMono()
                .timeout(verificationTimeout)
                .doOnNext(connection -> closeQuietly(domain, connection))
                .onErrorResume(err -> {
                    log.log(Level.WARNING,
                            "Error closing previous RabbitMQ connection for domain '" + domain + "'", err);
                    return Mono.empty();
                })
                .then();
    }

    private void closeQuietly(String domain, Connection connection) {
        try {
            connection.close((int) verificationTimeout.toMillis());
        } catch (IOException e) {
            log.log(Level.WARNING, "Error closing previous RabbitMQ connection for domain '" + domain + "'", e);
        }
    }

    private String findDomainSharingDefaultDiscardNotifier() {
        for (Map.Entry<String, AsyncProps> entry : asyncPropsDomain.entrySet()) {
            String otherDomain = entry.getKey();
            AsyncProps otherProps = entry.getValue();
            if (!DEFAULT_DOMAIN.equals(otherDomain) && otherProps.isEnabled()
                    && !otherProps.isUseDiscardNotifierPerDomain()) {
                return otherDomain;
            }
        }
        return null;
    }
}
