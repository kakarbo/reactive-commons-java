package org.reactivecommons.async.rabbit;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.reactivecommons.async.rabbit.communications.ReactiveMessageListener;
import org.reactivecommons.async.rabbit.config.ConnectionFactoryProvider;
import org.reactivecommons.async.rabbit.config.RabbitProperties;
import org.reactivecommons.async.rabbit.config.props.AsyncProps;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RabbitMQSetupUtilsTest {

    @Mock
    private ConnectionFactoryCustomizer cfCustomizer;

    @Test
    void shouldReturnEmptyEvictionWhenNothingCached() {
        AsyncProps props = new AsyncProps();

        RabbitMQSetupUtils.EvictedConnection evicted = RabbitMQSetupUtils.evictConnectionCache(props);

        assertThat(evicted.isEmpty()).isTrue();
    }

    @Test
    void shouldReturnEmptyCachedConnectionWhenNothingCached() {
        AsyncProps props = new AsyncProps();

        StepVerifier.create(RabbitMQSetupUtils.getCachedConnection(props)).verifyComplete();
    }

    @Test
    void shouldNotThrowWhenRestoringNullEviction() {
        AsyncProps props = new AsyncProps();

        RabbitMQSetupUtils.restoreConnectionCache(props, null);

        StepVerifier.create(RabbitMQSetupUtils.getCachedConnection(props)).verifyComplete();
    }

    @Test
    void shouldNotThrowWhenRestoringEmptyEviction() {
        AsyncProps props = new AsyncProps();
        RabbitMQSetupUtils.EvictedConnection empty = new RabbitMQSetupUtils.EvictedConnection(null, null);

        RabbitMQSetupUtils.restoreConnectionCache(props, empty);

        StepVerifier.create(RabbitMQSetupUtils.getCachedConnection(props)).verifyComplete();
    }

    @Test
    void shouldReturnEmptyEvictionWhenOnlyFactoryIsCachedButNotConnection() {
        AsyncProps props = buildProps();
        when(cfCustomizer.customize(any(ConnectionFactory.class), any(AsyncProps.class)))
                .thenAnswer(invocation -> invocation.<ConnectionFactory>getArgument(0));

        // Populates FACTORY_CACHE only; CONNECTION_CACHE is populated lazily by createMessageListener/createMessageSender.
        RabbitMQSetupUtils.connectionFactoryProvider(props, cfCustomizer);

        RabbitMQSetupUtils.EvictedConnection evicted = RabbitMQSetupUtils.evictConnectionCache(props);

        assertThat(evicted.isEmpty()).isTrue();
    }

    @Test
    void shouldEvictAndRestoreCachedConnection() {
        AsyncProps props = buildProps();
        when(cfCustomizer.customize(any(ConnectionFactory.class), any(AsyncProps.class)))
                .thenAnswer(invocation -> invocation.<ConnectionFactory>getArgument(0));

        ConnectionFactoryProvider provider = RabbitMQSetupUtils.connectionFactoryProvider(props, cfCustomizer);
        ReactiveMessageListener listener = RabbitMQSetupUtils.createMessageListener(provider, props);
        assertThat(listener).isNotNull();

        Mono<Connection> originalConnectionMono = RabbitMQSetupUtils.getCachedConnection(props);
        assertThat(originalConnectionMono).isNotNull();

        RabbitMQSetupUtils.EvictedConnection evicted = RabbitMQSetupUtils.evictConnectionCache(props);

        assertThat(evicted.isEmpty()).isFalse();
        assertThat(evicted.factory()).isSameAs(provider.getConnectionFactory());
        assertThat(evicted.connectionMono()).isSameAs(originalConnectionMono);

        // After eviction, a lookup for the same props finds nothing cached.
        StepVerifier.create(RabbitMQSetupUtils.getCachedConnection(props)).verifyComplete();

        RabbitMQSetupUtils.restoreConnectionCache(props, evicted);

        // After restore, the exact same (unsubscribed) connection Mono is served again.
        assertThat(RabbitMQSetupUtils.getCachedConnection(props)).isSameAs(originalConnectionMono);
    }

    @Test
    void evictedConnectionShouldBeEmptyWhenEitherFieldIsNull() {
        RabbitMQSetupUtils.EvictedConnection onlyFactory =
                new RabbitMQSetupUtils.EvictedConnection(mock(ConnectionFactory.class), null);
        RabbitMQSetupUtils.EvictedConnection onlyConnection =
                new RabbitMQSetupUtils.EvictedConnection(null, Mono.empty());

        assertThat(onlyFactory.isEmpty()).isTrue();
        assertThat(onlyConnection.isEmpty()).isTrue();
    }

    @Test
    void evictedConnectionShouldNotBeEmptyWhenBothFieldsPresent() {
        RabbitMQSetupUtils.EvictedConnection evicted =
                new RabbitMQSetupUtils.EvictedConnection(mock(ConnectionFactory.class), Mono.empty());

        assertThat(evicted.isEmpty()).isFalse();
    }

    private AsyncProps buildProps() {
        AsyncProps props = new AsyncProps();
        props.setAppName("test-app-" + UUID.randomUUID());
        props.setConnectionProperties(new RabbitProperties());
        return props;
    }
}
