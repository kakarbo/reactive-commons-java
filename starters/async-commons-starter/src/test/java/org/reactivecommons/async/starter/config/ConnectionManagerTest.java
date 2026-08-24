package org.reactivecommons.async.starter.config;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.reactivecommons.async.starter.broker.BrokerProvider;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

@ExtendWith(MockitoExtension.class)
@SuppressWarnings("rawtypes")
class ConnectionManagerTest {

    @Mock
    private BrokerProvider provider1;

    @Mock
    private BrokerProvider provider2;

    private ConnectionManager connectionManager;

    @BeforeEach
    void setUp() {
        connectionManager = new ConnectionManager();
    }

    @Test
    void shouldRegisterAndExposeProvidersByDomain() {
        connectionManager.addDomain("domain1", provider1);
        connectionManager.addDomain("domain2", provider2);

        assertThat(connectionManager.getProviders())
                .containsEntry("domain1", provider1)
                .containsEntry("domain2", provider2);
    }

    @Test
    void shouldReplaceProviderForExistingDomain() {
        connectionManager.addDomain("domain1", provider1);
        connectionManager.addDomain("domain1", provider2);

        assertThat(connectionManager.getProviders()).containsEntry("domain1", provider2);
        assertThat(connectionManager.getProviders()).hasSize(1);
    }

    @Test
    void shouldReturnItselfForFluentChaining() {
        ConnectionManager result = connectionManager.addDomain("domain1", provider1);

        assertThat(result).isSameAs(connectionManager);
    }

    @Test
    void shouldIterateOverAllRegisteredDomains() {
        connectionManager.addDomain("domain1", provider1);
        connectionManager.addDomain("domain2", provider2);

        Map<String, BrokerProvider> visited = new HashMap<>();
        connectionManager.forDomain(visited::put);

        assertThat(visited).containsEntry("domain1", provider1).containsEntry("domain2", provider2);
    }

    @Test
    void shouldAllowAddingADomainWhileIteratingWithoutConcurrentModificationException() {
        connectionManager.addDomain("domain1", provider1);

        assertThatCode(() -> {
            for (Map.Entry<String, BrokerProvider> entry : connectionManager.getProviders().entrySet()) {
                connectionManager.addDomain("domain2", provider2);
                assertThat(entry.getKey()).isEqualTo("domain1");
            }
        }).doesNotThrowAnyException();
    }
}
