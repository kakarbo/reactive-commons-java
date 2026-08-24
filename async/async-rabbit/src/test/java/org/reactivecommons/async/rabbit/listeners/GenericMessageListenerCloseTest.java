package org.reactivecommons.async.rabbit.listeners;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.reactivecommons.async.commons.DiscardNotifier;
import org.reactivecommons.async.commons.communications.Message;
import org.reactivecommons.async.commons.ext.CustomReporter;
import org.reactivecommons.async.rabbit.communications.ReactiveMessageListener;
import org.reactivecommons.async.rabbit.communications.TopologyCreator;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.rabbitmq.AcknowledgableDelivery;
import reactor.rabbitmq.ConsumeOptions;
import reactor.rabbitmq.Receiver;
import reactor.test.publisher.TestPublisher;

import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class GenericMessageListenerCloseTest {

    @Mock
    private Receiver receiver;

    @Mock
    private TopologyCreator topologyCreator;

    @Mock
    private DiscardNotifier discardNotifier;

    @Mock
    private CustomReporter errorReporter;

    private StubGenericMessageListener messageListener;

    @BeforeEach
    void init() {
        ReactiveMessageListener reactiveMessageListener = new ReactiveMessageListener(receiver, topologyCreator);
        messageListener = new StubGenericMessageListener(
                "test-queue", reactiveMessageListener, false, false, 10,
                discardNotifier, "command", errorReporter
        );
    }

    @Test
    void shouldReturnActiveDisposableFromStartListener() {
        when(receiver.consumeManualAck(anyString(), any(ConsumeOptions.class))).thenReturn(Flux.never());

        Disposable disposable = messageListener.startListener();

        assertThat(disposable).isNotNull();
        assertThat(disposable.isDisposed()).isFalse();
    }

    @Test
    void shouldCancelActiveSubscriptionWhenClosed() {
        TestPublisher<AcknowledgableDelivery> source = TestPublisher.create();
        when(receiver.consumeManualAck(anyString(), any(ConsumeOptions.class))).thenReturn(source.flux());

        messageListener.startListener();
        messageListener.close();

        source.assertCancelled();
    }

    @Test
    void shouldNotThrowWhenClosedBeforeStartListener() {
        assertThatCode(() -> messageListener.close()).doesNotThrowAnyException();
    }

    @Test
    void shouldNotThrowWhenClosedTwice() {
        when(receiver.consumeManualAck(anyString(), any(ConsumeOptions.class))).thenReturn(Flux.never());

        messageListener.startListener();
        messageListener.close();

        assertThatCode(() -> messageListener.close()).doesNotThrowAnyException();
    }

    static class StubGenericMessageListener extends GenericMessageListener {

        public StubGenericMessageListener(String queueName, ReactiveMessageListener listener, boolean useDLQRetries,
                                          boolean createTopology, long maxRetries, DiscardNotifier discardNotifier,
                                          String objectType, CustomReporter errorReporter) {
            super(queueName, listener, useDLQRetries, createTopology, maxRetries, 200, discardNotifier,
                    objectType, errorReporter);
        }

        @Override
        public Function<Message, Mono<Object>> rawMessageHandler(String executorPath) {
            return message -> Mono.empty();
        }

        @Override
        protected String getExecutorPath(AcknowledgableDelivery msj) {
            return "test-path";
        }

        @Override
        protected Object parseMessageForReporter(Message msj) {
            return null;
        }

        @Override
        protected String getKind() {
            return "stub";
        }
    }
}
