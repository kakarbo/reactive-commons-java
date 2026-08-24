package org.reactivecommons.async.rabbit.lifecycle;

import reactor.core.publisher.Mono;

/**
 * Allows application code to force a clean rebuild of a RabbitMQ domain's connection at runtime — e.g. after
 * a secret/credential rotation that requires a brand-new {@code Connection} rather than the same one
 * re-authenticating (for pure credential rotation without changing host/port/vhost, prefer configuring a
 * {@code CredentialsProvider} via {@code ConnectionFactoryCustomizer}, which the RabbitMQ client already
 * re-reads on every automatic-recovery reconnect attempt without needing this hook at all).
 * <p>
 * Both the listening side (consumers) and, if wired, the sending side ({@code DomainEventBus}/
 * {@code DirectAsyncGateway}) are rebuilt. The new connection is opened and verified healthy BEFORE anything
 * on the old side is touched, so a rebuild that fails at that stage (e.g. still-invalid credentials) never
 * disrupts already-working traffic — the old connection and listeners are left untouched.
 * <p>
 * Once verified, the old connection and its listeners are torn down, and only then are the new domain's
 * listeners declared. This ordering is required for correctness: the {@code notification}/{@code reply}
 * listeners use RabbitMQ exclusive queues tied to the connection that owns them, so declaring them on the new
 * connection while the old one is still alive fails with RESOURCE_LOCKED. Accepted trade-off: this creates a
 * brief window, for the whole domain, with no active listener while the handover happens. Also note that once
 * teardown of the old side has started, the refresh is no longer reversible — a failure in declaring the new
 * domain's listeners after that point leaves the domain without a working connection until a retry succeeds.
 */
public interface RabbitConnectionRefresher {

    /**
     * Rebuilds the RabbitMQ connection for the given domain.
     *
     * @param domain the domain name as configured via {@code app.async.<domain>.*}
     * @return a {@code Mono} that completes once the new connection and its listeners are live and the old
     *     ones have been torn down, or errors if the new connection could not be verified within the
     *     configured timeout (without disturbing the old, still-working connection), or if {@code domain} is
     *     the default domain and another domain shares its discard notifier.
     */
    Mono<Void> refreshConnection(String domain);
}
