package io.github.estacyl.http;

/**
 * Reactive Streams interfaces for Java 8, mirroring {@code java.util.concurrent.Flow}
 * introduced in Java 9 without occupying reserved {@code java.*} packages.
 */
public final class Flow {
    private Flow() {}

    /**
     * A producer of items (and related control messages) received by {@link Subscriber}s.
     *
     * @param <T> the published item type
     */
    @FunctionalInterface
    public interface Publisher<T> {
        /**
         * Adds the given subscriber if possible.
         *
         * @param subscriber the subscriber
         */
        void subscribe(Subscriber<? super T> subscriber);
    }

    /**
     * A receiver of messages produced by a {@link Publisher}.
     *
     * @param <T> the subscribed item type
     */
    public interface Subscriber<T> {
        /**
         * Method invoked prior to invoking any other subscriber methods for the given subscription.
         *
         * @param subscription a new subscription
         */
        void onSubscribe(Subscription subscription);

        /**
         * Method invoked with a subscription's next item.
         *
         * @param item the item
         */
        void onNext(T item);

        /**
         * Method invoked upon an unrecoverable error encountered by a publisher or subscription.
         *
         * @param throwable the exception
         */
        void onError(Throwable throwable);

        /**
         * Method invoked when it is known that no additional subscriber method invocations will occur.
         */
        void onComplete();
    }

    /**
     * Message control linking a {@link Publisher} and {@link Subscriber}.
     */
    public interface Subscription {
        /**
         * Adds the given number {@code n} of items to the current unfulfilled demand for this subscription.
         *
         * @param n the increment of demand; a value of less than or equal to zero signals an error
         */
        void request(long n);

        /**
         * Causes the subscriber to (eventually) stop receiving messages.
         */
        void cancel();
    }

    /**
     * A component that acts as both a {@link Subscriber} and {@link Publisher}.
     *
     * @param <T> the subscribed item type
     * @param <R> the published item type
     */
    public interface Processor<T, R> extends Subscriber<T>, Publisher<R> {
    }
}
