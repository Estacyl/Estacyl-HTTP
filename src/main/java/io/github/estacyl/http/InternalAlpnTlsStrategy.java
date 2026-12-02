package io.github.estacyl.http;

import java.lang.reflect.Method;
import java.net.SocketAddress;
import java.security.Provider;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import org.apache.hc.client5.http.config.TlsConfig;
import org.apache.hc.client5.http.ssl.HttpsSupport;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.URIScheme;
import org.apache.hc.core5.http.nio.ssl.TlsStrategy;
import org.apache.hc.core5.http.ssl.TLS;
import org.apache.hc.core5.http.ssl.TlsCiphers;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.apache.hc.core5.http2.ssl.ApplicationProtocol;
import org.apache.hc.core5.http2.ssl.H2TlsSupport;
import org.apache.hc.core5.net.NamedEndpoint;
import org.apache.hc.core5.reactor.ssl.SSLBufferMode;
import org.apache.hc.core5.reactor.ssl.TlsDetails;
import org.apache.hc.core5.reactor.ssl.TransportSecurityLayer;
import org.apache.hc.core5.util.Timeout;

/**
 * TLS strategy with genuine ALPN negotiation across Java 8u252+, Java 11–25, and optional Conscrypt
 * on older Java 8 runtimes, with strict hostname verification and RFC 9113 cipher checks.
 */
final class InternalAlpnTlsStrategy implements TlsStrategy {
    private static final Method JDK_SET_APP_PROTOCOLS = findMethod(
            SSLParameters.class, "setApplicationProtocols", String[].class);
    private static final Method JDK_GET_APP_PROTOCOL = findMethod(
            SSLEngine.class, "getApplicationProtocol");

    private static final Class<?> CONSCRYPT_CLASS = findClass("org.conscrypt.Conscrypt");
    private static final Method CONSCRYPT_IS_AVAILABLE = findMethod(CONSCRYPT_CLASS, "isAvailable");
    private static final Method CONSCRYPT_NEW_PROVIDER = findMethod(CONSCRYPT_CLASS, "newProvider");
    private static final Method CONSCRYPT_IS_CONSCRYPT_ENGINE = findMethod(
            CONSCRYPT_CLASS, "isConscrypt", SSLEngine.class);
    private static final Method CONSCRYPT_SET_APP_PROTOCOLS = findMethod(
            CONSCRYPT_CLASS, "setApplicationProtocols", SSLEngine.class, String[].class);
    private static final Method CONSCRYPT_GET_APP_PROTOCOL = findMethod(
            CONSCRYPT_CLASS, "getApplicationProtocol", SSLEngine.class);

    private final SSLContext sslContext;
    private final SSLParameters userParameters;
    private final HostnameVerifier hostnameVerifier;

    InternalAlpnTlsStrategy(SSLContext configuredContext, boolean customSslContext, SSLParameters sslParameters) {
        this.sslContext = resolveSslContext(configuredContext, customSslContext);
        this.userParameters = sslParameters != null ? HttpClient.copySslParameters(sslParameters) : null;
        this.hostnameVerifier = HttpsSupport.getDefaultHostnameVerifier();
    }

    static boolean isJdkAlpnAvailable() {
        return JDK_SET_APP_PROTOCOLS != null && JDK_GET_APP_PROTOCOL != null;
    }

    static boolean isConscryptAvailable() {
        if (CONSCRYPT_IS_AVAILABLE == null) {
            return false;
        }
        try {
            return Boolean.TRUE.equals(CONSCRYPT_IS_AVAILABLE.invoke(null));
        } catch (Throwable ignored) {
            return false;
        }
    }

    private static SSLContext resolveSslContext(SSLContext configured, boolean customSslContext) {
        if (customSslContext || isJdkAlpnAvailable() || !isConscryptAvailable() || CONSCRYPT_NEW_PROVIDER == null) {
            return configured;
        }
        try {
            Provider provider = (Provider) CONSCRYPT_NEW_PROVIDER.invoke(null);
            SSLContext ctx = SSLContext.getInstance("TLS", provider);
            ctx.init(null, null, null);
            return ctx;
        } catch (Throwable ignored) {
            return configured;
        }
    }

    @Override
    @SuppressWarnings("deprecation")
    public boolean upgrade(TransportSecurityLayer tlsSession,
                           HttpHost host,
                           SocketAddress localAddress,
                           SocketAddress remoteAddress,
                           Object attachment,
                           Timeout handshakeTimeout) {
        upgrade(tlsSession, host, attachment, handshakeTimeout, null);
        return true;
    }

    @Override
    public void upgrade(TransportSecurityLayer tlsSession,
                        NamedEndpoint host,
                        Object attachment,
                        Timeout handshakeTimeout,
                        FutureCallback<TransportSecurityLayer> callback) {
        final TlsConfig tlsConfig = attachment instanceof TlsConfig ? (TlsConfig) attachment : TlsConfig.DEFAULT;
        final HttpVersionPolicy versionPolicy = tlsConfig.getHttpVersionPolicy() != null
                ? tlsConfig.getHttpVersionPolicy()
                : HttpVersionPolicy.NEGOTIATE;
        final Timeout effectiveTimeout = handshakeTimeout != null
                ? handshakeTimeout
                : tlsConfig.getHandshakeTimeout();

        tlsSession.startTls(
                sslContext,
                host,
                SSLBufferMode.STATIC,
                (endpoint, sslEngine) -> configureEngine(sslEngine, versionPolicy),
                (endpoint, sslEngine) -> verifyAndInspect(endpoint, sslEngine),
                effectiveTimeout,
                callback);
    }

    private void configureEngine(SSLEngine sslEngine, HttpVersionPolicy versionPolicy) {
        SSLParameters params = sslEngine.getSSLParameters();

        String[] configuredProtocols = userParameters != null ? userParameters.getProtocols() : null;
        if (configuredProtocols != null && configuredProtocols.length > 0) {
            params.setProtocols(configuredProtocols.clone());
        } else {
            params.setProtocols(TLS.excludeWeak(sslEngine.getEnabledProtocols()));
        }

        String[] configuredCiphers = userParameters != null ? userParameters.getCipherSuites() : null;
        if (configuredCiphers != null && configuredCiphers.length > 0) {
            params.setCipherSuites(configuredCiphers.clone());
        } else {
            String[] ciphers = TlsCiphers.excludeWeak(sslEngine.getEnabledCipherSuites());
            if (versionPolicy == HttpVersionPolicy.FORCE_HTTP_2) {
                ciphers = TlsCiphers.excludeH2Blacklisted(ciphers);
            }
            params.setCipherSuites(ciphers);
        }

        if (userParameters != null) {
            if (userParameters.getAlgorithmConstraints() != null) {
                params.setAlgorithmConstraints(userParameters.getAlgorithmConstraints());
            }
            if (userParameters.getServerNames() != null) {
                params.setServerNames(userParameters.getServerNames());
            }
            if (userParameters.getSNIMatchers() != null) {
                params.setSNIMatchers(userParameters.getSNIMatchers());
            }
            if (userParameters.getUseCipherSuitesOrder()) {
                params.setUseCipherSuitesOrder(true);
            }
        }

        // Never disable HTTPS hostname verification.
        params.setEndpointIdentificationAlgorithm(URIScheme.HTTPS.id);

        if (versionPolicy != HttpVersionPolicy.FORCE_HTTP_1) {
            H2TlsSupport.setEnableRetransmissions(params, false);
        }

        String[] appProtocols = H2TlsSupport.selectApplicationProtocols(versionPolicy);
        if (isConscryptEngine(sslEngine)) {
            sslEngine.setSSLParameters(params);
            invokeQuietly(CONSCRYPT_SET_APP_PROTOCOLS, null, sslEngine, appProtocols);
        } else if (JDK_SET_APP_PROTOCOLS != null) {
            invokeQuietly(JDK_SET_APP_PROTOCOLS, params, (Object) appProtocols);
            sslEngine.setSSLParameters(params);
        } else {
            sslEngine.setSSLParameters(params);
        }
    }

    private TlsDetails verifyAndInspect(NamedEndpoint endpoint, SSLEngine sslEngine) throws SSLException {
        SSLSession session = sslEngine.getSession();
        if (session == null || !session.isValid()) {
            throw new SSLHandshakeException("TLS session is not valid");
        }
        if (!hostnameVerifier.verify(endpoint.getHostName(), session)) {
            throw new SSLPeerUnverifiedException("Certificate does not match host: " + endpoint.getHostName());
        }
        String appProtocol = readApplicationProtocol(sslEngine);
        if (ApplicationProtocol.HTTP_2.id.equals(appProtocol)
                && TlsCiphers.isH2Blacklisted(session.getCipherSuite())) {
            throw new SSLHandshakeException("Cipher suite '" + session.getCipherSuite()
                    + "' is blacklisted for HTTP/2 (RFC 9113)");
        }
        return new TlsDetails(session, appProtocol);
    }

    private static boolean isConscryptEngine(SSLEngine sslEngine) {
        if (CONSCRYPT_IS_CONSCRYPT_ENGINE == null) {
            return false;
        }
        try {
            return Boolean.TRUE.equals(CONSCRYPT_IS_CONSCRYPT_ENGINE.invoke(null, sslEngine));
        } catch (Throwable ignored) {
            return false;
        }
    }

    private static String readApplicationProtocol(SSLEngine sslEngine) {
        try {
            if (isConscryptEngine(sslEngine) && CONSCRYPT_GET_APP_PROTOCOL != null) {
                Object val = CONSCRYPT_GET_APP_PROTOCOL.invoke(null, sslEngine);
                return val instanceof String && !((String) val).isEmpty() ? (String) val : null;
            }
            if (JDK_GET_APP_PROTOCOL != null) {
                Object val = JDK_GET_APP_PROTOCOL.invoke(sslEngine);
                return val instanceof String && !((String) val).isEmpty() ? (String) val : null;
            }
        } catch (Throwable ignored) {
        }
        return null;
    }

    private static Class<?> findClass(String name) {
        try {
            return Class.forName(name);
        } catch (Throwable ignored) {
            return null;
        }
    }

    private static Method findMethod(Class<?> clazz, String name, Class<?>... params) {
        if (clazz == null) {
            return null;
        }
        try {
            return clazz.getMethod(name, params);
        } catch (Throwable ignored) {
            return null;
        }
    }

    private static void invokeQuietly(Method m, Object target, Object... args) {
        if (m == null) {
            return;
        }
        try {
            m.invoke(target, args);
        } catch (Throwable ignored) {
        }
    }
}
