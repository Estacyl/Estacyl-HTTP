package io.github.estacyl.http;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Generates temporary self-signed TLS keystores using the current JDK's {@code keytool}
 * so local HTTPS, HTTP/2, and WSS tests work identically across Java 8, 11, 17, 21, and 25.
 */
final class TestTlsSupport {
    private static final char[] PASSWORD = "changeit".toCharArray();
    private static volatile Bundle localhostBundle;
    private static volatile Bundle wrongHostBundle;
    private static volatile Bundle untrustedBundle;

    static final class Bundle {
        final SSLContext serverContext;
        final SSLContext trustedClientContext;
        final KeyStore keyStore;

        Bundle(SSLContext serverContext, SSLContext trustedClientContext, KeyStore keyStore) {
            this.serverContext = serverContext;
            this.trustedClientContext = trustedClientContext;
            this.keyStore = keyStore;
        }
    }

    static synchronized Bundle localhost() throws Exception {
        if (localhostBundle == null) {
            localhostBundle = generate("CN=localhost", "SAN=dns:localhost,ip:127.0.0.1");
        }
        return localhostBundle;
    }

    static synchronized Bundle wrongHost() throws Exception {
        if (wrongHostBundle == null) {
            wrongHostBundle = generate("CN=wrong.example.test", "SAN=dns:wrong.example.test");
        }
        return wrongHostBundle;
    }

    static synchronized Bundle untrusted() throws Exception {
        if (untrustedBundle == null) {
            untrustedBundle = generate("CN=localhost", "SAN=dns:localhost,ip:127.0.0.1");
        }
        return untrustedBundle;
    }

    private static Bundle generate(String dname, String sanExt) throws Exception {
        Path tempDir = Files.createTempDirectory("estacyl-tls-test-");
        Path ksPath = tempDir.resolve("test.p12");
        try {
            String keytool = findKeytool();
            List<String> cmd = new ArrayList<>();
            cmd.add(keytool);
            cmd.add("-genkeypair");
            cmd.add("-alias");
            cmd.add("server");
            cmd.add("-keyalg");
            cmd.add("RSA");
            cmd.add("-keysize");
            cmd.add("2048");
            cmd.add("-dname");
            cmd.add(dname);
            cmd.add("-ext");
            cmd.add(sanExt);
            cmd.add("-validity");
            cmd.add("2");
            cmd.add("-storetype");
            cmd.add("PKCS12");
            cmd.add("-keystore");
            cmd.add(ksPath.toString());
            cmd.add("-storepass");
            cmd.add(new String(PASSWORD));
            cmd.add("-keypass");
            cmd.add(new String(PASSWORD));

            Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            StringBuilder output = new StringBuilder();
            try (InputStream in = proc.getInputStream()) {
                byte[] buf = new byte[1024];
                int n;
                while ((n = in.read(buf)) != -1) {
                    output.append(new String(buf, 0, n, "UTF-8"));
                }
            }
            int code = proc.waitFor();
            if (code != 0) {
                throw new IOException("keytool exited with " + code + ": " + output);
            }

            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(ksPath)) {
                ks.load(in, PASSWORD);
            }

            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, PASSWORD);
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);

            SSLContext serverCtx = SSLContext.getInstance("TLS");
            serverCtx.init(kmf.getKeyManagers(), null, new SecureRandom());

            SSLContext clientCtx = SSLContext.getInstance("TLS");
            clientCtx.init(null, tmf.getTrustManagers(), new SecureRandom());

            return new Bundle(serverCtx, clientCtx, ks);
        } finally {
            Files.deleteIfExists(ksPath);
            Files.deleteIfExists(tempDir);
        }
    }

    private static String findKeytool() {
        String javaHome = System.getProperty("java.home");
        File candidate = new File(javaHome, "bin/keytool");
        if (candidate.isFile()) {
            return candidate.getAbsolutePath();
        }
        File parentCandidate = new File(new File(javaHome).getParentFile(), "bin/keytool");
        if (parentCandidate.isFile()) {
            return parentCandidate.getAbsolutePath();
        }
        return "keytool";
    }
}
