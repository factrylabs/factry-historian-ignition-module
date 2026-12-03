package io.factry.historian.gateway;

import com.inductiveautomation.ignition.common.gson.JsonObject;
import com.inductiveautomation.ignition.gateway.model.ProfileStatus;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TLS by default. A new profile connects with TLS without any TLS field; when the token says
 * Factry serves its built-in certificate, the module uses TLS even with Plain Text on, and that
 * certificate is checked against Factry's CA as historian.factry.local, whatever host the gateway
 * connects to. Only Plain Text on with a token without that claim connects in plain text, for a
 * Factry whose gRPC TLS is turned off.
 */
class TlsConnectionTest {

    private static final String LOOPBACK = InetAddress.getLoopbackAddress().getHostAddress();

    private final List<AutoCloseable> open = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable c : open) {
            c.close();
        }
    }

    @Test
    void newProfileWithOnlyATokenConnectsWithTls() throws Exception {
        FakeFactryServer factry = server(TestTls.LOOPBACK);
        JsonObject config = new JsonObject();
        config.add("collectorToken", FakeSecrets.embedded(jwt(factry.port(), false)).toJsonTree());
        config.addProperty("customCaCert", TestTls.caPem());

        assertConnects(start(new FactryHistorianExtensionPoint().decode(config)));
    }

    /** Factry with its gRPC TLS turned off (USE_SELF_SIGNED_CERTIFICATE=false): its tokens carry no claim. */
    @Test
    void plainTextConnectsToAFactryWithoutTls() throws Exception {
        FakeFactryServer factry = server(null);

        assertConnects(provider(factry, true, false, null));
    }

    /**
     * Profiles saved with the old "Use TLS" off (now Plain Text on) against a Factry with its built-in
     * certificate: the token's claim wins, as it does for Factry's own collectors. A proxy whose
     * certificate the system trusts, so nothing but the claim turns TLS on.
     */
    @Test
    void plainTextStillUsesTlsWhenTheTokenSaysBuiltInCertificate() throws Exception {
        FakeFactryServer factry = server(TestTls.LOOPBACK);

        TestTls.withTestCaAsSystemCa(() -> assertConnects(provider(factry, true, true, null)));
    }

    /**
     * An older profile as it is stored: "useTls": false (its old default) becomes Plain Text on
     * when decoded, and the token's claim still makes it use TLS against a default Factry.
     */
    @Test
    void olderProfileWithUseTlsOffStillUsesTlsWithTheClaim() throws Exception {
        FakeFactryServer factry = server(TestTls.LOOPBACK);
        JsonObject config = new JsonObject();
        config.add("collectorToken", FakeSecrets.embedded(jwt(factry.port(), true)).toJsonTree());
        config.addProperty("useTls", false);

        TestTls.withTestCaAsSystemCa(() -> assertConnects(start(new FactryHistorianExtensionPoint().decode(config))));
    }

    /** The same older profile against a Factry with its gRPC TLS off and no claim: plain text, as before. */
    @Test
    void olderProfileWithUseTlsOffConnectsToAFactryWithoutTls() throws Exception {
        FakeFactryServer factry = server(null);
        JsonObject config = new JsonObject();
        config.add("collectorToken", FakeSecrets.embedded(jwt(factry.port(), false)).toJsonTree());
        config.addProperty("useTls", false);

        assertConnects(start(new FactryHistorianExtensionPoint().decode(config)));
    }

    /** A Custom CA only makes sense with TLS, so it means TLS with Plain Text on. */
    @Test
    void aCustomCaMeansTlsWithPlainTextOn() throws Exception {
        FakeFactryServer factry = server(TestTls.LOOPBACK);

        assertConnects(provider(factry, true, false, TestTls.caPem()));
    }

    @Test
    void factrysBuiltInCertificateIsCheckedAsHistorianFactryLocal() throws Exception {
        FakeFactryServer factry = server(TestTls.FACTRY_BUILT_IN);

        Status check = client(factry, true, null).checkConnection();

        assertTrue(check.isOk(), check.toString());
    }

    @Test
    void withoutTheClaimTheCertificateMustNameTheHost() throws Exception {
        FakeFactryServer factry = server(TestTls.FACTRY_BUILT_IN);

        Status check = client(factry, false, TestTls.caPem()).checkConnection();

        assertEquals(Status.Code.UNAVAILABLE, check.getCode());
    }

    /** Factry behind a proxy with a certificate of its own: the token still says built-in. */
    @Test
    void customCaWinsOverTheClaim() throws Exception {
        FakeFactryServer factry = server(TestTls.LOOPBACK);

        Status check = client(factry, true, TestTls.caPem()).checkConnection();

        assertTrue(check.isOk(), check.toString());
    }

    /**
     * A proxy with a certificate from a CA the system trusts (Let's Encrypt, an enterprise CA) in
     * front of a Factry that still serves its built-in certificate: the token carries the claim, and
     * the normal check must still pass.
     */
    @Test
    void proxyWithACertificateTheSystemTrustsStillPassesWithTheClaim() throws Exception {
        FakeFactryServer proxy = server(TestTls.LOOPBACK);
        TestTls.withTestCaAsSystemCa(() -> {
            Status check = clientWithRealFactryCa(proxy, true).checkConnection();
            assertTrue(check.isOk(), check.toString());
        });
    }

    /** That normal check still compares the host: a system-trusted certificate for another name fails. */
    @Test
    void withTheClaimASystemTrustedCertificateMustStillNameTheHost() throws Exception {
        FakeFactryServer other = server(TestTls.FACTRY_BUILT_IN);
        TestTls.withTestCaAsSystemCa(() -> {
            Status check = clientWithRealFactryCa(other, true).checkConnection();
            assertEquals(Status.Code.UNAVAILABLE, check.getCode());
        });
    }

    /** Signed by Factry's CA but not naming historian.factry.local: not the built-in certificate. */
    @Test
    void factrySignedCertificateForAnotherNameIsNotTheBuiltInOne() throws Exception {
        FakeFactryServer factry = server(TestTls.LOOPBACK);

        Status check = client(factry, true, null).checkConnection();

        assertEquals(Status.Code.UNAVAILABLE, check.getCode());
    }

    /** The two-argument check knows no host, so it must never pass a certificate. */
    @Test
    void checkWithoutAHostIsRefused() throws Exception {
        FactryOrSystemTrustManager tm = new FactryOrSystemTrustManager(TestTls.ca());
        java.security.cert.X509Certificate[] chain = {(java.security.cert.X509Certificate)
                java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(
                        TlsConnectionTest.class.getClassLoader().getResourceAsStream("tls/test-factry-builtin.crt"))};

        assertThrows(java.security.cert.CertificateException.class, () -> tm.checkServerTrusted(chain, "ECDHE_ECDSA"));
    }

    private void assertConnects(FactryHistoryProvider provider) {
        provider.checkConnection();
        assertEquals(ProfileStatus.RUNNING, provider.statusOnceStarted());
    }

    private FactryGrpcClient clientWithRealFactryCa(FakeFactryServer server, boolean factryCertificate) {
        FactryGrpcClient client = new FactryGrpcClient(LOOPBACK, server.port(), "collector", "token", true, false,
                null, factryCertificate, FactryGrpcClient.bundledFactryCa());
        open.add(0, client::shutdown);
        return client;
    }

    /** A provider for this server, through the stored settings. */
    private FactryHistoryProvider provider(FakeFactryServer factry, boolean plainText, boolean factryCertificate,
                                           String customCa) throws Exception {
        JsonObject config = new JsonObject();
        config.add("collectorToken", FakeSecrets.embedded(jwt(factry.port(), factryCertificate)).toJsonTree());
        if (customCa != null) {
            config.addProperty("customCaCert", customCa);
        }
        config.addProperty("plainText", plainText);
        return start(new FactryHistorianExtensionPoint().decode(config));
    }

    private FactryHistoryProvider start(FactryHistorianSettings settings) {
        FactryHistoryProvider provider = new FactryHistoryProvider(new FakeSecrets().gatewayContext(), "Factry",
                settings);
        open.add(0, provider::onShutdown);
        return provider;
    }

    private FakeFactryServer server(String certificate) throws Exception {
        FakeFactryServer server = new FakeFactryServer(certificate);
        open.add(server);
        return server;
    }

    /** A client to 127.0.0.1 with the test CA standing in for Factry's. */
    private FactryGrpcClient client(FakeFactryServer server, boolean factryCertificate, String customCa) {
        FactryGrpcClient client = new FactryGrpcClient(LOOPBACK, server.port(), "collector", "token", true, false,
                customCa, factryCertificate, TestTls.ca());
        open.add(0, client::shutdown);
        return client;
    }

    private static String jwt(int port, boolean factryCertificate) {
        Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        String header = enc.encodeToString("{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        String payload = enc.encodeToString(("{\"uuid\":\"collector\",\"name\":\"Ignition\","
                + "\"aud\":\"http://127.0.0.1\",\"grpc-port\":\"" + port + "\","
                + "\"use-self-signed-certificate\":" + factryCertificate + "}").getBytes(StandardCharsets.UTF_8));
        return header + "." + payload + ".sig";
    }
}
