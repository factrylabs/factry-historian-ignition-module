package io.factry.historian.gateway;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class FactryHistorianSettingsTest {

    private FactryHistorianSettings validSettings() {
        FactryHistorianSettings s = new FactryHistorianSettings();
        s.setCollectorUUID("550e8400-e29b-41d4-a716-446655440000");
        s.setCollectorName("Ignition");
        s.setGrpcHost("historian.example.com");
        s.setGrpcPort(8001);
        return s;
    }

    // --- valid settings ---

    @Test
    void validate_validSettings_noException() {
        assertDoesNotThrow(() -> validSettings().validate());
    }

    @Test
    void validate_defaults_failsOnMissingCollectorUUID() {
        FactryHistorianSettings s = new FactryHistorianSettings();
        // defaults have empty collectorUUID
        assertThrows(IllegalArgumentException.class, s::validate);
    }

    // --- collectorUUID ---

    @Test
    void validate_nullCollectorUUID() {
        FactryHistorianSettings s = validSettings();
        s.setCollectorUUID(null);
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, s::validate);
        assertTrue(e.getMessage().contains("Collector ID"));
    }

    @Test
    void validate_emptyCollectorUUID() {
        FactryHistorianSettings s = validSettings();
        s.setCollectorUUID("");
        assertThrows(IllegalArgumentException.class, s::validate);
    }

    @Test
    void validate_blankCollectorUUID() {
        FactryHistorianSettings s = validSettings();
        s.setCollectorUUID("   ");
        assertThrows(IllegalArgumentException.class, s::validate);
    }

    // --- grpcHost ---

    @Test
    void validate_nullHost() {
        FactryHistorianSettings s = validSettings();
        s.setGrpcHost(null);
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, s::validate);
        assertTrue(e.getMessage().contains("Host"));
    }

    @Test
    void validate_emptyHost() {
        FactryHistorianSettings s = validSettings();
        s.setGrpcHost("");
        assertThrows(IllegalArgumentException.class, s::validate);
    }

    // --- grpcPort ---

    @Test
    void validate_portZero() {
        FactryHistorianSettings s = validSettings();
        s.setGrpcPort(0);
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, s::validate);
        assertTrue(e.getMessage().contains("Port"));
    }

    @Test
    void validate_portNegative() {
        FactryHistorianSettings s = validSettings();
        s.setGrpcPort(-1);
        assertThrows(IllegalArgumentException.class, s::validate);
    }

    @Test
    void validate_portTooHigh() {
        FactryHistorianSettings s = validSettings();
        s.setGrpcPort(65536);
        assertThrows(IllegalArgumentException.class, s::validate);
    }

    @Test
    void validate_portBoundaryLow() {
        FactryHistorianSettings s = validSettings();
        s.setGrpcPort(1);
        assertDoesNotThrow(s::validate);
    }

    @Test
    void validate_portBoundaryHigh() {
        FactryHistorianSettings s = validSettings();
        s.setGrpcPort(65535);
        assertDoesNotThrow(s::validate);
    }

    // --- TLS ---

    /** Plain Text on means plain text only without the claim, Skip TLS Verification or a Custom CA. */
    @Test
    void tlsIsUsedUnlessPlainTextIsOnAndNothingElseNeedsIt() throws Exception {
        assertTrue(tls(false, false, false, null));
        assertFalse(tls(true, false, false, null));
        assertTrue(tls(true, true, false, null));
        assertTrue(tls(true, false, true, null));
        assertTrue(tls(true, false, false, TestTls.caPem()));
        assertFalse(tls(true, false, false, "  "));
    }

    private static boolean tls(boolean plainText, boolean claim, boolean skip, String customCa) {
        FactryHistorianSettings s = new FactryHistorianSettings();
        s.setPlainText(plainText);
        s.setSkipTlsVerification(skip);
        s.setCustomCaCert(customCa);
        s.applyTokenDefaults(claimJwt(claim));
        return s.usesTls();
    }

    @Test
    void theTokensCertificateClaimIsRead() {
        FactryHistorianSettings s = new FactryHistorianSettings();
        s.applyTokenDefaults(claimJwt(true));
        assertTrue(s.usesFactryCertificate());
        FactryHistorianSettings without = new FactryHistorianSettings();
        without.applyTokenDefaults(claimJwt(false));
        assertFalse(without.usesFactryCertificate());
    }

    private static String claimJwt(boolean claim) {
        java.util.Base64.Encoder enc = java.util.Base64.getUrlEncoder().withoutPadding();
        String payload = "{\"uuid\":\"u\",\"name\":\"n\",\"aud\":\"http://localhost\",\"grpc-port\":\"8001\","
                + "\"use-self-signed-certificate\":" + claim + "}";
        return "e30." + enc.encodeToString(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8)) + ".sig";
    }

    // --- token ---

    @Test
    void applyTokenDefaults_tokenThatIsNotAJwt_failsWithoutShowingTheToken() {
        for (String token : new String[]{"eyJhbGciOi\"quoted\".eyJ1dWlkIjoi.secretPart", "onlyOnePart", "a.b", "a.b.c.d"}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> new FactryHistorianSettings().applyTokenDefaults(token));
            assertTrue(e.getMessage().startsWith("Invalid token: not a valid JWT"));
            assertFalse(e.getMessage().contains("secretPart") || e.getMessage().contains("onlyOnePart"));
        }
    }

    @Test
    void applyTokenDefaults_blankToken_fails() {
        for (String token : new String[]{null, "", " \n "}) {
            assertThrows(IllegalArgumentException.class, () -> new FactryHistorianSettings().applyTokenDefaults(token));
        }
    }

    // --- custom CA certificate ---

    @Test
    void validate_blankCustomCaCert_ok() {
        FactryHistorianSettings s = validSettings();
        s.setCustomCaCert("");
        assertDoesNotThrow(s::validate);
    }

    @Test
    void validate_invalidCustomCaCert_fails() {
        FactryHistorianSettings s = validSettings();
        s.setCustomCaCert("-----BEGIN CERTIFICATE-----\nnot base64\n-----END CERTIFICATE-----");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, s::validate);
        assertTrue(e.getMessage().toLowerCase().contains("custom ca certificate"), e.getMessage());
    }

    @Test
    void toString_leavesTheTokenOut() {
        FactryHistorianSettings s = validSettings();
        s.setToken("header.payload.signature");
        assertFalse(s.toString().contains("signature"));
    }
}
