package io.factry.historian.gateway;

import com.inductiveautomation.ignition.common.gson.JsonObject;
import com.inductiveautomation.ignition.common.gson.JsonParser;
import com.inductiveautomation.ignition.gateway.dataroutes.openapi.SchemaUtil;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Guards the (positional) mapping between the config record and the settings bean, so fields
 * — including the custom CA certificate — survive a UI save/load round trip.
 */
class FactryHistorianConfigTest {

    private static final String PEM =
            "-----BEGIN CERTIFICATE-----\nMIIB...test...\n-----END CERTIFICATE-----\n";

    @Test
    void roundTrip_preservesAllFieldsIncludingCustomCaCert() {
        FactryHistorianConfig original = new FactryHistorianConfig(
                FakeSecrets.embedded("the-token"), "historian", 8001, false, false, PEM, true, "/");

        FactryHistorianSettings settings = original.toSettings();
        assertEquals(PEM, settings.getCustomCaCert());

        FactryHistorianConfig back = FactryHistorianConfig.fromSettings(settings);
        assertEquals(original, back, "record round trip through settings must be lossless");
    }

    @Test
    void toSettings_mapsCustomCaCert() {
        FactryHistorianConfig config = new FactryHistorianConfig(
                FakeSecrets.embedded("t"), "", null, true, false, PEM, false, "");
        assertEquals(PEM, config.toSettings().getCustomCaCert());
    }

    /**
     * An older profile's "Use TLS" off becomes Plain Text on: right for a Factry whose gRPC TLS is
     * off, and the token's claim still means TLS against a default Factry. The next save stores
     * plainText and drops useTls.
     */
    @Test
    void olderProfileWithUseTlsOffShowsPlainTextOn() throws Exception {
        FactryHistorianExtensionPoint ep = new FactryHistorianExtensionPoint();
        FactryHistorianSettings settings = ep.decode(JsonParser.parseString("{\"token\":\"a.b.c\",\"useTls\":false}"));

        assertTrue(FactryHistorianConfig.fromSettings(settings).plainText());
        JsonObject stored = ep.encode(settings).getAsJsonObject();
        assertTrue(stored.get("plainText").getAsBoolean(), stored.toString());
        assertFalse(stored.has("useTls"), stored.toString());
    }

    @Test
    void olderProfileWithUseTlsOnIsNotPlainText() throws Exception {
        FactryHistorianExtensionPoint ep = new FactryHistorianExtensionPoint();
        FactryHistorianSettings settings = ep.decode(JsonParser.parseString("{\"token\":\"a.b.c\",\"useTls\":true}"));

        assertFalse(FactryHistorianConfig.fromSettings(settings).plainText());
        assertFalse(ep.encode(settings).getAsJsonObject().has("useTls"));
    }

    /**
     * Ignition's create form shows no defaults, so every checkbox must default to off: Plain Text,
     * not a "Use TLS" that would look off while it saves on.
     */
    @Test
    void formShowsPlainTextAndEveryCheckboxOffByDefault() {
        JsonObject properties = SchemaUtil.fromType(FactryHistorianConfig.class).getAsJsonObject("properties");
        assertTrue(properties.has("plainText"));
        assertFalse(properties.has("useTls"));
        // Every checkbox, and the settings a new profile gets when it is saved untouched.
        FactryHistorianConfig untouched = FactryHistorianConfig.fromSettings(new FactryHistorianSettings());
        int checkboxes = 0;
        for (String name : properties.keySet()) {
            JsonObject property = properties.getAsJsonObject(name);
            if (property.has("type") && "boolean".equals(property.get("type").getAsString())) {
                checkboxes++;
                assertTrue(property.has("default") && !property.get("default").getAsBoolean(),
                        name + " must default to false: " + property);
            }
        }
        assertEquals(3, checkboxes, properties.toString());
        assertFalse(untouched.plainText() || untouched.skipTlsVerification() || untouched.debugLogging());
    }

    /** A stored plainText wins over the legacy useTls, also when both are there (hand-edited config). */
    @Test
    void storedPlainTextWinsOverUseTls() throws Exception {
        FactryHistorianSettings settings = new FactryHistorianExtensionPoint().decode(JsonParser.parseString(
                "{\"token\":\"a.b.c\",\"useTls\":false,\"plainText\":false}"));
        assertFalse(settings.isPlainText());
        settings = new FactryHistorianExtensionPoint().decode(JsonParser.parseString(
                "{\"token\":\"a.b.c\",\"useTls\":true,\"plainText\":true}"));
        assertTrue(settings.isPlainText());
    }

    /** A profile stored without either field (a new one) uses TLS. */
    @Test
    void profileWithoutTlsFieldsIsNotPlainText() throws Exception {
        FactryHistorianSettings settings = new FactryHistorianExtensionPoint().decode(JsonParser.parseString(
                "{\"token\":\"a.b.c\"}"));
        assertFalse(settings.isPlainText());
        assertFalse(FactryHistorianConfig.fromSettings(settings).plainText());
    }
}
