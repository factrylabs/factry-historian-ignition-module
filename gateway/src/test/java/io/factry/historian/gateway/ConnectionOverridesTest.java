package io.factry.historian.gateway;

import com.inductiveautomation.ignition.common.gson.JsonElement;
import com.inductiveautomation.ignition.common.gson.JsonObject;
import com.inductiveautomation.ignition.common.gson.JsonParser;
import com.inductiveautomation.ignition.gateway.config.ValidationErrors;
import com.inductiveautomation.ignition.gateway.dataroutes.openapi.SchemaUtil;
import com.inductiveautomation.ignition.gateway.model.ProfileStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Host Override and Port Override: where the gateway reaches Factry when that is not what the
 * token says (Docker, NAT, another DNS name). Before, a host or port stored in the profile (by an
 * older form, setup-historians.sh or the config API) silently beat the token's, with no field to
 * see or clear it, and "localhost" or 9876 meant "from the token".
 */
class ConnectionOverridesTest {

    private FakeFactryServer factry;
    private FactryHistoryProvider provider;

    @BeforeEach
    void setUp() throws Exception {
        factry = new FakeFactryServer();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (provider != null) {
            provider.onShutdown();
        }
        factry.close();
    }

    @Test
    void formShowsHostAndPortOverrides() {
        JsonObject properties = SchemaUtil.fromType(FactryHistorianConfig.class).getAsJsonObject("properties");
        assertTrue(properties.has("hostOverride"), properties.toString());
        assertTrue(properties.has("portOverride"), properties.toString());
    }

    /** Ignition's form refuses a cleared number field, so "use the token's port" must be 0, not empty. */
    @Test
    void noPortOverrideIsZeroInTheForm() throws Exception {
        var defaultValue = FactryHistorianConfig.class.getDeclaredField("portOverride").getAnnotation(
                com.inductiveautomation.ignition.gateway.dataroutes.openapi.annotations.DefaultValue.class);
        assertEquals("0", defaultValue.value());
    }

    /** The token names a host the gateway cannot reach; the overrides point at Factry. */
    @Test
    void overridesWinOverTheToken() throws Exception {
        JsonObject config = saved(jwt("http://factry.invalid", 1));
        config.addProperty("hostOverride", "127.0.0.1");
        config.addProperty("portOverride", factry.port());

        assertConnects(config);
    }

    /** Before, localhost meant "from the token", so it could not be chosen. */
    @Test
    void localhostCanBeAnOverride() throws Exception {
        JsonObject config = saved(jwt("http://factry.invalid", factry.port()));
        config.addProperty("hostOverride", "localhost");

        assertConnects(config);
    }

    @Test
    void portOverrideZeroUsesTheTokensPort() throws Exception {
        JsonObject config = saved(jwt("http://127.0.0.1", factry.port()));
        config.addProperty("portOverride", 0);

        assertConnects(config);
    }

    /**
     * A host and port stored by an older version (the form had no field for them) show in the form
     * as overrides, and the next save stores them under the new names.
     */
    @Test
    void olderProfileShowsItsHostAndPortAsOverrides() throws Exception {
        FactryHistorianExtensionPoint ep = new FactryHistorianExtensionPoint();
        JsonObject stored = ep.encode(ep.decode(JsonParser.parseString(
                "{\"token\":\"a.b.c\",\"grpcHost\":\"historian\",\"grpcPort\":8001}"))).getAsJsonObject();

        assertEquals("historian", stored.get("hostOverride").getAsString(), stored.toString());
        assertEquals(8001, stored.get("portOverride").getAsInt(), stored.toString());
        assertFalse(stored.has("grpcHost") || stored.has("grpcPort"), stored.toString());
    }

    /** "localhost" and 9876 were defaults written with every save, not choices: the token decides. */
    @Test
    void olderDefaultsAreNoOverride() throws Exception {
        FactryHistorianExtensionPoint ep = new FactryHistorianExtensionPoint();
        JsonObject stored = ep.encode(ep.decode(JsonParser.parseString(
                "{\"token\":\"a.b.c\",\"grpcHost\":\"localhost\",\"grpcPort\":9876}"))).getAsJsonObject();

        assertTrue(!stored.has("hostOverride") || stored.get("hostOverride").getAsString().isEmpty(), stored.toString());
        assertFalse(stored.has("portOverride") || stored.has("grpcHost") || stored.has("grpcPort"), stored.toString());
    }

    /** An older profile's real override still reaches Factry. */
    @Test
    void olderProfilesHostAndPortStillConnect() throws Exception {
        JsonObject config = saved(jwt("http://factry.invalid", 1));
        config.addProperty("grpcHost", "127.0.0.1");
        config.addProperty("grpcPort", factry.port());

        assertConnects(config);
    }

    @Test
    void saveRefusesAPortOverrideOutOfRange() throws Exception {
        for (int port : new int[]{-1, 65536}) {
            JsonObject config = saved(jwt("http://127.0.0.1", 8001));
            config.addProperty("portOverride", port);

            Optional<ValidationErrors> errors = validate(config);

            assertTrue(errors.isPresent(), "port " + port);
            assertEquals(List.of("portOverride"), errors.get().fieldMessages().stream()
                    .map(ValidationErrors.FieldValidationErrors::fieldName).toList());
        }
    }

    private void assertConnects(JsonElement config) throws Exception {
        provider = new FactryHistoryProvider(FakeFactryClient.gatewayContext(), "Factry",
                new FactryHistorianExtensionPoint().decode(config));
        provider.checkConnection();
        assertEquals(ProfileStatus.RUNNING, provider.statusOnceStarted());
        assertFalse(factry.authorizations.isEmpty());
    }

    private static Optional<ValidationErrors> validate(JsonObject config) throws Exception {
        FactryHistorianExtensionPoint ep = new FactryHistorianExtensionPoint();
        return ep.getSettingsValidator().orElseThrow().validate(ep.decode(config));
    }

    /** Settings as Ignition decodes them from the saved profile; plain text, as the fake Factry. */
    private static JsonObject saved(String token) {
        JsonObject config = new JsonObject();
        config.addProperty("token", token);
        config.addProperty("plainText", true);
        return config;
    }

    /** A collector token; the signature is not checked. */
    private static String jwt(String aud, int port) {
        Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        String header = enc.encodeToString("{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        String payload = enc.encodeToString(("{\"uuid\":\"collector\",\"name\":\"Ignition\","
                + "\"aud\":\"" + aud + "\",\"grpc-port\":\"" + port + "\"}").getBytes(StandardCharsets.UTF_8));
        return header + "." + payload + ".sig";
    }
}
