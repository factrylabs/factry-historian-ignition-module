package io.factry.historian.gateway;

import com.codahale.metrics.MetricRegistry;
import com.google.protobuf.Empty;
import com.inductiveautomation.historian.gateway.interop.TagHistoryDataSinkBridge;
import com.inductiveautomation.ignition.gateway.model.GatewayContext;
import com.inductiveautomation.ignition.gateway.storeforward.StorageKey;
import io.factry.historian.proto.Collector;
import io.factry.historian.proto.HistorianGrpc;
import io.factry.historian.proto.MeasurementRequest;
import io.factry.historian.proto.Measurements;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Store and forward only forwards while its sink accepts. The provider pauses the sink when
 * Factry is unreachable and must resume it on its own once Factry is back: nobody has to open
 * the gateway web UI (which is what calls getStatus()).
 */
class ConnectionCheckTest {

    private Server server;
    private volatile boolean factryUp = true;
    private ScheduledExecutorService scheduler;
    private TagHistoryDataSinkBridge sink;

    /** A Factry that answers the connection test while {@link #factryUp} is set. */
    private class SwitchableHistorian extends HistorianGrpc.HistorianImplBase {
        @Override
        public void getCollector(Empty request, StreamObserver<Collector> observer) {
            if (!factryUp) {
                observer.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            observer.onNext(Collector.newBuilder().setUuid("collector-uuid").build());
            observer.onCompleted();
        }

        /** Answered too, so the test does not depend on which call the connection test makes. */
        @Override
        public void getMeasurements(MeasurementRequest request, StreamObserver<Measurements> observer) {
            if (!factryUp) {
                observer.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            observer.onNext(Measurements.getDefaultInstance());
            observer.onCompleted();
        }
    }

    @BeforeEach
    void start() throws Exception {
        server = NettyServerBuilder.forPort(0).addService(new SwitchableHistorian()).build().start();
        scheduler = Executors.newSingleThreadScheduledExecutor();
    }

    @AfterEach
    void stop() throws Exception {
        scheduler.shutdownNow();
        if (sink != null) {
            sink.shutdown();
        }
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void pausedSinkResumesWithoutAStatusPoll() throws Exception {
        FactryHistoryProvider provider = provider();
        setAccepting(false); // paused while Factry was down

        provider.scheduleConnectionCheck(scheduler, 100);

        assertTrue(within(5_000, sink::isAccepting), "the scheduled check resumes the sink");
    }

    @Test
    void sinkPausesWhenFactryGoesAwayAndResumesWhenItIsBack() throws Exception {
        FactryHistoryProvider provider = provider();
        setAccepting(true);
        provider.scheduleConnectionCheck(scheduler, 100);

        factryUp = false;
        assertTrue(within(10_000, () -> !sink.isAccepting()), "the scheduled check pauses the sink");

        factryUp = true;
        assertTrue(within(10_000, sink::isAccepting), "the scheduled check resumes the sink");
    }

    private FactryHistoryProvider provider() {
        GatewayContext context = gatewayContext();
        FactryHistoryProvider provider = new FactryHistoryProvider(context, "factry", settingsFor(server.getPort()));
        sink = TagHistoryDataSinkBridge.getOrCreate(context, provider.getStorageEngine().orElseThrow(),
                StorageKey.of("factry", "factry"));
        provider.useSink(sink);
        return provider;
    }

    /** Puts the sink in the accepting or paused state, the way the provider does it. */
    private void setAccepting(boolean accepting) throws Exception {
        Method method = sink.getClass().getSuperclass()
                .getDeclaredMethod(accepting ? "initialize" : "uninitialize");
        method.setAccessible(true);
        method.invoke(sink);
        assertEquals(accepting, sink.isAccepting());
    }

    private static boolean within(long millis, BooleanSupplier condition) throws InterruptedException {
        long end = System.currentTimeMillis() + millis;
        while (System.currentTimeMillis() < end) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(20);
        }
        return condition.getAsBoolean();
    }

    private static GatewayContext gatewayContext() {
        // The engines and the sink only ask the context for a metric registry; fail loudly on anything else.
        MetricRegistry registry = new MetricRegistry();
        return (GatewayContext) Proxy.newProxyInstance(
                GatewayContext.class.getClassLoader(), new Class<?>[]{GatewayContext.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("getMetricRegistry")) {
                        return registry;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static FactryHistorianSettings settingsFor(int port) {
        String payload = "{\"uuid\":\"collector-uuid\",\"name\":\"Ignition\","
                + "\"aud\":\"http://localhost\",\"grpc-port\":\"" + port + "\"}";
        String token = "e30." + Base64.getUrlEncoder().withoutPadding()
                .encodeToString(payload.getBytes(StandardCharsets.UTF_8)) + ".sig";
        FactryHistorianSettings settings = new FactryHistorianSettings();
        settings.setToken(token);
        settings.setUseTls(false);
        return settings;
    }
}
