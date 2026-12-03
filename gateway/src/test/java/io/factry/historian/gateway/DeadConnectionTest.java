package io.factry.historian.gateway;

import io.factry.historian.proto.Collector;
import io.factry.historian.proto.Collectors;
import io.factry.historian.proto.GetCollectorsRequest;
import io.factry.historian.proto.HistorianGrpc;
import io.factry.historian.proto.MeasurementRequest;
import io.factry.historian.proto.Measurements;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A connection the network dropped without closing it (a firewall or NAT that forgot it) still
 * looks ready to gRPC, and every call on it waits until TCP gives up. A failed connection test
 * must drop it, so the next call opens a new connection.
 */
class DeadConnectionTest {

    private Server server;

    /** Answers the connection test and GetCollectors. */
    private static class Historian extends HistorianGrpc.HistorianImplBase {
        @Override
        public void getMeasurements(MeasurementRequest request, StreamObserver<Measurements> observer) {
            observer.onNext(Measurements.getDefaultInstance());
            observer.onCompleted();
        }

        @Override
        public void getCollector(com.google.protobuf.Empty request, StreamObserver<Collector> observer) {
            observer.onNext(Collector.getDefaultInstance());
            observer.onCompleted();
        }

        @Override
        public void getCollectors(GetCollectorsRequest request, StreamObserver<Collectors> observer) {
            observer.onNext(Collectors.getDefaultInstance());
            observer.onCompleted();
        }
    }

    @BeforeEach
    void startServer() throws Exception {
        server = NettyServerBuilder.forPort(0).addService(new Historian()).build().start();
    }

    @AfterEach
    void stopServer() throws Exception {
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void failedConnectionTestDropsADeadConnection() throws Exception {
        SilentDropProxy proxy = new SilentDropProxy(server.getPort());
        FactryGrpcClient viaProxy = new FactryGrpcClient("localhost", proxy.port(), "collector-uuid",
                "token", false, false, null);
        try {
            assertTrue(viaProxy.testConnection());

            // The network drops the connection without closing it: no FIN, no RST.
            proxy.dropExistingConnections();
            assertFalse(viaProxy.testConnection());

            // The next call must open a new connection instead of waiting on the dead one.
            assertTimeoutPreemptively(Duration.ofSeconds(3), () -> assertDoesNotThrow(viaProxy::getCollectors));
        } finally {
            // Proxy first: closing its sockets ends a call still waiting on the dead connection.
            proxy.close();
            viaProxy.shutdown();
        }
    }

    /**
     * TCP proxy whose existing connections can be made to swallow every byte while staying open,
     * like a connection a firewall or NAT forgot. New connections still go through.
     */
    private static class SilentDropProxy implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket(0);
        private final List<AtomicBoolean> links = new CopyOnWriteArrayList<>();
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();

        SilentDropProxy(int targetPort) throws Exception {
            Thread accept = new Thread(() -> {
                try {
                    while (true) {
                        Socket in = listener.accept();
                        Socket out = new Socket("localhost", targetPort);
                        sockets.add(in);
                        sockets.add(out);
                        AtomicBoolean dropped = new AtomicBoolean();
                        links.add(dropped);
                        pump(in, out, dropped);
                        pump(out, in, dropped);
                    }
                } catch (Exception closed) {
                    // listener closed
                }
            });
            accept.setDaemon(true);
            accept.start();
        }

        int port() {
            return listener.getLocalPort();
        }

        void dropExistingConnections() {
            for (AtomicBoolean dropped : links) {
                dropped.set(true);
            }
        }

        private static void pump(Socket from, Socket to, AtomicBoolean dropped) {
            Thread t = new Thread(() -> {
                byte[] buf = new byte[8192];
                try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
                    int n;
                    while ((n = in.read(buf)) >= 0) {
                        if (!dropped.get()) {
                            out.write(buf, 0, n);
                            out.flush();
                        }
                    }
                } catch (Exception closed) {
                    // socket closed
                }
            });
            t.setDaemon(true);
            t.start();
        }

        @Override
        public void close() throws Exception {
            listener.close();
            for (Socket s : sockets) {
                s.close();
            }
        }
    }
}
