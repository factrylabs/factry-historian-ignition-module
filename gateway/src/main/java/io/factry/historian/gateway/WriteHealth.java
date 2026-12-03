package io.factry.historian.gateway;

import com.inductiveautomation.ignition.gateway.model.ProfileStatus;
import io.grpc.Status;

import java.util.function.LongSupplier;

/** Stub: the status follows the connection check only, as before; writes are not judged yet. */
final class WriteHealth {
    private volatile boolean connected;

    WriteHealth() {
        this("");
    }

    WriteHealth(String profileName) {
        this(profileName, System::currentTimeMillis);
    }

    WriteHealth(String profileName, LongSupplier clock) {
    }

    void connectionChecked(boolean connected) {
        this.connected = connected;
    }

    ProfileStatus status() {
        return connected ? ProfileStatus.RUNNING : ProfileStatus.ERRORED;
    }

    void writeAccepted() {
    }

    void writeFailed(Status status, int points) {
    }

    boolean writesFailing() {
        return false;
    }

    void clearWrites() {
    }

    void rename(String profileName) {
    }
}
