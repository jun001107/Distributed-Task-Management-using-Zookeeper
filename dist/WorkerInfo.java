import java.io.Serializable;

public record WorkerInfo(String id, WorkerStatus status, String assignedTask) implements Serializable {
    enum WorkerStatus {
        IDLE,
        IDLE_INTERRUPTED,
        STARTED
    }
}
