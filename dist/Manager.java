import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.function.Predicate;

class Manager {
    private static final Logger logger = LoggerFactory.getLogger(Manager.class);

    private final ZooKeeper zk;
    private final Map<String, WorkerInfo> workers = new HashMap<>();
    private final Set<String> tasks = new HashSet<>();
    private final SequencedSet<String> queue = new LinkedHashSet<>();

    Manager(ZooKeeper zk) {
        this.zk = zk;
    }

    void initialize() {
        getTasksAndWatchAsync();
        getWorkersAndWatchAsync();
    }

    private void getTasksAndWatchAsync() {
        zk.getChildren("/dist46/tasks", this::handleTasksChangedEvent, this::processGetTasksResult, null);
    }

    private void handleTasksChangedEvent(WatchedEvent event) {
        logger.info("Handing tasks changed event: {}", event);
        assert event.getPath().equals("/dist46/tasks");
        if (event.getType() == Watcher.Event.EventType.NodeChildrenChanged) {
            getTasksAndWatchAsync();
        }
    }

    private void processGetTasksResult(int rc, String path, Object ctx, List<String> children) {
        if (rc != KeeperException.Code.OK.intValue()) {
            logger.warn("Get tasks failed with return code {}", rc);
            return;
        }

        children.stream().filter(Predicate.not(tasks::contains)).sorted().forEach(task -> {
            logger.info("Adding new task {} to queue...", task);
            queue.add(task);
        });

        tasks.addAll(children);
        assignTasks();
    }

    private void assignTasks() {
        for (Map.Entry<String, WorkerInfo> entry : workers.entrySet()) {
            if (queue.isEmpty()) {
                break;
            }

            if (entry.getValue().status() == WorkerInfo.WorkerStatus.STARTED) {
                continue;
            }

            String task = queue.removeFirst();
            WorkerInfo workerInfo = new WorkerInfo(entry.getKey(), WorkerInfo.WorkerStatus.STARTED, task);
            logger.info("Assigning task {} to worker {}", task, entry.getKey());

            try {
                zk.setData("/dist46/workers/" + entry.getKey(), Utils.toBytes(workerInfo), -1, this::processAssignTaskResult, null);
                entry.setValue(workerInfo);
            } catch (IOException e) {
                logger.error(String.valueOf(e));
            }
        }
    }

    private void processAssignTaskResult(int rc, String path, Object ctx, Stat stat) {
        if (rc == KeeperException.Code.OK.intValue()) {
            logger.info("Successfully assigned task to worker {}", path);
        } else {
            logger.warn("Unable to assign task to worker {}, rc = {}", path, rc);
        }
    }

    private void getWorkersAndWatchAsync() {
        zk.getChildren("/dist46/workers", this::handleWorkersChangedEvent, this::processGetWorkersResult, null);
    }

    private void handleWorkersChangedEvent(WatchedEvent event) {
        logger.info("Handling workers changed event...");
        if (event.getType() == Watcher.Event.EventType.NodeChildrenChanged) {
            getWorkersAndWatchAsync();
        }
    }

    private void processGetWorkersResult(int rc, String path, Object ctx, List<String> children) {
        if (rc != KeeperException.Code.OK.intValue()) {
            logger.warn("Get workers failed with return code {}", rc);
            return;
        }

        workers.keySet().retainAll(children);
        for (String child : children) {
            if (!workers.containsKey(child)) {
                zk.getData(path + "/" + child, this::handleWorkerInfoChangeEvent, this::processGetWorkerInfoResult, null);
            }
        }
    }

    private void handleWorkerInfoChangeEvent(WatchedEvent event) {
        if (event.getType() == Watcher.Event.EventType.NodeDataChanged) {
            logger.info("Worker info changed: {}", event.getPath());
            zk.getData(event.getPath(), this::handleWorkerInfoChangeEvent, this::processGetWorkerInfoResult, null);
        }
    }

    private void processGetWorkerInfoResult(int rc, String path, Object ctx, byte[] data, Stat stat) {
        if (rc != KeeperException.Code.OK.intValue()) {
            logger.warn("Get worker info failed with return code {}", rc);
            return;
        }

        try {
            WorkerInfo workerInfo = (WorkerInfo) Utils.fromBytes(data);
            logger.info("Worker info: {}", workerInfo);
            if (workerInfo.status() == WorkerInfo.WorkerStatus.IDLE_INTERRUPTED) {
                // Put the assigned task back in the queue
                logger.info("Worker {} was interrupted, putting task {} back into queue...", workerInfo.id(), workerInfo.assignedTask());
                queue.add(workerInfo.assignedTask());
            }
            workers.put(workerInfo.id(), workerInfo);
            assignTasks();
        } catch (IOException | ClassNotFoundException e) {
            logger.error(String.valueOf(e));
        }
    }
}
