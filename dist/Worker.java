import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.*;

class Worker {
    private static final Logger logger = LoggerFactory.getLogger(Worker.class);
    private static final int TIME_SLICE_S = 1;

    private final ZooKeeper zk;
    private final String processInfo;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    Worker(ZooKeeper zk, String processInfo) {
        this.zk = zk;
        this.processInfo = processInfo;
    }

    void initialize() {
        registerWorkerAsync();
        getWorkerInfoAndWatchAsync();
    }

    private void registerWorkerAsync() {
        try {
            WorkerInfo workerInfo = new WorkerInfo(processInfo, WorkerInfo.WorkerStatus.IDLE, null);
            logger.info("Registering process as worker, updating worker info: {}", workerInfo);
            zk.create("/dist46/workers/" + processInfo, Utils.toBytes(workerInfo), ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
        } catch (IOException | InterruptedException | KeeperException e) {
            logger.error(String.valueOf(e));
        }
    }

    private void getWorkerInfoAndWatchAsync() {
        logger.info("Getting worker info and watching for changes at /dist46/workers/{}...", processInfo);
        zk.getData("/dist46/workers/" + processInfo, this::handleWorkerInfoChangeEvent, this::processGetWorkerInfoResult, null);
    }

    private void handleWorkerInfoChangeEvent(WatchedEvent event) {
        if (event.getType() == Watcher.Event.EventType.NodeDataChanged) {
            logger.info("Worker info changed: {}", event.getPath());
            getWorkerInfoAndWatchAsync();
        }
    }

    private void processGetWorkerInfoResult(int rc, String path, Object ctx, byte[] data, Stat stat) {
        if (rc == KeeperException.Code.OK.intValue()) {
            try {
                WorkerInfo workerInfo = (WorkerInfo) Utils.fromBytes(data);
                if (workerInfo.status() == WorkerInfo.WorkerStatus.STARTED) {
                    zk.getData("/dist46/tasks/" + workerInfo.assignedTask(), null, this::processGetAssignedTaskResult, null);
                }
            } catch (IOException | ClassNotFoundException e) {
                logger.error(String.valueOf(e));
            }
        }
    }

    private void processGetAssignedTaskResult(int rc, String path, Object ctx, byte[] data, Stat stat) {
        if (rc == KeeperException.Code.OK.intValue()) {
            logger.info("Submitting task {} for execution...", path);
            Future<?> future = executor.submit(() -> {
                try {
                    DistTask task = (DistTask) Utils.fromBytes(data);
                    try {
                        task.compute();

                        logger.info("Task completed! Uploading result to {}/result", path);
                        zk.create(path + "/result", Utils.toBytes(task), ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);

                        WorkerInfo workerInfo = new WorkerInfo(processInfo, WorkerInfo.WorkerStatus.IDLE, null);
                        logger.info("Updating worker info: {}", workerInfo);
                        zk.setData("/dist46/workers/" + processInfo, Utils.toBytes(workerInfo), -1, null, null);
                    } catch (InterruptedException e) {
                        logger.info("Task was interrupted, saving intermediate results to: {}", path);
                        zk.setData(path, Utils.toBytes(task), -1, this::handleUpdateTaskResult, null);
                    }

                } catch (KeeperException | IOException | ClassNotFoundException e) {
                    logger.error(String.valueOf(e));
                }
            });

            scheduler.schedule(() -> future.cancel(true), TIME_SLICE_S, TimeUnit.SECONDS);
        }
    }

    private void handleUpdateTaskResult(int rc, String path, Object ctx, Stat stat) {
        String taskName = path.substring(path.lastIndexOf('/') + 1);
        WorkerInfo workerInfo = new WorkerInfo(processInfo, WorkerInfo.WorkerStatus.IDLE_INTERRUPTED, taskName);
        logger.info("Finished saving intermediate results, updating worker info: {}", workerInfo);

        try {
            zk.setData("/dist46/workers/" + processInfo, Utils.toBytes(workerInfo), -1, null, null);
        } catch (IOException e) {
            logger.error(String.valueOf(e));
        }
    }
}
