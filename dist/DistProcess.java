/*
Copyright
All materials provided to the students as part of this course is the property of respective authors. Publishing them to third-party (including websites) is prohibited. Students may save it for their personal use, indefinitely, including personal cloud storage spaces. Further, no assessments published as part of this course may be shared with anyone else. Violators of this copyright infringement may face legal actions in addition to the University disciplinary proceedings.
©2022, Joseph D’Silva; ©2024, Bettina Kemme; ©2025, Olivier Michaud
*/

import ch.qos.logback.classic.LoggerContext;
import org.apache.zookeeper.*;
import org.apache.zookeeper.KeeperException.NodeExistsException;
import org.apache.zookeeper.ZooDefs.Ids;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.UnknownHostException;
import java.util.concurrent.CountDownLatch;

// TODO
// Replace XX with your group number.
// You may have to add other interfaces such as for threading, etc., as needed.
// This class will contain the logic for both your manager process as well as the worker processes.
//  Make sure that the callbacks and watch do not conflict between your manager's logic and worker's logic.
//		This is important as both the manager and worker may need same kind of callbacks and could result
//			with the same callback functions.
//	For simplicity, so far all the code in a single class (including the callbacks).
//		You are free to break it apart into multiple classes, if that is your programming style or helps
//		you manage the code more modularly.
//	REMEMBER !! Managers and Workers are also clients of ZK and the ZK client library is single thread - Watches & CallBacks should not be used for time consuming tasks.
//		In particular, if the process is a worker, Watches & CallBacks should only be used to assign the "work" to a separate thread inside your program.
public class DistProcess {
    private static final Logger logger = LoggerFactory.getLogger(DistProcess.class);

    private final CountDownLatch latch = new CountDownLatch(1);
    private final String zkServer;
    private final String processInfo;

    private ZooKeeper zk;
    private boolean isManager = false;
    private boolean initialized = false;


    DistProcess(String zkServer) {
        this.zkServer = zkServer;
        processInfo = ManagementFactory.getRuntimeMXBean().getName();
        logger.info("DISTAPP : ZK Connection information : {}", zkServer);
        logger.info("DISTAPP : Process information : {}", processInfo);
    }

    public static void main(String[] args) throws Exception {
        DistProcess dt = new DistProcess(System.getenv("ZKSERVER"));
        dt.startProcess();
        dt.latch.await();
    }

    void startProcess() throws IOException {
        zk = new ZooKeeper(zkServer, 10000, this::handleSessionEvent); //connect to ZK.
    }

    private void initialize() {
        try {
            try {
                runForManager();    // See if you can become the manager (i.e, no other manager exists)
                isManager = true;
                Manager manager = new Manager(zk);
                manager.initialize();

            } catch (NodeExistsException nee) {
                isManager = false;
                Worker worker = new Worker(zk, processInfo);
                worker.initialize();
            }
        } catch (UnknownHostException | InterruptedException | KeeperException e) {
            logger.error(String.valueOf(e));
        }

        logger.info("DISTAPP : Role :  I will be functioning as {}", isManager ? "manager" : "worker");
        initialized = true;
    }

    // Try to become the manager.
    private void runForManager() throws UnknownHostException, KeeperException, InterruptedException {
        // Try to create an ephemeral node to be the manager, put the hostname and pid of this process as the data.
        // This is an example of Synchronous API invocation as the function waits for the execution and no callback is involved.
        zk.create("/dist46/manager", processInfo.getBytes(), Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
    }

    private void handleSessionEvent(WatchedEvent event) {
        if (event.getState() == Watcher.Event.KeeperState.SyncConnected && !initialized) {
            logger.info("Received SyncConnected event, initializing...");
            initialize();
        } else if (event.getState() == Watcher.Event.KeeperState.Expired) {
            logger.info("Received Expired event, stopping the process...");
            latch.countDown();
        }
    }
}
