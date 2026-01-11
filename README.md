# ZooKeeper Distributed Task Runner

A lightweight distributed task execution framework built on Apache ZooKeeper.
This project provides a manager/worker architecture that coordinates tasks via
ZooKeeper znodes and includes a sample Monte Carlo Pi computation task.

## What this does
- **Manager election**: each server process tries to create `/dist46/manager`;
  the winner acts as manager, others become workers.
- **Task submission**: a client serializes a `DistTask` and creates a sequential
  znode under `/dist46/tasks`.
- **Scheduling**: the manager watches `/dist46/tasks` and `/dist46/workers`,
  assigning queued tasks to idle workers.
- **Execution**: workers watch their znode, execute assigned tasks, and write
  results to `/dist46/tasks/<task>/result`.
- **Preemption**: workers enforce a time slice (1s) and save intermediate state
  back to the task znode if interrupted, allowing the manager to requeue work.

## Repository layout
- `dist/`: manager/worker runtime (`DistProcess`, `Manager`, `Worker`)
- `clnt/`: client that submits tasks and waits for results
- `task/`: `DistTask` interface and sample `MCPi` implementation
- `cleanzk.sh`: helper script to reset znodes and stop local processes

## Requirements
- **Java 17+** (uses Java records in `WorkerInfo`)
- **Apache ZooKeeper** (scripts expect `zkEnv.sh` to set CLASSPATH)

## Setup
1) Install ZooKeeper and export `ZOOBINDIR` (the `bin/` directory).
```bash
export ZOOBINDIR=~/apache-zookeeper-3.8.5-bin/bin
```

2) Edit the ZooKeeper ensemble connection string in:
- `dist/runsrvr.sh`
- `clnt/runclnt.sh`

3) Ensure base znodes exist (or run `cleanzk.sh` after editing its server list):
```bash
/path/to/zkCli.sh -server host1:port,host2:port,host3:port
create /dist46
create /dist46/workers
create /dist46/tasks
```

## Build
```bash
./task/compiletask.sh
./dist/compilesrvr.sh
./clnt/compileclnt.sh
```

## Run
Start one or more server processes (one will become manager, others workers):
```bash
./dist/runsrvr.sh
```

Submit a task from the client (example: 40,000,000 samples):
```bash
./clnt/runclnt.sh 40000000
```

You should see the estimated value of pi printed by the client once the task
completes.

## Configuration notes
- **ZooKeeper path**: this project uses `/dist46` as its root. Update the code
  if you want a different namespace.
- **Time slicing**: `Worker.TIME_SLICE_S` controls the preemption window.
- **Serialization**: tasks are Java-serialized; task classes must be on the
  worker classpath.

## Safety and cleanup
`cleanzk.sh` will kill local `DistProcess`/`DistClient` instances and delete
`/dist46` znodes. Edit its hard-coded ZooKeeper servers before use.

## License and publishing
Several source files contain course-provided copyright notices that explicitly
restrict redistribution. Review those headers and obtain permission or replace
restricted content before publishing this repository publicly.
