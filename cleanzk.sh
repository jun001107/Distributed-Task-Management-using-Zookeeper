kill $(jps | grep DistProcess | awk '{print $1}')
kill $(jps | grep DistClient | awk '{print $1}')

ZKSERVER=tr-open-07.cs.mcgill.ca:21846,tr-open-08.cs.mcgill.ca:21846,tr-open-09.cs.mcgill.ca:21846
~/apache-zookeeper-3.8.5-bin/bin/zkCli.sh -server $ZKSERVER <<EOF
delete /dist46/manager
deleteall /dist46/workers
deleteall /dist46/tasks
create /dist46/workers
create /dist46/tasks
quit
EOF