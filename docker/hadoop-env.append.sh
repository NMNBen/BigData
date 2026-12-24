
# ---- Thêm bởi dự án car-sales-hadoop: giới hạn heap cho các daemon (chạy trên laptop) ----
export JAVA_HOME=${JAVA_HOME:-/opt/java/openjdk}
export HDFS_NAMENODE_OPTS="-Xmx512m"
export HDFS_SECONDARYNAMENODE_OPTS="-Xmx256m"
export HDFS_DATANODE_OPTS="-Xmx256m"
export YARN_RESOURCEMANAGER_OPTS="-Xmx512m"
export YARN_NODEMANAGER_OPTS="-Xmx256m"
export MAPRED_HISTORYSERVER_OPTS="-Xmx256m"
