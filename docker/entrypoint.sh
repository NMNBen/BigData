#!/usr/bin/env bash
# Điểm khởi động cho mọi container của cụm. Vai trò (ROLE):
#   master  : NameNode + SecondaryNameNode + ResourceManager + JobHistoryServer
#   worker  : DataNode + NodeManager (dữ liệu và tính toán cùng node => data locality)
#   client  : "edge node" để chạy lệnh hdfs / hadoop jar / spark-submit
#   web     : Web app (FastAPI + giao diện HTML/JS) tại cổng 8080
#   streamlit: dashboard Streamlit cũ (dự phòng) tại cổng 8501
set -euo pipefail
ROLE="${1:-client}"
mkdir -p "$HADOOP_LOG_DIR"

keep_alive() {
  sleep 3
  exec tail -n 0 -F "$HADOOP_LOG_DIR"/*.log
}

case "$ROLE" in
  master)
    if [ ! -d /hadoop/dfs/name/current ]; then
      echo ">> Lần chạy đầu tiên: format NameNode"
      hdfs namenode -format -force -nonInteractive
    fi
    hdfs --daemon start namenode
    hdfs --daemon start secondarynamenode
    yarn --daemon start resourcemanager
    (
      hdfs dfsadmin -safemode wait
      hdfs dfs -mkdir -p /tmp /user/root /carsales /spark
      hdfs dfs -chmod 1777 /tmp
      mapred --daemon start historyserver
      echo ">> Cụm Hadoop đã sẵn sàng"
    ) &
    keep_alive
    ;;
  worker)
    hdfs --daemon start datanode
    yarn --daemon start nodemanager
    keep_alive
    ;;
  client)
    echo ">> Client sẵn sàng. Dùng: docker compose exec client bash"
    exec sleep infinity
    ;;
  web)
    exec uvicorn server:app --app-dir /project/web --host 0.0.0.0 --port 8080 --log-level warning
    ;;
  streamlit)
    exec streamlit run /project/web/streamlit_app.py --server.address=0.0.0.0 --server.port=8501 \
      --server.headless=true --browser.gatherUsageStats=false
    ;;
  *)
    exec "$@"
    ;;
esac
