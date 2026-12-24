# syntax=docker/dockerfile:1.6
# Một image dùng chung cho mọi vai trò trong cụm (master / worker / client / web).

############################ Stage 1: build job MapReduce (Java) ############################
FROM maven:3.9-eclipse-temurin-11 AS mr-build
WORKDIR /build
COPY mapreduce/pom.xml ./pom.xml
COPY mapreduce/src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q package -DskipTests

############################ Stage 2: Hadoop + Spark + Python ###############################
FROM eclipse-temurin:11-jdk-jammy

ARG HADOOP_VERSION=3.3.6
ARG SPARK_VERSION=3.5.3
ARG APACHE_MIRROR=https://archive.apache.org/dist

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_LOG_DIR=/opt/hadoop/logs \
    SPARK_HOME=/opt/spark \
    USER=root \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=/usr/bin/python3
ENV PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$PATH \
    PYTHONPATH=$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-src.zip

RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      python3 python3-pip curl procps iputils-ping netcat-openbsd \
 && rm -rf /var/lib/apt/lists/*

# Hadoop (tải 1 lần, Docker cache lại layer này)
RUN curl -fSL --retry 5 "$APACHE_MIRROR/hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz" -o /tmp/hadoop.tgz \
 && tar -xzf /tmp/hadoop.tgz -C /opt \
 && mv /opt/hadoop-$HADOOP_VERSION $HADOOP_HOME \
 && rm -rf /tmp/hadoop.tgz $HADOOP_HOME/share/doc

# Spark (bản build cho Hadoop 3)
RUN curl -fSL --retry 5 "$APACHE_MIRROR/spark/spark-$SPARK_VERSION/spark-$SPARK_VERSION-bin-hadoop3.tgz" -o /tmp/spark.tgz \
 && tar -xzf /tmp/spark.tgz -C /opt \
 && mv /opt/spark-$SPARK_VERSION-bin-hadoop3 $SPARK_HOME \
 && rm /tmp/spark.tgz \
 && ln -s "$(ls $SPARK_HOME/python/lib/py4j-*-src.zip)" $SPARK_HOME/python/lib/py4j-src.zip \
 && sed 's/rootLogger.level = info/rootLogger.level = warn/' $SPARK_HOME/conf/log4j2.properties.template \
      > $SPARK_HOME/conf/log4j2.properties

COPY docker/requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt

# Cấu hình
COPY docker/hadoop-conf/ $HADOOP_CONF_DIR/
COPY docker/hadoop-env.append.sh /tmp/hadoop-env.append.sh
COPY docker/spark-defaults.conf $SPARK_HOME/conf/spark-defaults.conf
COPY docker/entrypoint.sh /entrypoint.sh
RUN sed -i 's/\r$//' /entrypoint.sh /tmp/hadoop-env.append.sh \
 && cat /tmp/hadoop-env.append.sh >> $HADOOP_CONF_DIR/hadoop-env.sh \
 && chmod +x /entrypoint.sh \
 && mkdir -p /hadoop/dfs/name /hadoop/dfs/data /hadoop/tmp $HADOOP_LOG_DIR /opt/jobs

COPY --from=mr-build /build/target/carsales-mr.jar /opt/jobs/carsales-mr.jar

WORKDIR /project
ENTRYPOINT ["/entrypoint.sh"]
CMD ["client"]
