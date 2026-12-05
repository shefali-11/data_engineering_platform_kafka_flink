FROM flink:2.1.0-scala_2.12-java17

RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop \
    && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar \
       /opt/flink/plugins/s3-fs-hadoop/