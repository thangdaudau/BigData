FROM apache/spark:4.2.1-scala2.13-java21-python3-ubuntu

USER root

# Phiên bản lấy từ pom của Spark 4.2.1 (spark-parent) và Hadoop 3.5.0 (hadoop-project)
ARG SPARK_VERSION=4.2.1
ARG SCALA_BINARY=2.13
ARG KAFKA_VERSION=3.9.2
ARG COMMONS_POOL2_VERSION=2.13.1
ARG HADOOP_VERSION=3.5.0
ARG AWS_SDK_V2_VERSION=2.35.4
ARG S3_ANALYTICS_ACCELERATOR_VERSION=1.3.1
ARG MAVEN=https://repo.maven.apache.org/maven2

# Kafka connector, S3A (image gốc đã có hadoop-client 3.5.0, chưa có hadoop-aws) và spark-hadoop-cloud
# (ghi checkpoint streaming thẳng lên S3, config.spark_session)
RUN set -eux; \
    cd /opt/spark/jars; \
    for path in \
      "org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
      "org/apache/spark/spark-hadoop-cloud_${SCALA_BINARY}/${SPARK_VERSION}/spark-hadoop-cloud_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
      "org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
      "org/apache/kafka/kafka-clients/${KAFKA_VERSION}/kafka-clients-${KAFKA_VERSION}.jar" \
      "org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
      "org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar" \
      "software/amazon/awssdk/bundle/${AWS_SDK_V2_VERSION}/bundle-${AWS_SDK_V2_VERSION}.jar" \
      "software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/${S3_ANALYTICS_ACCELERATOR_VERSION}/analyticsaccelerator-s3-${S3_ANALYTICS_ACCELERATOR_VERSION}.jar"; \
    do curl -fsSLO "${MAVEN}/${path}"; done

COPY docker/spark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Code của hệ thống; compose gắn ./src đè lên thư mục này để sửa code không phải build lại
COPY --chown=spark:spark src /opt/spark/apps/src
ENV PYTHONPATH=/opt/spark/apps/src
# In log ngay (không gom vào bộ đệm), để `kubectl logs` thấy log khi tiến trình đang chạy
ENV PYTHONUNBUFFERED=1

USER spark
WORKDIR /opt/spark/apps
