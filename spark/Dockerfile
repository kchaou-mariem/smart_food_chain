# Spark 3.5.3 (Java 17, Python 3.10) + connecteur Kafka embarqué (pas de téléchargement au démarrage)
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN apt-get update && apt-get install -y --no-install-recommends curl python3-pip && rm -rf /var/lib/apt/lists/*
# pandas/pyarrow : référentiels et export Parquet ; numpy compatible avec pandas 2.0.3
RUN pip3 install --no-cache-dir pandas==2.0.3 pyarrow==12.0.1 numpy==1.24.4 psycopg2-binary==2.9.9
ARG SV=3.5.3
RUN cd /opt/spark/jars && \
    curl -fsSLO https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/${SV}/spark-sql-kafka-0-10_2.12-${SV}.jar && \
    curl -fsSLO https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SV}/spark-token-provider-kafka-0-10_2.12-${SV}.jar && \
    curl -fsSLO https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -fsSLO https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
RUN mkdir -p /checkpoints /landing /app
WORKDIR /app
