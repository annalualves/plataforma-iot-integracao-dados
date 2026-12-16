# Imagem do pipeline: Airflow + Java + PySpark (Spark em modo local).
# Os jobs Spark ficam em app/spark e rodam com spark-submit dentro deste mesmo container.
FROM apache/airflow:3.3.2-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && apt-get clean && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /usr/lib/jvm/java-17
ENV JAVA_HOME=/usr/lib/jvm/java-17

USER airflow
COPY pipeline/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt

# Conectores S3A (versões casadas com o Hadoop 3.3.4 embutido no PySpark 3.5),
# baixados no build para o Spark não depender de internet ao rodar.
RUN JARS=$(python -c "import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") \
    && curl -fsSL -o "$JARS/hadoop-aws-3.3.4.jar" \
       https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -fsSL -o "$JARS/aws-java-sdk-bundle-1.12.262.jar" \
       https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Conector Kafka do Spark Structured Streaming (Entrega 3), com as versões de
# kafka-clients e commons-pool2 que o Spark 3.5.9 declara como dependência.
RUN JARS=$(python -c "import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") \
    && M=https://repo1.maven.org/maven2 \
    && curl -fsSL -o "$JARS/spark-sql-kafka-0-10_2.12-3.5.9.jar" \
       $M/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.9/spark-sql-kafka-0-10_2.12-3.5.9.jar \
    && curl -fsSL -o "$JARS/spark-token-provider-kafka-0-10_2.12-3.5.9.jar" \
       $M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.9/spark-token-provider-kafka-0-10_2.12-3.5.9.jar \
    && curl -fsSL -o "$JARS/kafka-clients-3.4.1.jar" \
       $M/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    && curl -fsSL -o "$JARS/commons-pool2-2.11.1.jar" \
       $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

# checkpoint do streaming (o volume herda o dono desta pasta: o usuário airflow)
RUN mkdir -p /opt/airflow/checkpoints

COPY --chown=airflow:root app /opt/app
COPY --chown=airflow:root dags /opt/airflow/dags
ENV PYTHONPATH=/opt/app \
    SPARK_CONF_DIR=/opt/app/spark/conf
