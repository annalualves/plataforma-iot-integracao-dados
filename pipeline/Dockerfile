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

COPY --chown=airflow:root app /opt/app
COPY --chown=airflow:root dags /opt/airflow/dags
ENV PYTHONPATH=/opt/app \
    SPARK_CONF_DIR=/opt/app/spark/conf
