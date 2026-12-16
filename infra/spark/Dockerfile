# Spark 3.5 + Delta 3.2 sous Linux (Delta ne s'écrit pas sous Windows sans winutils.exe).
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 -r /tmp/requirements.txt

COPY requirements-qualite.txt /tmp/requirements-qualite.txt
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 -r /tmp/requirements-qualite.txt

# Connecteurs placés dans le classpath de Spark : disponibles sans téléchargement au démarrage.
ENV MAVEN=https://repo1.maven.org/maven2 \
    JARS=/usr/local/lib/python3.11/site-packages/pyspark/jars
ADD ${MAVEN}/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar ${JARS}/
ADD ${MAVEN}/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar ${JARS}/
ADD ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar ${JARS}/
ADD ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ${JARS}/
ADD ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar ${JARS}/
ADD ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar ${JARS}/
ADD ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar ${JARS}/
ADD ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ${JARS}/

# Pilote JDBC Postgres (export de la Gold, C-01). Place apres les couches lourdes pour garder le cache.
ADD ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ${JARS}/

# delta-spark (configure_spark_with_delta_pip) fait résoudre son paquet par Ivy au démarrage de la
# JVM, même si le JAR est déjà là : sans réseau, Spark ne démarrait pas. On remplit le cache ici.
RUN python -c "from delta import configure_spark_with_delta_pip as c; from pyspark.sql import SparkSession as S; c(S.builder.master('local[1]')).getOrCreate().stop()"

COPY spark-defaults.conf /etc/spark/spark-defaults.conf
ENV SPARK_CONF_DIR=/etc/spark \
    GIT_PYTHON_REFRESH=quiet \
    PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8
WORKDIR /work
