FROM spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
RUN apt-get update -y && apt-get install -y --no-install-recommends wget python3-pip \
    && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir numpy==1.26.4 pandas==2.2.2 pyarrow==16.1.0 \
        matplotlib==3.8.4 seaborn==0.13.2 plotly==5.22.0 kafka-python==2.0.2 \
    && mkdir -p /opt/spark/jars-extra /opt/app /opt/results \
    && cd /opt/spark/jars \
    && wget -q https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
    && wget -q https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
    && wget -q https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    && wget -q https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

ENV PATH=$PATH:/opt/spark/bin:/opt/spark/sbin \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3
WORKDIR /opt/app
