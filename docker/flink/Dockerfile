FROM flink:1.18.1-scala_2.12-java11

RUN apt-get update -y && apt-get install -y --no-install-recommends python3 python3-pip python3-dev \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir apache-flink==1.18.1 kafka-python==2.0.2 folium==0.17.0 \
        pandas requests matplotlib

RUN wget -q -P /opt/flink/lib \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar

RUN mkdir -p /opt/app && chown -R flink:flink /opt/app
WORKDIR /opt/app
