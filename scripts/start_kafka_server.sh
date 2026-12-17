#!/bin/bash

if [[ ! -L kafka ]]; then
    # replace with your own kafka installation, if it differs
    ln -sf kafka_2.13-4.3.1 kafka
fi

if [[ ! -L logstash ]]; then
    # replace with your own logstash installation, if it differs
    ln -sf logstash-9.5.6 logstash
fi

export KAFKA_CLUSTER_ID="$(kafka/bin/kafka-storage.sh random-uuid)";
kafka/bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
kafka/bin/kafka-server-start.sh config/server.properties 1>/dev/null
