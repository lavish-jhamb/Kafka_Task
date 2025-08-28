#!/bin/bash
BROKER="broker-1:9092"

kafka-topics --bootstrap-server $BROKER --create --if-not-exists \
  --topic input.signals --partitions 3 --replication-factor 2

kafka-topics --bootstrap-server $BROKER --create --if-not-exists \
  --topic output.distances --partitions 3 --replication-factor 2

kafka-topics --bootstrap-server $BROKER --describe
