#!/bin/bash

spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
  src/named_entity_resolver_app.py
