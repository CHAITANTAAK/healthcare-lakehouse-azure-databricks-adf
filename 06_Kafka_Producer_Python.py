# Databricks notebook source
# Install Kafka library
%pip install kafka-python

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

# pip install kafka-python
from kafka import KafkaProducer
import json, time, random

producer = KafkaProducer(
    bootstrap_servers=['eh-healthcare-ns.servicebus.windows.net:9093'],
    security_protocol='SASL_SSL',
    sasl_mechanism='PLAIN',
    sasl_plain_username='$ConnectionString',
    sasl_plain_password='YOUR_EVENT_HUB_CONNECTION_STRING',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

for i in range(1, 11):
    data = {
        "patient_id": 9001 + i,
        "heart_rate": random.randint(65, 110),
        "spo2": random.randint(94, 100),
        "timestamp": "2026-12-13 13:00:00"
    }
    producer.send('eh-patient-vitals', value=data)
    print(f"Sent: {data}")
    time.sleep(1)

producer.flush()
print("All 10 vitals sent")