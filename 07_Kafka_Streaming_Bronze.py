# Databricks notebook source
# MAGIC %pip install azure-eventhub

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

from azure.eventhub import EventHubConsumerClient
import json

conn_str = 'Endpoint=sb://eh-healthcare-ns.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SgK3RWtgO2o0o6jkFGVJn0amboEwjZ7cc+AEhAIJR9o='

consumer = EventHubConsumerClient.from_connection_string(
    conn_str=conn_str,
    consumer_group='$Default',
    eventhub_name='eh-patient-vitals'
)

vitals_list = []

def on_event(partition_context, event):
    if event is None:
        return
    data = json.loads(event.body_as_str())
    print(data)
    vitals_list.append(data)
    if partition_context is not None:
        partition_context.update_checkpoint(event)

def on_event_batch(partition_context, events):
    # If this batch is empty, DON'T close - wait for next batch
    if len(events) == 0:
        print("Empty batch, waiting for next batch...")
        return
    for event in events:
        on_event(partition_context, event)
    print(f"Received {len(events)} events in this batch, stopping now")
    # Stop after 1 REAL batch so ADF Job can finish
    consumer.close()

with consumer:
    consumer.receive_batch(
        on_event_batch,
        starting_position="-1",
        max_wait_time=10,
        max_event_count=10
    )

print(len(vitals_list))

if vitals_list:
    from pyspark.sql import Row
    df = spark.createDataFrame([Row(**d) for d in vitals_list])
    df.write.format("delta").mode("append").saveAsTable("healthcare_dev.bronze.patient_vitals_stream")
    print("Written to bronze")
    df.show()
else:
    print("No new events, skipping write - table unchanged")