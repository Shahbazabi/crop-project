from kafka import KafkaProducer
import pandas as pd
import json
import time

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

df = pd.read_csv('/home/hduser/bigDataToolsProject/Crop_data.csv')

for _, row in df.iterrows():
    data = row.to_dict()
    producer.send('crops-topic', value=data)
    print("Sent:", data)
    time.sleep(1)  # simulate streaming

producer.flush()
