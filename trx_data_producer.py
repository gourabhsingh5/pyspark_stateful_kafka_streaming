from confluent_kafka import Producer
import time
import json

kafka_config = {
    'bootstrap.servers': 'pkc-619z3.us-east1.gcp.confluent.cloud:9092',
    'sasl.mechanisms': 'PLAIN',
    'security.protocol': 'SASL_SSL',
    'sasl.username': 'MHK4SAMA3Z7NOY3C',
    'sasl.password': 'cfltabOSkp7gWBZBNeALQqxmxdLBSXdUyqfzcwymugVTD19boWlAuvR8BsGzoQmg'
}

p = Producer(**kafka_config)

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result. """
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()}')

with open('user_transactions.json', 'r') as f:
        record = json.load(f)
        for line in record:
            p.produce('trx_user_data', key=str(line['user_id']), value=json.dumps(line), callback=delivery_report)
            print("Message Published -> ",line)
            p.poll(0)
            time.sleep(4)

p.flush()