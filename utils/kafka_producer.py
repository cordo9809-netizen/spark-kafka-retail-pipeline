from kafka import KafkaProducer
import json, time, random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
while True:
    data = {
        "store": random.randint(1, 10),
        "sales": round(random.uniform(100, 1000), 2),
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
    }
    producer.send('ventas_tiempo_real', data)
    print(f"📤 Enviado: {data}")
    time.sleep(2)
