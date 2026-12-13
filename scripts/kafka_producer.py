import csv, json, time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

with open("data/emails_test.csv", newline="", encoding="utf-8") as f:
    for row in csv.DictReader(f):
        msg = {
            "id": int(row["id"]),
            "subject": row["subject"],
            "content": row["content"],
            "date": row["date"],
        }  # le label n'est pas envoyé : c'est au modèle de le prédire
        producer.send("emails", value=msg)
        print("Envoyé :", msg["id"], msg["subject"])
        time.sleep(1)          # envoi progressif

producer.flush()
producer.close()