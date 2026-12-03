import json
import time
import requests
from datetime import datetime
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPICO = "bicing_abastecimiento_Maur05ky"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

try:
    while True:
        r = requests.get(URL, timeout=30)
        r.raise_for_status()
        estaciones = r.json()["data"]["stations"]

        print("\nFecha UTC:", datetime.utcnow())
        print("Topico:", TOPICO)

        for e in estaciones:
            registro = {
                "station_id": e["station_id"],
                "num_bikes_available": e["num_bikes_available"],
                "num_docks_available": e["num_docks_available"],
                "last_reported": e["last_reported"]
            }

            m = producer.send(
                TOPICO,
                key=registro["station_id"],
                value=registro
            ).get(timeout=20)

            print("Estacion={} | bicicletas={} | particion={} | offset={}".format(
                registro["station_id"],
                registro["num_bikes_available"],
                m.partition,
                m.offset
            ))

        producer.flush()
        print("Total publicado:", len(estaciones))
        time.sleep(30)

except KeyboardInterrupt:
    print("Productor detenido")
finally:
    producer.close()
