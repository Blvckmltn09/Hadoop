import json
import os
import time

import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPICO = "bicing_abastecimiento_Blvckmltn09"


def main():
    productor = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092"),
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda valor: json.dumps(valor).encode("utf-8"),
        acks="all",
    )
    try:
        while True:
            respuesta = requests.get(URL, timeout=20)
            respuesta.raise_for_status()
            estaciones = respuesta.json()["data"]["stations"]
            print("Estaciones recibidas:", len(estaciones), flush=True)
            for estacion in estaciones:
                registro = {campo: estacion[campo] for campo in (
                    "station_id", "num_bikes_available", "num_docks_available",
                    "last_reported")}
                registro["station_id"] = str(registro["station_id"])
                confirmacion = productor.send(
                    TOPICO, key=registro["station_id"], value=registro
                ).get(timeout=20)
                print("Tópico:", TOPICO, "| Estación:", registro["station_id"], "| partición:",
                      confirmacion.partition, "| offset:", confirmacion.offset, flush=True)
            print("Consulta publicada completa", flush=True)
            time.sleep(60)
    except KeyboardInterrupt:
        pass
    finally:
        productor.close()


if __name__ == "__main__":
    main()
