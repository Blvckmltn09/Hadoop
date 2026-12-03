Estudiante: Milton Braulio Reyes Reyes
Asignatura: Big data | Julio César López Núñez
Dashboard Loocker Studio: https://datastudio.google.com/reporting/b2309ce9-0bf9-4843-a32f-44708b4421cb

En la primera terminal de Ubuntu inicié la captura.

cd ~/Evaluacion_Kafka_B
sudo docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark_B.py
sudo docker exec -it spark-master /spark/bin/spark-submit --master 'local[1]' --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark_B.py captura

Ejecutar el productor

En la segunda terminal ejecuté el productor. Esperé dos consultas completas y lo detuve con Ctrl+C. Cuando Spark terminó de guardar los registros, detuve la captura en la primera terminal.

cd ~/Evaluacion_Kafka_B
source ~/kafka-lab-venv/bin/activate
python productor_citybikes.py

Calcular los indicadores

En la segunda terminal calculé los indicadores con el último reporte de cada estación. Guardé el JSON e importé el CSV en Google Sheets para crear el dashboard.


sudo docker exec -it spark-master /spark/bin/spark-submit --master 'local[1]' /tmp/procesamiento_spark_B.py indicadores
topico=$(sed -n 's/^TOPICO = "\(.*\)"/\1/p' productor_citybikes.py)
mkdir -p resultados
sudo docker exec spark-master sh -c "cat \$(ls -dt /tmp/$topico/json_* | head -1)/part-*" > resultados/indicadores.json
sudo docker exec spark-master sh -c "cat /tmp/$topico/indicadores_csv/part-*.csv" > ~/indicadores_B.csv
cat resultados/indicadores.json

Resultado

analicé 547 estaciones. De ellas, 476 tenían bicicletas y 71 estaban sin bicicletas (12,98 %).