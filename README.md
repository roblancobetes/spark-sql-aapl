# Proyecto Spark con datos de bolsa (AAPL)

Solo necesitas **Docker**. No hace falta instalar Spark, Java ni Python.

## Primera vez
```
docker compose build
```

## Trabajar
```
docker compose run --rm --service-ports spark python src/alumno.py
```
Solución de referencia (no mirar antes de intentarlo):
```
docker compose run --rm --service-ports spark python src/soluciones.py
```
Al final el script espera un Enter para que puedas ver la Spark UI en
http://localhost:4040. Los resultados se guardan en `output/` como Parquet.

Para verlos:
```
docker compose run --rm spark python src/ver_parquet.py
```

## Sin Docker (opcional)
Python 3.11, Java 17 y `pip install pyspark==3.5.3`; luego `python src/alumno.py`.