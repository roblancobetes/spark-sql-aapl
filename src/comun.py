import os
import sys
import time
from pathlib import Path
from pyspark.sql import SparkSession

# Spark lanza procesos Python para las UDF y los RDD: forzamos el intérprete actual
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

ROOT = Path(__file__).resolve().parent.parent
RUTA_AAPL = ROOT / 'data/raw/AAPL.csv'

# Columnas del CSV: Date, Open, High, Low, Close, Adj Close, Volume
ESQUEMA_AAPL = ('Date DATE, Open DOUBLE, High DOUBLE, Low DOUBLE, '
                'Close DOUBLE, `Adj Close` DOUBLE, Volume LONG')


def crear_spark():
    spark = (SparkSession.builder.master('local[2]').appName('BolsaAAPL')
             .config('spark.sql.shuffle.partitions', '4').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    return spark


def cargar_aapl(spark):
    return (spark.read.option('header', True)
            .schema(ESQUEMA_AAPL).csv(str(RUTA_AAPL)))


def sin_espacios(df):
    """Parquet no admite espacios en los nombres de columna."""
    return df.toDF(*[c.replace(' ', '_') for c in df.columns])


def esperar_ui(spark):
    print(spark.sparkContext.uiWebUrl)
    print("Spark UI: http://localhost:4040")
    try:
        input("Pulsa Enter para salir... ")
    except EOFError:
        time.sleep(600)   # sin terminal interactiva