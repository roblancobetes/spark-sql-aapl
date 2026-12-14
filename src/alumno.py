from pyspark.sql import functions as F, Window
from pyspark.sql.functions import col, when
from comun import ROOT, crear_spark, cargar_aapl, sin_espacios, esperar_ui

spark = crear_spark()
df = cargar_aapl(spark)

df_con_indicador = df.withColumn("Subida",when(col("Close") > col("Open"), 1).otherwise(0))

df_bajadas = cargar_aapl(spark).filter(col("Close")<col("Open"))

print(df_bajadas.count())

# Ejercicio 1 (DF). Lee data/raw/AAPL.csv con sc.textFile, quita la cabecera y
# encuentra el día de mayor volumen y el de mayor subida (Close/Open).
# Calcula el volumen medio por año con reduceByKey (no con groupByKey).

# Ejercicio 2. Añade el volumen acumulado por año, el ranking del día dentro del año
# y el volumen anterior y siguiente (ventana por año, orden por Date).

# Ejercicio 3. Añade la media móvil de 5 días (MMA5) dentro de cada año.

# Ejercicio 4. Calcula el volumen medio por mes del año y, por tendencia
# (Alcista/Bajista según Adj Close frente al día anterior), el nº de días,
# el volumen medio y el rendimiento medio.

# Ejercicio 5. Estrategia MMA30: media móvil de 30 sesiones, cruces de entrada y
# salida, posición, rentabilidad diaria y acumulada frente a holdear.
# Pista: el producto acumulado es exp(sum(log(x))) sobre una ventana.

# Ejercicio 6. Repite el ejercicio 5 con una comisión del 0,1 % por operación.

# Ejercicio 7. Limpia los datos (precios > 0, High coherente) y busca fechas duplicadas.

# Ejercicio 8. Compara los planes (explain) de tres consultas sobre un DataFrame con
# MMA y retorno, con y sin persist(). Mira la pestaña Storage de la Spark UI.

# Ejercicio 9. Guarda los resultados en output/ en Parquet (renombra las columnas
# con espacios con sin_espacios).

esperar_ui(spark)
spark.stop()