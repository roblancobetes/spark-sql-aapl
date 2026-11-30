from collections import namedtuple

from pyspark import StorageLevel
from pyspark.sql import functions as F, Window

from comun import (ROOT, RUTA_AAPL, crear_spark, cargar_aapl,
                   sin_espacios, esperar_ui)

spark = crear_spark()
sc = spark.sparkContext


def titulo(texto):
    print(f"\n=== {texto} ===")


# ---------------------------------------------------------------
# 1. RDD: particiones
# ---------------------------------------------------------------
titulo("1. RDD: particiones")
rdd1 = sc.parallelize(range(1, 101))
print(rdd1.getNumPartitions())
rdd2 = rdd1.repartition(10)   # aumenta o disminuye particiones (hace shuffle)
print(rdd2.getNumPartitions())
rdd3 = rdd1.coalesce(1)       # solo reduce particiones (sin shuffle)
print(rdd3.getNumPartitions())

# ---------------------------------------------------------------
# 2. RDD sobre el CSV
# ---------------------------------------------------------------
titulo("2. RDD sobre el CSV")
Stock = namedtuple('Stock', 'date open high low close adj_close volume')

rdd = sc.textFile(str(RUTA_AAPL))
header = rdd.first()
datos = rdd.filter(lambda linea: linea != header)

# Orden del CSV: Date, Open, High, Low, Close, Adj Close, Volume
tipados = (datos.map(lambda linea: linea.split(','))
           .map(lambda c: Stock(c[0], float(c[1]), float(c[2]), float(c[3]),
                                float(c[4]), float(c[5]), int(c[6]))))

print(header)
for s in tipados.take(20):
    print(s)

# Sesión con mayor volumen
dia_movido = tipados.reduce(lambda a, b: a if a.volume > b.volume else b)
print("\nEste fue el día con mayor volumen:")
print(dia_movido)

# Día en que más subió (cierre / apertura)
mayor_subida = tipados.reduce(
    lambda a, b: a if a.close / a.open > b.close / b.open else b)
print("\nAquí fue la mayor subida diaria:")
print(mayor_subida)

# Días con volumen mayor que 100M
dias_volumen_alto = tipados.filter(lambda s: s.volume > 100_000_000).count()
print(f"\nEl total de días con alto volumen es {dias_volumen_alto}.")

# Volumen medio por año, versión lenta: groupByKey mueve todos los valores
volumen_medio = (tipados.map(lambda s: (s.date[:4], s.volume))
                 .groupByKey()
                 .mapValues(lambda v: sum(v) // len(v)))

# Versión eficiente: reduceByKey combina en local antes del shuffle
volumen_medio2 = (tipados.map(lambda s: (s.date[:4], (s.volume, 1)))
                  .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
                  .mapValues(lambda p: p[0] / p[1])
                  .coalesce(1)                      # datos ya agregados: pocos
                  .sortBy(lambda kv: kv[0]))
print("\nEl volumen medio por año es:")
for anio, vol in volumen_medio2.collect():
    print(anio, round(vol))

# ---------------------------------------------------------------
# 3. DataFrames
# ---------------------------------------------------------------
titulo("3. DataFrames")
df = cargar_aapl(spark)
df.show()
df.printSchema()

df.select('Date', 'Open', 'Volume').show()
df.select(F.col('Date'), df['Open'], F.col('Volume')).show()

# Columnas como objetos: se evalúan en lazy, cuando se ejecuta la consulta
columna = F.col('Open')
nueva_columna = columna + 2
columna_string = F.concat(columna.cast('string'), F.lit('Hola'))
df.select(columna, nueva_columna.alias('Columna con suma'),
          columna_string.alias('Columna rara')).show(truncate=False)

anio = F.year('Date')
df.filter((F.col('Open') > F.col('Close')) & (anio == 2009)).show()

# Ventana por año: acumulado, ranking, valor anterior y siguiente
ventana = Window.partitionBy(anio).orderBy('Date')
(df.select('Date', 'Volume')
   .withColumn('volumen_acumulado', F.sum('Volume').over(ventana))
   .withColumn('Ranking', F.row_number().over(ventana))
   .withColumn('Volumen anterior', F.lag('Volume', 1, 0).over(ventana))
   .withColumn('Volumen siguiente', F.lead('Volume', 1, 0).over(ventana))
   .show())

# Media móvil de 5 días dentro de cada año
ventana_movil = Window.partitionBy(anio).orderBy('Date').rowsBetween(-4, 0)
df.withColumn('MMA5', F.avg('Close').over(ventana_movil)).show()

# Volumen medio anual como columna de la tabla
ventana_year = Window.partitionBy(anio)
df.withColumn('Volumen Medio Anual', F.avg('Volume').over(ventana_year)).show()

# Día de mayor volumen: con join y con orderBy + limit
max_vol = df.agg(F.max('Volume').alias('Max_Vol'))
(df.join(max_vol, df['Volume'] == max_vol['Max_Vol'], 'left')
   .select('Date', 'Volume', 'Open', 'Close', 'Max_Vol').show())
df.orderBy(F.desc('Volume')).select('Date', 'Volume').limit(1).show()

volumen_medio_anual = (df.withColumn('Year', F.year('Date'))
                       .groupBy('Year')
                       .agg(F.avg('Volume').alias('Vol_Medio'))
                       .orderBy('Year'))
volumen_medio_anual.show()

df.explain('formatted')
df.explain(True)                      # parsed, analyzed, optimized y physical
volumen_medio_anual.explain(True)

# ---------------------------------------------------------------
# 4. Ejercicio: rango, tendencia, rendimiento, volumen mensual
# ---------------------------------------------------------------
titulo("4. Volumen mensual y tendencias")
w = Window.orderBy('Date')
cierre_anterior = F.lag('Adj Close', 1, 1).over(w)
rango = F.col('High') - F.col('Low')
tendencia = (F.when(cierre_anterior < F.col('Adj Close'), 'Alcista')
             .otherwise('Bajista'))
rendimiento = (F.col('Adj Close') - cierre_anterior) / cierre_anterior
volumen_long = F.col('Volume').cast('long')

mes = F.date_format('Date', 'MM')
(df.groupBy(mes.alias('Mes'))
   .agg(F.avg(volumen_long).alias('Volumen medio'))
   .orderBy('Mes').show(12))

tendencias = (df.withColumns({'Rango': rango,
                              'Rendimiento': rendimiento,
                              'Tendencia': tendencia})
              .groupBy('Tendencia')
              .agg(F.count('*').alias('Total de dias'),
                   F.avg(volumen_long).alias('Volumen medio'),
                   F.avg('Rendimiento').alias('Rendimiento medio')))
tendencias.show()

# ---------------------------------------------------------------
# 5. Estrategia: ¿invertir/salir en los cruces de la MMA30?
# ---------------------------------------------------------------
titulo("5. Estrategia MMA30")
ventana30 = Window.orderBy('Date').rowsBetween(-29, 0)
ventana_fecha = Window.orderBy('Date')

df_mma30 = df.withColumn('MMA30', F.avg('Adj Close').over(ventana30))

df_estrategia = (df_mma30
    .withColumn('Cierre anterior', F.lag('Adj Close', 1, 0).over(ventana_fecha))
    .withColumn('Media anterior', F.lag('MMA30', 1, 1).over(ventana_fecha))
    # Entrada: ayer por debajo de la media y hoy por encima. Salida: al revés
    .withColumn('Entry', (F.col('Cierre anterior') <= F.col('Media anterior'))
                         & (F.col('Adj Close') >= F.col('MMA30')))
    .withColumn('Exit', (F.col('Cierre anterior') >= F.col('Media anterior'))
                        & (F.col('Adj Close') <= F.col('MMA30'))))

# Evento: 1 entra, -1 sale, 0 nada. Posición: 1 dentro, 0 fuera
df_es = (df_estrategia
    .withColumn('Evento', F.when(F.col('Entry'), 1)
                           .when(F.col('Exit'), -1).otherwise(0))
    .withColumn('Posicion', F.sum('Evento').over(ventana_fecha)))

df_es.select('Date', 'Adj Close', 'MMA30', 'Evento', 'Posicion').show()
df_es.groupBy('Posicion').agg(F.count('*').alias('Total dias')).show()

# Primer y último día de los datos (en vez de fijarlos a mano)
primer_dia = df.agg(F.min('Date')).first()[0]
ultimo_dia = df.agg(F.max('Date')).first()[0]

df_rent = (df_es
    .withColumn('Rentabilidad diaria MMA',
                F.when(F.col('Date') == primer_dia, F.lit(1.0))
                 .when(F.lag('Posicion', 1).over(ventana_fecha) == 1,
                       F.col('Adj Close') / F.col('Cierre anterior'))
                 .otherwise(F.lit(1.0)))              # fuera del mercado
    .withColumn('Rentabilidad diaria holdear',
                F.when(F.col('Date') == primer_dia, F.lit(1.0))
                 .otherwise(F.col('Adj Close') / F.col('Cierre anterior'))))

df_rent.select('Date', 'Adj Close', 'MMA30', 'Evento', 'Posicion',
               'Rentabilidad diaria MMA', 'Rentabilidad diaria holdear').show()

# Producto acumulado = exp(suma acumulada de logaritmos)
df_final = (df_rent
    .withColumn('Rentabilidad acumulada MMA',
                F.exp(F.sum(F.log('Rentabilidad diaria MMA')).over(ventana_fecha)))
    .withColumn('Rentabilidad acumulada holdear',
                F.exp(F.sum(F.log('Rentabilidad diaria holdear')).over(ventana_fecha))))

df_final.select('Date', 'Rentabilidad acumulada MMA',
                'Rentabilidad acumulada holdear').show()
(df_final.select('Date', 'Rentabilidad acumulada MMA',
                 'Rentabilidad acumulada holdear')
         .filter(F.col('Date') == ultimo_dia).show())

# ¿Cuántos días fue mejor holdear y cuántos la estrategia?
(df_final.groupBy((F.col('Rentabilidad acumulada holdear')
                   > F.col('Rentabilidad acumulada MMA')).alias('Holdear mejor'))
         .agg(F.count('*').alias('Recuento de días')).show())

# Total de operaciones y efecto de una comisión del 0,1 % por operación
df_final.agg(F.sum(F.abs('Evento')).alias('Total de operaciones')).show()

comision = F.when(F.col('Evento') != 0, F.lit(0.999)).otherwise(F.lit(1.0))
df_comision = (df_final
    .withColumn('Comision', comision)
    .withColumn('Rentabilidad diaria comisiones',
                F.col('Rentabilidad diaria MMA') * F.col('Comision'))
    .withColumn('Rentabilidad acumulada comisiones',
                F.exp(F.sum(F.log('Rentabilidad diaria comisiones')).over(ventana_fecha))))

df_comision.select('Rentabilidad diaria MMA', 'Rentabilidad acumulada MMA',
                   'Rentabilidad diaria comisiones',
                   'Rentabilidad acumulada comisiones').show()
(df_comision.select('Date', 'Rentabilidad acumulada comisiones',
                    'Rentabilidad acumulada holdear')
            .filter(F.col('Date') == ultimo_dia).show())

# ---------------------------------------------------------------
# 6. Lo que en Scala eran Datasets tipados
#    PySpark no tiene Dataset[T]: se trabaja con DataFrames y esquemas.
# ---------------------------------------------------------------
titulo("6. Días alcistas, retorno intradía, limpieza y duplicados")
dias_alcistas = df.filter(F.col('Close') > F.col('Open'))
dias_alto_volumen = df.filter(F.col('Volume') > 1_000_000)
print("Días alcistas:", dias_alcistas.count(),
      "| días de alto volumen:", dias_alto_volumen.count())

(df.withColumn('retornoIntraDia', (F.col('Close') - F.col('Open')) / F.col('Open'))
   .show())

# Sesiones válidas: fecha presente, precios positivos y máximo coherente
df_limpio = df.filter(
    F.col('Date').isNotNull()
    & (F.col('Open') > 0) & (F.col('Low') > 0) & (F.col('Adj Close') > 0)
    & (F.col('High') >= F.greatest('Open', 'Low', 'Close')))
print("Filas totales:", df.count(), "| filas válidas:", df_limpio.count())

# Fechas duplicadas
df_limpio.groupBy('Date').count().filter(F.col('count') > 1).show()

# Cierre previo, retorno diario, rango y tendencia
w_fecha = Window.orderBy('Date')
(df.withColumn('cierreAnterior', F.lag('Close', 1).over(w_fecha))
   .withColumn('retornoDiario',
               (F.col('Close') - F.col('cierreAnterior')) / F.col('cierreAnterior'))
   .withColumn('rango', F.col('High') - F.col('Low'))
   .withColumn('tendencia', F.when(F.col('Close') > F.col('cierreAnterior'), 'Alcista')
                             .otherwise('Bajista'))
   .show())

# ---------------------------------------------------------------
# 7. Persistencia
# ---------------------------------------------------------------
titulo("7. Persistencia")
v_mma = Window.orderBy('Date').rowsBetween(-29, 0)
v_orden = Window.orderBy('Date')
cierre_prev = F.lag('Close', 1).over(v_orden)

df_media = (df.withColumn('MMA 30', F.avg('Close').over(v_mma))
              .withColumn('Retorno', (F.col('Close') - cierre_prev) / cierre_prev))

def planes(d):
    d.filter(F.col('Retorno') > 0).explain('formatted')
    d.select(F.avg('Retorno')).explain('formatted')
    d.filter(F.col('Close') > F.col('MMA 30')).explain('formatted')

print("--- Sin persistencia: cada consulta repite todo el cálculo ---")
planes(df_media)

df_media.persist()
df_media.count()        # acción que materializa la caché
print("--- Con persistencia: aparece InMemoryTableScan ---")
planes(df_media)

# Niveles de almacenamiento
for nivel in (StorageLevel.MEMORY_ONLY, StorageLevel.DISK_ONLY,
              StorageLevel.MEMORY_AND_DISK):
    df_media.unpersist()
    df_media.persist(nivel)
    df_media.count()
    print(nivel, '->', df_media.storageLevel)

df_media.unpersist()
df_media.cache()        # forma estándar de persistir
df_media.count()        # queda cacheado: míralo en la pestaña Storage de la UI

# ---------------------------------------------------------------
# 8. Resultados en Parquet
# ---------------------------------------------------------------
titulo("8. Escritura en Parquet")
sin_espacios(volumen_medio_anual).write.mode('overwrite').parquet(
    str(ROOT / 'output/volumen_medio_anual'))
sin_espacios(tendencias).write.mode('overwrite').parquet(
    str(ROOT / 'output/tendencias'))
sin_espacios(df_comision.select(
    'Date', 'Adj Close', 'MMA30', 'Evento', 'Posicion',
    'Rentabilidad acumulada MMA', 'Rentabilidad acumulada holdear',
    'Rentabilidad acumulada comisiones')).write.mode('overwrite').parquet(
    str(ROOT / 'output/estrategia_mma30'))
print("Parquet escritos en output/")

esperar_ui(spark)
spark.stop()