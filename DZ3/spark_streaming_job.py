import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, desc
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# --- НАСТРОЙКИ OKРУЖЕНИЯ ---
os.environ['HADOOP_HOME'] = "C:\hadoop"
os.environ['PATH'] += os.pathsep + os.path.join(os.environ['HADOOP_HOME'], 'bin')
kafka_package = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

os.environ['PYSPARK_SUBMIT_ARGS'] = f'--packages {kafka_package} pyspark-shell'

KAFKA_BOOTSTRAP_SERVERS = 'localhost:29092'
TOPIC_NAME = 'telegram_data'

def main():
    print(f"Запуск с принудительным пакетом: {kafka_package}")

    # Создаем сессию
    spark = SparkSession.builder \
        .appName("TelegramSparkStreaming") \
        .master("local[*]") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    # 1. Чтение
    try:
        df_raw = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("subscribe", TOPIC_NAME) \
            .option("startingOffsets", "latest") \
            .load()
    except Exception as e:
        print("!!! ОШИБКА ЗАГРУЗКИ KAFKA !!!")
        print(e)
        return

    # 2. Схема
    schema = StructType([
        StructField("username", StringType(), True),
        StructField("channel_id", StringType(), True),
        StructField("timestamp", DoubleType(), True)
    ])

    # 3. Парсинг
    df_parsed = df_raw.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select(
        col("data.username"),
        col("data.timestamp").cast(TimestampType()).alias("msg_time") 
    )

    # 4. Агрегация (10 минут)
    windowed_counts = df_parsed \
        .groupBy(
            window(col("msg_time"), "10 minutes", "30 seconds"), # заменить на "1 minute" если нужна 1 минута 
            col("username")
        ) \
        .count() \
        .orderBy(desc("count"))

    # 5. Вывод
    query = windowed_counts \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime='30 seconds') \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()