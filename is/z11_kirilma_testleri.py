# -*- coding: utf-8 -*-
"""Z11 Kırılma Deneyleri (S3 kesintisi ve Tepe Yük 1.800 olay/s + %50 geç veri)."""
import sys
import time
from pyspark.sql import SparkSession, functions as F, types as T

if "--s3-test" in sys.argv:
    spark = SparkSession.builder.appName("z11-s3-kirilma").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        cnt = spark.read.parquet("s3a://islenmis/satis/").count()
        print(f"OK: {cnt}")
    except Exception as e:
        print(f"S3_KIRILMA_HATASI: {type(e).__name__}: {str(e)[:600]}")
    spark.stop()

elif "--tepe-yuk-test" in sys.argv:
    SEMA = T.StructType([
        T.StructField("olay_zamani", T.StringType(), True),
        T.StructField("siparis_id", T.StringType(), True),
        T.StructField("magaza_id", T.IntegerType(), True),
        T.StructField("urun_id", T.IntegerType(), True),
        T.StructField("adet", T.IntegerType(), True),
        T.StructField("birim_fiyat", T.DoubleType(), True),
        T.StructField("tur", T.StringType(), True),
    ])
    spark = SparkSession.builder.appName("z11-tepe-yuk").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    ckpt = f"/tmp/ckpt_z11_tepe_{int(time.time())}"
    df = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:29092")
          .option("subscribe", "satislar-tepe-z11")
          .option("startingOffsets", "earliest")
          .load()
          .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
          .select("o.*")
          .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
          .filter(F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull())
          .withWatermark("olay_zamani", "2 minutes")
          .dropDuplicates(["siparis_id", "olay_zamani"])
          .groupBy(F.window("olay_zamani", "1 minute"), F.col("magaza_id"))
          .agg(F.count("*").alias("olay_sayisi")))

    q = (df.writeStream.outputMode("update").format("memory").queryName("z11_tepe_mem")
         .option("checkpointLocation", ckpt).trigger(availableNow=True).start())
    t0 = time.time()
    q.awaitTermination()
    dt = time.time() - t0
    dropped = sum(
        op.get("numRowsDroppedByWatermark", 0)
        for p in q.recentProgress for op in p.get("stateOperators", [])
    )
    in_rows = sum(p.get("numInputRows", 0) for p in q.recentProgress)
    print(f"Z11_TEPE_YUK: girdi={in_rows}, isleme_suresi={dt:.2f} s, hiz={in_rows/max(dt,0.01):.1f} olay/s, watermark_atilan={dropped}")
    spark.stop()
