# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Gerçek Zamanlı Satış ve Stok Takibi (Şablon 2 · Z8).

Çalıştırma (iki ayrı terminalde):
  1) docker compose exec araclar python araclar/uretici.py --grup B221210382 --sablon satis --hiz 50
  2) docker compose exec spark spark-submit is/akis_iskelet.py --sablon satis --cikti s3

Seçenekler:
  --cikti konsol | s3 | delta   (varsayılan: konsol)
  --watermark "10 minutes"      (varsayılan: 10 minutes — senaryo kartındaki max geç veri)
  --pencere "1 minute"          (varsayılan: 1 minute)
  --tetik "5 seconds"           (varsayılan: 5 seconds — senaryo kartındaki uyarı süresi)
  --sure 0                      (0 = kesintisiz; >0 ise belirtilen saniye sonra temiz durur)
"""
import argparse
import time
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3", "delta"],
                help="konsol: ekrana yaz · s3: Parquet (s3a://islenmis/akis/satis/) · delta: Delta Lake")
ap.add_argument("--watermark", default="10 minutes", help="Watermark süresi (ör. '10 minutes', '2 minutes', '30 seconds')")
ap.add_argument("--pencere", default="1 minute", help="Pencere boyutu (ör. '1 minute')")
ap.add_argument("--tetik", default="5 seconds", help="Mikro-yığın tetikleme süresi (ör. '5 seconds')")
ap.add_argument("--checkpoint", default=None, help="Özel checkpoint konumu (deneyler için)")
ap.add_argument("--hedef", default=None, help="Özel çıktı yolu (deneyler için)")
ap.add_argument("--sure", type=int, default=0, help="Saniye cinsinden çalışma süresi (0 = sınırsız)")
a = ap.parse_args()

if a.sablon != "satis":
    raise SystemExit("Bu akış işi yalnızca Şablon 2 (satis) için özelleştirilmiştir.")

KONU = "satislar"
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("adet", T.IntegerType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
])

spark = (SparkSession.builder
         .appName(f"akis-satis-{a.cikti}")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load())

# ── 2. JSON ayrıştır, kirli kayıtları ele ve siparis_id ile tekilleştir ───
ayristirilmis = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                            F.col("timestamp").alias("islem_zamani"))
                 .select("o.*", "islem_zamani")
                 .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

temiz_akis = (ayristirilmis
              .filter(
                  F.col("olay_zamani").isNotNull() &
                  F.col("siparis_id").isNotNull() &
                  F.col("magaza_id").isNotNull() &
                  F.col("urun_id").isNotNull() &
                  F.col("adet").isNotNull() & (F.col("adet") > 0) &
                  F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
                  F.col("tur").isin("satis", "iade", "stok_girisi")
              )
              .withWatermark("olay_zamani", a.watermark)
              .dropDuplicates(["siparis_id", "olay_zamani"]))

# ── 3. Akış Sorusu 1: Mağaza başına pencereli ciro ve olay hızı ────────────
magaza_ciro = (
    temiz_akis
    .groupBy(F.window("olay_zamani", a.pencere).alias("pencere"), F.col("magaza_id"))
    .agg(
        F.count("*").alias("olay_sayisi"),
        F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
        F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
        F.round(F.sum(
            F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
             .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
             .otherwise(0.0)
        ), 2).alias("net_ciro"),
    )
    .select(
        F.col("pencere.start").alias("pencere_baslangic"),
        F.col("pencere.end").alias("pencere_bitis"),
        "magaza_id", "olay_sayisi", "satis_adet", "iade_adet", "net_ciro",
    )
)

# ── 4. Akış Sorusu 2: Ürün bazlı net stok değişimi (kritik stok takibi) ─────
urun_stok_degisim = (
    temiz_akis
    .groupBy(F.window("olay_zamani", a.pencere).alias("pencere"), F.col("urun_id"))
    .agg(
        F.count("*").alias("olay_sayisi"),
        F.sum(
            F.when(F.col("tur") == "satis", -F.col("adet"))
             .otherwise(F.col("adet"))  # iade ve stok_girisi stoğu artırır
        ).alias("net_stok_degisimi"),
    )
    .select(
        F.col("pencere.start").alias("pencere_baslangic"),
        F.col("pencere.end").alias("pencere_bitis"),
        "urun_id", "olay_sayisi", "net_stok_degisimi",
    )
)

# ── 5. Çıktı: konsol (update, <=5s uyarı), s3 (Parquet+checkpoint) veya delta ─
if a.cikti == "konsol":
    q_mag = (magaza_ciro.writeStream
             .queryName("magaza_ciro_konsol")
             .outputMode("update")
             .format("console")
             .option("truncate", False).option("numRows", 15)
             .trigger(processingTime=a.tetik)
             .start())
    q_urun = (urun_stok_degisim.writeStream
              .queryName("urun_stok_konsol")
              .outputMode("update")
              .format("console")
              .option("truncate", False).option("numRows", 15)
              .trigger(processingTime=a.tetik)
              .start())
elif a.cikti == "s3":
    hedef_mag = a.hedef or "s3a://islenmis/akis/satis/"
    ckpt_mag = a.checkpoint or "s3a://islenmis/_checkpoint/satis/"
    hedef_urun = hedef_mag.rstrip("/") + "_urun/"
    ckpt_urun = ckpt_mag.rstrip("/") + "_urun/"

    q_mag = (magaza_ciro.writeStream
             .queryName("magaza_ciro_s3")
             .outputMode("append")
             .format("parquet")
             .option("path", hedef_mag)
             .option("checkpointLocation", ckpt_mag)
             .trigger(processingTime=a.tetik)
             .start())
    q_urun = (urun_stok_degisim.writeStream
              .queryName("urun_stok_s3")
              .outputMode("append")
              .format("parquet")
              .option("path", hedef_urun)
              .option("checkpointLocation", ckpt_urun)
              .trigger(processingTime=a.tetik)
              .start())
else:  # delta — atomik yazma + checkpoint ile tam bir kez (exactly-once)
    hedef_mag = a.hedef or "s3a://tablolar/akis_satis_magaza"
    ckpt_mag = a.checkpoint or "s3a://tablolar/_checkpoint/akis_satis_magaza/"
    hedef_urun = hedef_mag.rstrip("/") + "_urun"
    ckpt_urun = ckpt_mag.rstrip("/") + "_urun/"

    q_mag = (magaza_ciro.writeStream
             .queryName("magaza_ciro_delta")
             .outputMode("append")
             .format("delta")
             .option("path", hedef_mag)
             .option("checkpointLocation", ckpt_mag)
             .trigger(processingTime=a.tetik)
             .start())
    q_urun = (urun_stok_degisim.writeStream
              .queryName("urun_stok_delta")
              .outputMode("append")
              .format("delta")
              .option("path", hedef_urun)
              .option("checkpointLocation", ckpt_urun)
              .trigger(processingTime=a.tetik)
              .start())

if a.sure > 0:
    time.sleep(a.sure)
    q_mag.stop()
    q_urun.stop()
else:
    spark.streams.awaitAnyTermination()
spark.stop()
