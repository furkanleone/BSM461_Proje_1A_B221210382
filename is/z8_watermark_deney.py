# -*- coding: utf-8 -*-
"""Z8 Watermark & Geç Veri Deneyi — Kart oranı (%1) vs %30 geç veri ve farklı watermark süreleri."""
import csv
import time
from pyspark.sql import SparkSession, functions as F, types as T

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("adet", T.IntegerType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
])

spark = SparkSession.builder.appName("z8-watermark-deney").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def test_konu(konu, senaryo_etiket, wm_sure):
    ham_b = (spark.read.format("kafka")
             .option("kafka.bootstrap.servers", "kafka:29092")
             .option("subscribe", konu)
             .option("startingOffsets", "earliest")
             .load())
    kafka_toplam = ham_b.count()
    ayr_b = ham_b.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("o.*")
    gecerli_b = ayr_b.filter(
        F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull() &
        F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull() &
        F.col("adet").isNotNull() & (F.col("adet") > 0) &
        F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
        F.col("tur").isin("satis", "iade", "stok_girisi")
    )
    gecerli_sayisi = gecerli_b.count()
    tekil_sayisi = gecerli_b.dropDuplicates(["siparis_id"]).count()

    # Son güncel pencere toplamlarını koruyan foreachBatch tablosu
    son_durum = {}
    def guncelle(batch_df, batch_id):
        for r in batch_df.collect():
            k = (str(r["window"]["start"]), str(r["window"]["end"]), r["magaza_id"])
            son_durum[k] = r["olay_sayisi"]

    ckpt = f"/tmp/ckpt2_{konu}_{wm_sure.replace(' ', '_')}_{int(time.time())}"
    stream_df = (spark.readStream.format("kafka")
                 .option("kafka.bootstrap.servers", "kafka:29092")
                 .option("subscribe", konu)
                 .option("startingOffsets", "earliest")
                 .option("maxOffsetsPerTrigger", 500)
                 .load()
                 .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
                 .select("o.*")
                 .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
                 .filter(
                     F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull() &
                     F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull() &
                     F.col("adet").isNotNull() & (F.col("adet") > 0) &
                     F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
                     F.col("tur").isin("satis", "iade", "stok_girisi")
                 )
                 .withWatermark("olay_zamani", wm_sure)
                 .dropDuplicates(["siparis_id", "olay_zamani"])
                 .groupBy(F.window("olay_zamani", "1 minute"), F.col("magaza_id"))
                 .agg(F.count("*").alias("olay_sayisi")))

    q = (stream_df.writeStream
         .outputMode("update")
         .foreachBatch(guncelle)
         .option("checkpointLocation", ckpt)
         .trigger(availableNow=True)
         .start())
    q.awaitTermination()

    wm_dropped_agg = 0
    for p in q.recentProgress:
        ops = p.get("stateOperators", [])
        if len(ops) >= 2:
            wm_dropped_agg += ops[1].get("numRowsDroppedByWatermark", 0)
        elif len(ops) == 1:
            wm_dropped_agg += ops[0].get("numRowsDroppedByWatermark", 0)

    cikti_toplam = sum(son_durum.values())
    kacan = tekil_sayisi - cikti_toplam
    kayip_pct = 100.0 * kacan / max(tekil_sayisi, 1)
    print(f"[{senaryo_etiket:12s} | wm={wm_sure:10s}] Kafka={kafka_toplam}, Geçerli={gecerli_sayisi}, Tekil={tekil_sayisi}, Çıktı={cikti_toplam}, Kaçan={kacan} (%{kayip_pct:.2f}), stateDropped={wm_dropped_agg}")
    return [senaryo_etiket, konu, wm_sure, kafka_toplam, gecerli_sayisi, tekil_sayisi, cikti_toplam, kacan, round(kayip_pct, 3), wm_dropped_agg]

satirlar = []
for konu, etiket in [("satislar-wm-kart", "kart_0.01"), ("satislar-wm-gec30", "deney_0.30")]:
    for wm in ["30 seconds", "2 minutes", "10 minutes"]:
        satirlar.append(test_konu(konu, etiket, wm))

with open("/kit/kanit/z8_watermark_olcum.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["senaryo", "konu", "watermark", "kafka_toplam", "gecerli", "tekil", "cikti_toplam", "kacan_olay", "kayip_pct", "state_dropped"])
    w.writerows(satirlar)

spark.stop()
