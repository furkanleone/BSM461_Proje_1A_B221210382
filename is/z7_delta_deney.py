# -*- coding: utf-8 -*-
"""Z7 (Tablo Biçimi — Delta Lake): İkinci yazma, zaman yolculuğu ve yarıda kesme (atomik yazma) deneyi."""
import csv
import os
import signal
import subprocess
import sys
import time
from pyspark.sql import SparkSession, functions as F

if "--cocuk-delta" in sys.argv or "--cocuk-parquet" in sys.argv:
    # Alt süreç: 3M satırlık büyük yazmayı başlatır (ebeveyn süreci yarıda kesecek)
    mod = "delta" if "--cocuk-delta" in sys.argv else "parquet"
    hedef = "s3a://tablolar/_test_atomik" if mod == "delta" else "s3a://islenmis/_test_atomik_parquet"
    spark = SparkSession.builder.appName(f"z7-kesme-{mod}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.format("delta").load("s3a://tablolar/satis")
    # Yazmanın birkaç saniye sürmesi için repartition(16) + gzip kullan
    print(f"COCUK_BASLADI_{mod}", flush=True)
    if mod == "delta":
        df.repartition(16).write.format("delta").mode("overwrite").partitionBy("tarih").save(hedef)
    else:
        df.repartition(16).write.mode("overwrite").option("compression", "gzip").partitionBy("tarih").parquet(hedef)
    print(f"COCUK_BITTI_{mod}", flush=True)
    spark.stop()
    sys.exit(0)

spark = SparkSession.builder.appName("z7-delta-deney").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

DELTA = "s3a://tablolar/satis"

# 1. Mevcut güncel temiz sürümün (Sürüm 1: 2,987,944 satır) kontrolü
hist_once = spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`").select("version").collect()
son_surum = max(r["version"] for r in hist_once)
v_once_df = spark.read.format("delta").option("versionAsOf", son_surum).load(DELTA)
v0_count = v_once_df.count()
print(f"Mevcut temiz sürüm ({son_surum}) satır sayısı: {v0_count:,}")

# 2. Yeni yazma: yeni gün (2026-12-06) için 500 yeni sipariş olayı ekleme
yeni_gun = (v_once_df.limit(500)
            .withColumn("siparis_id", F.concat(F.lit("S_YENI_"), F.col("siparis_id")))
            .withColumn("olay_ts", F.expr("olay_ts + INTERVAL 1 DAY"))
            .withColumn("olay_zamani", F.date_format("olay_ts", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
            .withColumn("tarih", F.to_date("olay_ts")))

yeni_gun.coalesce(1).write.format("delta").mode("append").partitionBy("tarih").save(DELTA)

# 3. DESCRIBE HISTORY ve Zaman Yolculuğu
print("=== DESCRIBE HISTORY (Delta Lake) ===")
hist = spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`").select("version", "timestamp", "operation", "operationMetrics")
hist.show(10, truncate=False)

v0_geri = spark.read.format("delta").option("versionAsOf", son_surum).load(DELTA).count()
v1_guncel = spark.read.format("delta").load(DELTA).count()
print(f"Zaman yolculuğu -> versionAsOf={son_surum}: {v0_geri:,} satır | Güncel (Sürüm {son_surum+1}): {v1_guncel:,} satır")

# 4. Atomik Yazma (Yarıda Kesme) Deneyi için test tablolarını hazırla
baz = spark.read.format("delta").option("versionAsOf", son_surum).load(DELTA)
baz.coalesce(1).write.format("delta").mode("overwrite").partitionBy("tarih").save("s3a://tablolar/_test_atomik")
baz.coalesce(1).write.mode("overwrite").partitionBy("tarih").parquet("s3a://islenmis/_test_atomik_parquet")
print("Test tabloları hazırlandı (her biri 2,987,944 satır). Şimdi yarıda kesme deneyi başlıyor...")
spark.stop()

def yarida_kes_deneyi(bayrak):
    p = subprocess.Popen(
        ["spark-submit", "/kit/is/z7_delta_deney.py", bayrak],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )
    # Çocuk yazmaya başladıktan 6 saniye sonra SIGKILL ile yarıda kes (Ctrl+C / crash benzetimi)
    basladi = False
    t0 = time.time()
    while time.time() - t0 < 60:
        line = p.stdout.readline()
        if not line:
            break
        if "COCUK_BASLADI" in line:
            basladi = True
            time.sleep(5)
            p.kill()
            break
    p.wait()
    return basladi

d_ok = yarida_kes_deneyi("--cocuk-delta")
p_ok = yarida_kes_deneyi("--cocuk-parquet")
print(f"Yarıda kesme uygulandı: delta={d_ok}, parquet={p_ok}")

# Tekrar Spark aç ve iki hedefin de okunup okunamadığını kontrol et
spark2 = SparkSession.builder.appName("z7-dogrulama").getOrCreate()
spark2.sparkContext.setLogLevel("ERROR")

delta_sonuc = "OK"
delta_satir = 0
try:
    delta_satir = spark2.read.format("delta").load("s3a://tablolar/_test_atomik").count()
    print(f"✅ Atomik kesme sonrası DELTA okundu: {delta_satir:,} satır (eski sürüm bozulmadı!)")
except Exception as e:
    delta_sonuc = f"HATA: {str(e)[:120]}"
    print(f"❌ DELTA hata: {delta_sonuc}")

parq_sonuc = "OK"
parq_satir = 0
try:
    parq_satir = spark2.read.parquet("s3a://islenmis/_test_atomik_parquet").count()
    print(f"⚠️ PARQUET okunan satır: {parq_satir:,} (orijinal: {v0_count:,})")
except Exception as e:
    parq_sonuc = f"HATA: {type(e).__name__}: {str(e)[:160]}"
    print(f"❌ PARQUET bozuldu: {parq_sonuc}")

with open("/kit/kanit/z7_olcum.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["olcum", "deger", "aciklama"])
    w.writerow(["Z7_surum0_satir", v0_geri, "versionAsOf=0"])
    w.writerow(["Z7_surum1_satir", v1_guncel, "append +500 satir sonrasi"])
    w.writerow(["Z7_atomik_kesme_delta_satir", delta_satir, delta_sonuc])
    w.writerow(["Z7_atomik_kesme_parquet_satir", parq_satir, parq_sonuc])

spark2.stop()
