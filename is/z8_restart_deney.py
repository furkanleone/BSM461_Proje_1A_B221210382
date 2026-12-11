# -*- coding: utf-8 -*-
"""Z8 Yeniden Başlatma Deneyi — akis_iskelet.py --cikti s3 yarıda kesilir ve checkpointten devam eder."""
import csv
import subprocess
import time
from pyspark.sql import SparkSession, functions as F, types as T

# Temiz başlangıç için önceki S3 akış çıktısı ve checkpointlerini sil
spark = SparkSession.builder.appName("z8-restart-temizlik").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext
conf = sc._jsc.hadoopConfiguration()
for uri in [
    "s3a://islenmis/akis/satis/", "s3a://islenmis/_checkpoint/satis/",
    "s3a://islenmis/akis/satis_urun/", "s3a://islenmis/_checkpoint/satis_urun/",
]:
    p = sc._jvm.org.apache.hadoop.fs.Path(uri)
    fs = p.getFileSystem(conf)
    if fs.exists(p):
        fs.delete(p, True)
spark.stop()

# 1. Aşama: akis_iskelet.py --cikti s3 başlat, 40 sn çalıştır ve SIGKILL ile yarıda kes
print("1. Aşama: akis_iskelet.py (--cikti s3) başlatılıyor...", flush=True)
p1 = subprocess.Popen(
    ["spark-submit", "/kit/is/akis_iskelet.py", "--sablon", "satis", "--cikti", "s3",
     "--watermark", "30 seconds", "--pencere", "30 seconds", "--tetik", "5 seconds"],
    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
)
time.sleep(50)
p1.kill()
p1.wait()
print(">>> akis_iskelet.py yarıda kesildi (SIGKILL)! 5 sn bekleniyor...", flush=True)
time.sleep(5)

# 2. Aşama: aynı checkpoint ile yeniden başlat, kalan veriyi ve yeni gelenleri işle
print("2. Aşama: akis_iskelet.py aynı checkpointten yeniden başlatılıyor...", flush=True)
p2 = subprocess.Popen(
    ["spark-submit", "/kit/is/akis_iskelet.py", "--sablon", "satis", "--cikti", "s3",
     "--watermark", "30 seconds", "--pencere", "30 seconds", "--tetik", "5 seconds", "--sure", "110"],
    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
)
p2.wait()
print(">>> 2. Aşama tamamlandı. S3 çıktısı ve Kafka karşılaştırılıyor...", flush=True)

# 3. Karşılaştırma
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("adet", T.IntegerType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
])

sp = SparkSession.builder.appName("z8-restart-kontrol").getOrCreate()
sp.sparkContext.setLogLevel("ERROR")

ham_k = (sp.read.format("kafka")
         .option("kafka.bootstrap.servers", "kafka:29092")
         .option("subscribe", "satislar")
         .option("startingOffsets", "earliest")
         .load())
kafka_mesaj = ham_k.count()
gecerli_k = (ham_k.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
             .select("o.*")
             .filter(
                 F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull() &
                 F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull() &
                 F.col("adet").isNotNull() & (F.col("adet") > 0) &
                 F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
                 F.col("tur").isin("satis", "iade", "stok_girisi")
             ))
tekil_k = gecerli_k.dropDuplicates(["siparis_id"]).count()

s3_out = sp.read.parquet("s3a://islenmis/akis/satis/")
s3_olay = s3_out.agg(F.coalesce(F.sum("olay_sayisi"), F.lit(0))).collect()[0][0]
s3_pencere = s3_out.count()

s3_urun = sp.read.parquet("s3a://islenmis/akis/satis_urun/")
s3_urun_olay = s3_urun.agg(F.coalesce(F.sum("olay_sayisi"), F.lit(0))).collect()[0][0]

print(f"Kafka toplam mesaj={kafka_mesaj}, Geçerli tekil={tekil_k}")
print(f"S3 (yeniden başlatma sonrası) mağaza pencere toplam olay={s3_olay} ({s3_pencere} satır), ürün toplam olay={s3_urun_olay}")

with open("/kit/kanit/z8_restart_olcum.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["metrik", "deger"])
    w.writerow(["kafka_toplam_mesaj", kafka_mesaj])
    w.writerow(["kafka_gecerli_tekil", tekil_k])
    w.writerow(["s3_magaza_cikti_olay", s3_olay])
    w.writerow(["s3_urun_cikti_olay", s3_urun_olay])
    w.writerow(["fark_tekil_eksi_s3", tekil_k - s3_olay])

sp.stop()
