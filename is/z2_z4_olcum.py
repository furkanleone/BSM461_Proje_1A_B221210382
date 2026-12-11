# -*- coding: utf-8 -*-
"""Z2 (Dosya Biçimi & Kodek) + Z4 (Nesne Deposu & Küçük Dosya) + Z3 (Çarpıklık) Ölçüm Betiği."""
import csv
import time
from pyspark.sql import SparkSession, functions as F, types as T

SCHEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("adet", T.IntegerType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
])

def s3a_boyut(spark, uri):
    sc = spark.sparkContext
    jvm = sc._jvm
    conf = sc._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(conf)
    if not fs.exists(path):
        return 0, 0
    it = fs.listFiles(path, True)
    total_bytes, file_count = 0, 0
    while it.hasNext():
        st = it.next()
        name = st.getPath().getName()
        if not name.startswith("_") and not name.startswith("."):
            total_bytes += st.getLen()
            file_count += 1
    return total_bytes, file_count

spark = SparkSession.builder.appName("z2-z4-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

HAM = "s3a://ham/satis/"
sonuclar = []

# 1. Ham JSON: şema çıkarımı vs açık şema okuma
t0 = time.time()
n_infer = spark.read.json(HAM).count()
t_infer = time.time() - t0
print(f"JSON şema çıkarımlı okuma: {n_infer:,} satır -> {t_infer:.2f} s")
sonuclar.append(["Z2_json_sema_cikarim_s", 1, round(t_infer, 3), "saniye"])

t0 = time.time()
ham_raw = spark.read.schema(SCHEMA).json(HAM)
n_explicit = ham_raw.count()
t_explicit = time.time() - t0
print(f"JSON açık şemalı okuma  : {n_explicit:,} satır -> {t_explicit:.2f} s")
sonuclar.append(["Z2_json_acik_sema_s", 1, round(t_explicit, 3), "saniye"])

# 2. Kirli veri ayrımı ve tekilleştirme
ham_typed = (ham_raw
    .withColumn("olay_ts", F.to_timestamp("olay_zamani"))
    .withColumn("tarih", F.to_date("olay_ts")))

zorunlu = ["olay_ts", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
kirli_kosul = F.lit(False)
for c in zorunlu:
    kirli_kosul = kirli_kosul | F.col(c).isNull()

gecerli_ham = ham_typed.filter(~kirli_kosul)
kirli_sayisi = n_explicit - gecerli_ham.count()
temiz = gecerli_ham.dropDuplicates(["siparis_id"])
temiz_sayisi = temiz.count()
tekrar_sayisi = (n_explicit - kirli_sayisi) - temiz_sayisi
print(f"Temizleme -> Toplam: {n_explicit:,}, Kirli (eksik/null): {kirli_sayisi:,}, Tekrar (siparis_id): {tekrar_sayisi:,}, Temiz tekil: {temiz_sayisi:,}")

temiz.cache()
temiz.count()

# 3. Kodek karşılaştırması: snappy, zstd, gzip (+ Z4 coalesce karşılaştırması)
kodekler = [
    ("snappy", "s3a://islenmis/satis_snappy/", None),
    ("zstd",   "s3a://islenmis/satis_zstd/",   None),
    ("gzip",   "s3a://islenmis/satis_gzip/",   None),
    ("zstd_coalesce1", "s3a://islenmis/satis_zstd_tekdosya/", 1),
]

for ad, hedef, coal in kodekler:
    codec = ad.split("_")[0]
    df_w = temiz.coalesce(coal) if coal else temiz
    t0 = time.time()
    df_w.write.mode("overwrite").option("compression", codec).partitionBy("tarih").parquet(hedef)
    tw = time.time() - t0
    b, fc = s3a_boyut(spark, hedef)
    print(f"Parquet ({ad:15s}): yazma={tw:.2f} s, boyut={b:,} B ({b/1024/1024:.2f} MB), dosya={fc}, ort={b/max(fc,1)/1024/1024:.2f} MB/dosya")
    sonuclar.append([f"Z2_parquet_{ad}_yazma_s", 1, round(tw, 3), "saniye"])
    sonuclar.append([f"Z2_parquet_{ad}_boyut_byte", 1, b, "byte"])
    sonuclar.append([f"Z4_parquet_{ad}_dosya_sayisi", 1, fc, "dosya"])

ham_b, ham_fc = s3a_boyut(spark, HAM)
print(f"Ham JSON               : boyut={ham_b:,} B ({ham_b/1024/1024:.2f} MB), dosya={ham_fc}, ort={ham_b/max(ham_fc,1)/1024/1024:.2f} MB/dosya")
sonuclar.append(["Z2_json_boyut_byte", 1, ham_b, "byte"])
sonuclar.append(["Z4_json_dosya_sayisi", 1, ham_fc, "dosya"])

# 4. Aynı analitik sorgu (3 tekrar): JSON vs Parquet (snappy, zstd, gzip)
# Sorgu: Son 7 günde 'satis' türünde ürün başına ciro ve satış adedi (ilk 10)
def sorgu_olcum(okuma_fn, ad):
    sureler = []
    for i in range(3):
        t0 = time.time()
        df = okuma_fn()
        res = (df.filter((F.col("tur") == "satis") & (F.col("tarih") >= "2026-11-29"))
                 .groupBy("urun_id")
                 .agg(F.sum("adet").alias("toplam_adet"),
                      F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro"))
                 .orderBy(F.desc("ciro"))
                 .limit(10)
                 .collect())
        dt = time.time() - t0
        sureler.append(dt)
    ort = sum(sureler) / len(sureler)
    print(f"Sorgu [{ad:15s}] 3 tekrar: {[round(x, 3) for x in sureler]} -> ort={ort:.3f} s")
    sonuclar.append([f"Z2_sorgu_{ad}_ort_s", 3, round(ort, 3), "saniye"])
    return ort

sorgu_olcum(lambda: spark.read.schema(SCHEMA).json(HAM).withColumn("tarih", F.to_date(F.to_timestamp("olay_zamani"))), "json")
sorgu_olcum(lambda: spark.read.parquet("s3a://islenmis/satis_snappy/"), "parquet_snappy")
sorgu_olcum(lambda: spark.read.parquet("s3a://islenmis/satis_zstd/"), "parquet_zstd")
sorgu_olcum(lambda: spark.read.parquet("s3a://islenmis/satis_gzip/"), "parquet_gzip")

with open("/kit/kanit/z2_z4_olcum.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["olcum", "tekrar", "deger", "birim"])
    w.writerows(sonuclar)

spark.stop()
