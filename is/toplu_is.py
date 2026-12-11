# -*- coding: utf-8 -*-
"""TOPLU HAT — Gerçek Zamanlı Satış ve Stok Takibi (Şablon 2).

Çalıştırma:
  docker compose exec spark spark-submit is/toplu_is.py --sablon satis
  (İsteğe bağlı: --ui-bekle 15 ile Spark UI ekran görüntüsü almak için bitişte bekler)
"""
import argparse
import csv
import io
import os
import time
from contextlib import redirect_stdout
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["log", "satis", "iot", "haber"])
ap.add_argument("--ui-bekle", type=int, default=0, help="Spark UI (4040) görüntüsü için saniye bekle")
ap.add_argument("--kiyas", action="store_true", help="Z5 performans kararını 3x önce/sonra ölç")
a = ap.parse_args()

if a.sablon != "satis":
    raise SystemExit("Bu proje yalnızca Şablon 2 (satis) için özelleştirilmiştir.")

spark = (SparkSession.builder
         .appName("toplu-satis-b221210382")
         .config("spark.sql.parquet.compression.codec", "zstd")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

HAM = "s3a://ham/satis/"
URUNLER_CSV = "s3a://ham/boyut/satis/urunler.csv"
MAGAZALAR_CSV = "s3a://ham/boyut/satis/magazalar.csv"
STOK_CSV = "s3a://ham/satis_baslangic_stok.csv"
PARQUET_HEDEF = "s3a://islenmis/satis/"
KARANTINA_HEDEF = "s3a://islenmis/satis_karantina/"
DELTA_HEDEF = "s3a://tablolar/satis"

SCHEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("adet", T.IntegerType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
])

# ── 1. Ham veriyi açık şemayla oku ─────────────────────────────────────────
t0 = time.time()
ham = (spark.read.schema(SCHEMA).json(HAM)
       .withColumn("olay_ts", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_ts")))
ham_sayisi = ham.count()
print(f"Ham satır (açık şema): {ham_sayisi:,} ({time.time() - t0:.2f} s)")

# ── 2. Kirli veri karantinası ve siparis_id ile tekilleştirme (idempotentlik) ─
zorunlu = ["olay_ts", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
kirli_kosul = F.lit(False)
for col_name in zorunlu:
    kirli_kosul = kirli_kosul | F.col(col_name).isNull()
kirli_kosul = kirli_kosul | (F.col("adet") <= 0) | (F.col("birim_fiyat") <= 0) | (~F.col("tur").isin("satis", "iade", "stok_girisi"))

kirli_df = ham.filter(kirli_kosul)
gecerli_df = ham.filter(~kirli_kosul)
temiz = gecerli_df.dropDuplicates(["siparis_id"])

kirli_df.coalesce(1).write.mode("overwrite").parquet(KARANTINA_HEDEF)
print(f"Temiz tekil veri hazırlandı -> {KARANTINA_HEDEF} karantina yazıldı.")

# ── 3. Temiz veriyi Parquet (Zstd) ve Delta Lake olarak yaz ───────────────
t0 = time.time()
temiz.coalesce(1).write.mode("overwrite").partitionBy("tarih").parquet(PARQUET_HEDEF)
t_parq = time.time() - t0
print(f"Parquet (zstd, günlük tek dosya) yazıldı ({t_parq:.2f} s)")

t0 = time.time()
temiz.coalesce(1).write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("tarih").save(DELTA_HEDEF)
t_delta = time.time() - t0
print(f"Delta tablosu yazıldı: {DELTA_HEDEF} ({t_delta:.2f} s)")

# ── 4. Boyut tablolarını oku ve analiz sorgularını çalıştır ──────────────
tablo = spark.read.format("delta").load(DELTA_HEDEF)
urunler = spark.read.option("header", True).option("inferSchema", True).csv(URUNLER_CSV)
magazalar = spark.read.option("header", True).option("inferSchema", True).csv(MAGAZALAR_CSV)

# Toplu Soru 1: Kategori ve ürün bazında net ciro, brüt kâr ve iade oranı
sorgu1 = (
    tablo.filter(F.col("tur").isin("satis", "iade"))
    .join(F.broadcast(urunler), on="urun_id", how="inner")
    .withColumn("isaret", F.when(F.col("tur") == "satis", F.lit(1.0)).otherwise(F.lit(-1.0)))
    .withColumn("satir_ciro", F.col("isaret") * F.col("adet") * F.col("birim_fiyat"))
    .withColumn("satir_kar", F.col("isaret") * F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet")))
    .groupBy("kategori")
    .agg(
        F.countDistinct("urun_id").alias("urun_cesidi"),
        F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
        F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
        F.round(F.sum("satir_ciro"), 2).alias("net_ciro"),
        F.round(F.sum("satir_kar"), 2).alias("brut_kar"),
    )
    .withColumn("iade_orani_pct", F.round(100.0 * F.col("iade_adet") / F.col("satis_adet"), 2))
    .orderBy(F.desc("net_ciro"))
)

# Toplu Soru 2: Mağaza m² verimliliği + saatlik/günlük yoğunluk
sorgu2_magaza = (
    tablo.filter(F.col("tur").isin("satis", "iade"))
    .join(F.broadcast(magazalar), on="magaza_id", how="inner")
    .withColumn("isaret", F.when(F.col("tur") == "satis", F.lit(1.0)).otherwise(F.lit(-1.0)))
    .withColumn("satir_ciro", F.col("isaret") * F.col("adet") * F.col("birim_fiyat"))
    .groupBy("magaza_id", "sehir", "metrekare")
    .agg(
        F.count("*").alias("islem_sayisi"),
        F.round(F.sum("satir_ciro"), 2).alias("net_ciro"),
    )
    .withColumn("ciro_per_m2", F.round(F.col("net_ciro") / F.col("metrekare"), 2))
    .orderBy(F.desc("ciro_per_m2"))
)

sorgu2_saat = (
    tablo.withColumn("tr_saat", (F.hour("olay_ts") + F.lit(3)) % F.lit(24))
    .groupBy("tr_saat")
    .agg(
        F.count("*").alias("olay_sayisi"),
        F.round(F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat")).otherwise(0.0)), 2).alias("satis_cirosu"),
    )
    .orderBy("tr_saat")
)

os.makedirs("/kit/kanit", exist_ok=True)
os.makedirs("/kit/analiz/cikti", exist_ok=True)

buf1 = io.StringIO()
with redirect_stdout(buf1):
    sorgu1.explain(mode="formatted")
with open("/kit/kanit/explain-1.txt", "w", encoding="utf-8") as f:
    f.write(buf1.getvalue())

buf2 = io.StringIO()
with redirect_stdout(buf2):
    sorgu2_magaza.explain(mode="formatted")
with open("/kit/kanit/explain-2.txt", "w", encoding="utf-8") as f:
    f.write(buf2.getvalue())

def save_csv(df, path):
    rows = df.collect()
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        for r in rows:
            w.writerow(list(r))

print("=== Toplu Soru 1: Kategori Performansı ===")
sorgu1.show(truncate=False)
save_csv(sorgu1, "/kit/analiz/cikti/kategori_ozet.csv")

print("=== Toplu Soru 2a: Mağaza m² Verimliliği ===")
sorgu2_magaza.show(20, truncate=False)
save_csv(sorgu2_magaza, "/kit/analiz/cikti/magaza_ozet.csv")

print("=== Toplu Soru 2b: Türkiye Saatine Göre Yoğunluk ===")
sorgu2_saat.show(24, truncate=False)
save_csv(sorgu2_saat, "/kit/analiz/cikti/saat_ozet.csv")

# Günlük özet de dışa aktarılır (grafikler için)
sorgu_gun = (
    tablo.groupBy("tarih")
    .agg(
        F.count("*").alias("toplam_olay"),
        F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
        F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
        F.round(F.sum(
            F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
             .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
             .otherwise(0.0)
        ), 2).alias("net_ciro"),
    )
    .orderBy("tarih")
)
save_csv(sorgu_gun, "/kit/analiz/cikti/gun_ozet.csv")

# Ürün bazında iade oranı ve net ciro özeti de dışa aktarılır (grafikler ve MongoDB için)
sorgu_urun = (
    tablo.filter(F.col("tur").isin("satis", "iade"))
    .join(F.broadcast(urunler), on="urun_id", how="inner")
    .withColumn("isaret", F.when(F.col("tur") == "satis", 1.0).otherwise(-1.0))
    .groupBy("urun_id", "kategori", "marka")
    .agg(
        F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
        F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
        F.round(F.sum(F.col("isaret") * F.col("adet") * F.col("birim_fiyat")), 2).alias("net_ciro"),
        F.round(F.sum(F.col("isaret") * F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet"))), 2).alias("brut_kar"),
    )
    .withColumn("iade_orani_pct", F.when(F.col("satis_adet") > 0, F.round(100.0 * F.col("iade_adet") / F.col("satis_adet"), 2)).otherwise(0.0))
    .orderBy(F.desc("net_ciro"))
)
save_csv(sorgu_urun, "/kit/analiz/cikti/urun_ozet.csv")

# ── 5. Z5 Performans Kararı Ölçümü (Broadcast Join vs SortMergeJoin, 3 tekrar) ─
if a.kiyas:
    def olc_join(broadcast_acik):
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760" if broadcast_acik else "-1")
        sureler = []
        for _ in range(3):
            t_start = time.time()
            u_df = F.broadcast(urunler) if broadcast_acik else urunler
            q = (
                tablo.filter(F.col("tur").isin("satis", "iade"))
                .join(u_df, on="urun_id", how="inner")
                .withColumn("isaret", F.when(F.col("tur") == "satis", 1.0).otherwise(-1.0))
                .groupBy("kategori")
                .agg(F.sum(F.col("isaret") * F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet"))).alias("kar"))
            )
            q.collect()
            sureler.append(time.time() - t_start)
        return sureler

    once_s = olc_join(False)   # SortMergeJoin (2 shuffle Exchange + Sort!)
    sonra_s = olc_join(True)   # BroadcastHashJoin (join shuffle yok!)
    print(f"ÖNCE (SortMergeJoin)    3 tekrar: {[round(x, 3) for x in once_s]} -> ort={sum(once_s)/3:.3f} s")
    print(f"SONRA (BroadcastJoin)   3 tekrar: {[round(x, 3) for x in sonra_s]} -> ort={sum(sonra_s)/3:.3f} s")

    # SortMergeJoin planını da kanıta kaydet (karşılaştırma için)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    buf_smj = io.StringIO()
    with redirect_stdout(buf_smj):
        (tablo.filter(F.col("tur").isin("satis", "iade"))
         .join(urunler, on="urun_id", how="inner")
         .groupBy("kategori").count().explain(mode="formatted"))
    with open("/kit/kanit/explain-once-smj.txt", "w", encoding="utf-8") as f:
        f.write(buf_smj.getvalue())

    with open("/kit/kanit/z5_olcum.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["olcum", "tekrar", "deger", "birim"])
        w.writerow(["Z5_join_once_sortmerge_ort_s", 3, round(sum(once_s) / 3, 3), "saniye"])
        w.writerow(["Z5_join_sonra_broadcast_ort_s", 3, round(sum(sonra_s) / 3, 3), "saniye"])

if a.ui_bekle > 0:
    print(f"Spark UI (http://localhost:4040) için {a.ui_bekle} sn bekleniyor...")
    time.sleep(a.ui_bekle)

spark.stop()
