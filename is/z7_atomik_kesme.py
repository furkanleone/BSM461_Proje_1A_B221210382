# -*- coding: utf-8 -*-
"""Z7 Atomik Yazma (Yarıda Kesme) Deneyi — Delta vs Çıplak Parquet tam yazma anında kesilir."""
import csv
import subprocess
import sys
import time
from pyspark.sql import SparkSession

if "--yaz-delta" in sys.argv or "--yaz-parquet" in sys.argv:
    mod = "delta" if "--yaz-delta" in sys.argv else "parquet"
    hedef = "s3a://tablolar/_test_atomik" if mod == "delta" else "s3a://islenmis/_test_atomik_parquet"
    spark = SparkSession.builder.appName(f"z7-kesme-{mod}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.format("delta").option("versionAsOf", 3).load("s3a://tablolar/satis")
    # Önce belleğe al ki yazma hemen başlasın ve ortasında kesilebilsin
    df.cache()
    n = df.count()
    print(f"HAZIR_{mod}_{n}", flush=True)
    if mod == "delta":
        df.repartition(32).write.format("delta").mode("overwrite").partitionBy("tarih").save(hedef)
    else:
        df.repartition(32).write.mode("overwrite").option("compression", "gzip").partitionBy("tarih").parquet(hedef)
    print(f"BITTI_{mod}", flush=True)
    spark.stop()
    sys.exit(0)

def kes(bayrak, bekle_sn):
    p = subprocess.Popen(
        ["spark-submit", "/kit/is/z7_atomik_kesme.py", bayrak],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )
    t0 = time.time()
    while time.time() - t0 < 90:
        line = p.stdout.readline()
        if not line:
            break
        if "HAZIR_" in line:
            time.sleep(bekle_sn)  # S3 yazması tam ortasındayken kes
            p.kill()
            break
    p.wait()

# Çıplak Parquet yazmasını tam ortasında (10 sn sonra) kes
kes("--yaz-parquet", 10)
# Delta yazmasını tam ortasında (10 sn sonra) kes
kes("--yaz-delta", 10)

spark = SparkSession.builder.appName("z7-kesme-kontrol").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

try:
    d_cnt = spark.read.format("delta").load("s3a://tablolar/_test_atomik").count()
    d_durum = f"OK ({d_cnt:,} satir)"
except Exception as e:
    d_cnt = -1
    d_durum = f"HATA: {type(e).__name__}: {str(e)[:150]}"

try:
    p_cnt = spark.read.parquet("s3a://islenmis/_test_atomik_parquet").count()
    p_durum = f"BOZUK/EKSIK ({p_cnt:,} satir)" if p_cnt != 2987944 else f"OK ({p_cnt:,} satir)"
except Exception as e:
    p_cnt = -1
    p_durum = f"HATA (tablo bozuldu): {type(e).__name__}: {str(e)[:150]}"

print(f"Delta sonucu  : {d_durum}")
print(f"Parquet sonucu: {p_durum}")

with open("/kit/kanit/z7_atomik_kesme.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["format", "okunan_satir", "durum"])
    w.writerow(["delta", d_cnt, d_durum])
    w.writerow(["parquet", p_cnt, p_durum])

spark.stop()
