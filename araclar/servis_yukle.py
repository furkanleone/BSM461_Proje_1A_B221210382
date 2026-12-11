# -*- coding: utf-8 -*-
"""Z6 (Servis Deposu — MongoDB 7): Veri modelleme, yükleme ve p50/p95/p99 gecikme ölçümü."""
import csv
import io
import random
import statistics
import time
import sys
sys.path.insert(0, "/kit/araclar")
from pymongo import MongoClient, UpdateOne
from ortak import MONGO_ADRES, s3

client = MongoClient(MONGO_ADRES)
db = client["satis_db"]

# ── 1. Başlangıç stoğunu S3'ten okuyup anlik_stok koleksiyonuna yükle ──────
s3c = s3()
stok_csv = s3c.get_object(Bucket="ham", Key="satis_baslangic_stok.csv")["Body"].read().decode("utf-8")
urun_csv = s3c.get_object(Bucket="ham", Key="boyut/satis/urunler.csv")["Body"].read().decode("utf-8")

urun_meta = {}
for row in csv.DictReader(io.StringIO(urun_csv)):
    urun_meta[int(row["urun_id"])] = {
        "kategori": row["kategori"],
        "marka": row["marka"],
        "birim_maliyet": float(row["birim_maliyet"]),
    }

KRITIK_ESIK = 20
stok_docs = []
for row in csv.DictReader(io.StringIO(stok_csv)):
    uid = int(row["urun_id"])
    bas = int(row["baslangic_stok"])
    meta = urun_meta.get(uid, {})
    stok_docs.append({
        "_id": uid,
        "urun_id": uid,
        "kategori": meta.get("kategori"),
        "marka": meta.get("marka"),
        "baslangic_stok": bas,
        "guncel_stok": bas,
        "kritik_esik": KRITIK_ESIK,
        "kritik_mi": bas < KRITIK_ESIK,
    })

db.anlik_stok.drop()
db.anlik_stok.insert_many(stok_docs)
db.anlik_stok.create_index([("kritik_mi", 1), ("guncel_stok", 1)])
db.anlik_stok.create_index([("kategori", 1)])
print(f"anlik_stok yüklendi: {db.anlik_stok.count_documents({})} ürün")

# ── 2. Toplu iş çıktılarını MongoDB'ye yükle (urun_ozet, magaza_ozet) ──────
def yukle_csv(yol, koleksiyon, id_alan, int_alanlar=(), float_alanlar=()):
    db[koleksiyon].drop()
    docs = []
    with open(yol, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            d = dict(r)
            for k in int_alanlar:
                d[k] = int(d[k])
            for k in float_alanlar:
                d[k] = float(d[k])
            d["_id"] = d[id_alan]
            docs.append(d)
    if docs:
        db[koleksiyon].insert_many(docs)
    return len(docs)

n_u = yukle_csv("/kit/analiz/cikti/urun_ozet.csv", "urun_ozet", "urun_id",
                int_alanlar=("urun_id", "satis_adet", "iade_adet"),
                float_alanlar=("net_ciro", "brut_kar", "iade_orani_pct"))
db.urun_ozet.create_index([("kategori", 1), ("net_ciro", -1)])
db.urun_ozet.create_index([("iade_orani_pct", -1)])

n_m = yukle_csv("/kit/analiz/cikti/magaza_ozet.csv", "magaza_ozet", "magaza_id",
                int_alanlar=("magaza_id", "metrekare", "islem_sayisi"),
                float_alanlar=("net_ciro", "ciro_per_m2"))
db.magaza_ozet.create_index([("net_ciro", -1)])
db.magaza_ozet.create_index([("ciro_per_m2", -1)])
print(f"urun_ozet: {n_u} belge | magaza_ozet: {n_m} belge")

# ── 3. Akış çıktısı (Parquet/DuckDB üzerinden) varsa anlik_stok ve pencere cirosunu güncelle ─
import duckdb
con = duckdb.connect()
con.execute("LOAD httpfs;")
con.execute("SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';"
            "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';")
try:
    deg = con.sql("SELECT urun_id, sum(net_stok_degisimi) AS delta FROM 's3://islenmis/akis/satis_urun/*.parquet' GROUP BY 1").fetchall()
    ops = []
    for uid, delta in deg:
        doc = db.anlik_stok.find_one({"_id": int(uid)})
        if doc:
            yeni = doc["baslangic_stok"] + int(delta)
            ops.append(UpdateOne({"_id": int(uid)}, {"$set": {"guncel_stok": yeni, "kritik_mi": yeni < KRITIK_ESIK}}))
    if ops:
        db.anlik_stok.bulk_write(ops)
        print(f"Akış stok güncellemeleri MongoDB'ye işlendi: {len(ops)} ürün")
except Exception as e:
    print(f"Akış stok çıktısı henüz yok (akış çalıştıktan sonra tekrar yüklenebilir): {e}")

try:
    mag_win = con.sql("SELECT pencere_baslangic, pencere_bitis, magaza_id, olay_sayisi, satis_adet, iade_adet, net_ciro FROM 's3://islenmis/akis/satis/*.parquet'").fetchall()
    db.magaza_pencere_ciro.drop()
    w_docs = []
    for pb, pe, mid, osay, sa, ia, nc in mag_win:
        w_docs.append({
            "_id": f"{mid}_{pb.isoformat()}",
            "magaza_id": int(mid),
            "pencere_baslangic": pb.isoformat(),
            "pencere_bitis": pe.isoformat(),
            "olay_sayisi": int(osay),
            "satis_adet": int(sa),
            "iade_adet": int(ia),
            "net_ciro": float(nc),
        })
    if w_docs:
        db.magaza_pencere_ciro.insert_many(w_docs)
        db.magaza_pencere_ciro.create_index([("pencere_baslangic", -1), ("net_ciro", -1)])
        print(f"magaza_pencere_ciro yüklendi: {len(w_docs)} pencere kaydı")
except Exception as e:
    print(f"Akış mağaza pencere çıktısı henüz yok: {e}")

# ── 4. Erişim Deseni Gecikme Ölçümü (1000 tekrar -> p50, p95, p99 ms) ──────
rng = random.Random(461)

def olc_sorgu(ad, fn, tekrar=1000):
    # Isınma
    for _ in range(20):
        fn()
    sureler_ms = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        fn()
        sureler_ms.append((time.perf_counter() - t0) * 1000.0)
    sureler_ms.sort()
    p50 = sureler_ms[int(0.50 * tekrar)]
    p95 = sureler_ms[int(0.95 * tekrar)]
    p99 = sureler_ms[int(0.99 * tekrar)]
    ort = statistics.mean(sureler_ms)
    print(f"[{ad:30s}] {tekrar} sorgu -> ort={ort:.3f} ms | p50={p50:.3f} ms | p95={p95:.3f} ms | p99={p99:.3f} ms")
    return ort, p50, p95, p99

r1 = olc_sorgu("E1: urun_id stok nokta sorgu", lambda: db.anlik_stok.find_one({"_id": rng.randint(1, 500)}))
r2 = olc_sorgu("E2: kritik stok uyarı listesi", lambda: list(db.anlik_stok.find({"kritik_mi": True}).sort("guncel_stok", 1).limit(20)))
r3 = olc_sorgu("E3: magaza ciro lider tablosu", lambda: list(db.magaza_ozet.find().sort("net_ciro", -1).limit(10)))
r4 = olc_sorgu("E4: kategori en cok satanlar", lambda: list(db.urun_ozet.find({"kategori": "kozmetik"}).sort("net_ciro", -1).limit(10)))

with open("/kit/kanit/z6_servis_olcum.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["erisim_deseni", "tekrar", "ort_ms", "p50_ms", "p95_ms", "p99_ms"])
    for ad, r in [("E1_urun_nokta_sorgu", r1), ("E2_kritik_stok_liste", r2), ("E3_magaza_liderlik", r3), ("E4_kategori_top10", r4)]:
        w.writerow([ad, 1000, round(r[0], 3), round(r[1], 3), round(r[2], 3), round(r[3], 3)])
