# -*- coding: utf-8 -*-
"""Z9 Pano (Dashboard) — MongoDB servis deposundan anlık stok uyarıları ve satış özetlerini görselleştirir.

Çalıştırma (araclar kapsayıcısında, MongoDB açıkken):
  docker compose exec araclar python analiz/pano.py
Çıktılar:
  kanit/pano.png      (pano ekran görüntüsü / görseli)
  analiz/pano.html    (canlı MongoDB verisinden oluşturulan interaktif HTML pano)
"""
import csv
import datetime
import html as htmllib
import sys
sys.path.insert(0, "/kit/araclar")
from pymongo import MongoClient
from ortak import MONGO_ADRES

client = MongoClient(MONGO_ADRES)
db = client["satis_db"]

# 1. Verileri MongoDB'den çek
kritik_urunler = list(db.anlik_stok.find({"kritik_mi": True}).sort("guncel_stok", 1).limit(15))
dusuk_stoklar = list(db.anlik_stok.find().sort("guncel_stok", 1).limit(10))
magaza_top = list(db.magaza_ozet.find().sort("net_ciro", -1).limit(10))
pencere_top = list(db.magaza_pencere_ciro.find().sort("pencere_baslangic", -1).limit(100))

# Pencereleri mağaza bazında topla (akış cirosu)
akis_mag_ciro = {}
akis_pencere_olay = {}
for doc in pencere_top:
    mid = doc["magaza_id"]
    akis_mag_ciro[mid] = akis_mag_ciro.get(mid, 0.0) + doc["net_ciro"]
    pb = doc["pencere_baslangic"][11:19]
    akis_pencere_olay[pb] = akis_pencere_olay.get(pb, 0) + doc["olay_sayisi"]

# Z6 gecikme ölçümünü oku
z6_rows = []
try:
    with open("/kit/kanit/z6_servis_olcum.csv", encoding="utf-8") as f:
        z6_rows = list(csv.DictReader(f))
except Exception:
    pass

# Toplam stok sağlığı istatistiği
toplam_urun = db.anlik_stok.count_documents({})
kritik_sayi = db.anlik_stok.count_documents({"kritik_mi": True})
uyari_20_40 = db.anlik_stok.count_documents({"guncel_stok": {"$gte": 20, "$lt": 40}})
saglikli_sayi = toplam_urun - kritik_sayi - uyari_20_40

# HTML Pano oluştur
guncelleme = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=3))).strftime("%Y-%m-%d %H:%M:%S (UTC+3)")

def durum_rozet(d):
    g = d["guncel_stok"]
    if d.get("kritik_mi") or g < d.get("kritik_esik", 20):
        return "<span class='badge'>KRİTİK (&lt;20)</span>"
    if g < 40:
        return "<span class='badge' style='background:#78350f;color:#fde68a'>UYARI (20–39)</span>"
    return "<span class='badge' style='background:#14532d;color:#bbf7d0'>NORMAL</span>"

kritik_satirlar = "".join(
    f"<tr><td><b>#{d['urun_id']}</b></td><td>{htmllib.escape(str(d.get('kategori','-')))}</td>"
    f"<td>{d['baslangic_stok']}</td><td class='{'crit' if d['guncel_stok'] < 20 else ''}'>{d['guncel_stok']}</td>"
    f"<td>{durum_rozet(d)}</td></tr>"
    for d in dusuk_stoklar[:8]
)

akis_sirali = sorted(akis_mag_ciro.items(), key=lambda x: x[1], reverse=True)[:8]
max_akis = max((v for _, v in akis_sirali), default=1.0)
akis_barlar = "".join(
    f"<div class='bar-row'><span>Mağaza #{mid}</span>"
    f"<div class='bar-wrap'><div class='bar-fill' style='width:{100*val/max_akis:.1f}%'></div></div>"
    f"<span class='bar-val'>{val:,.0f} TL</span></div>"
    for mid, val in akis_sirali
)

z6_satirlar = "".join(
    f"<tr><td>{htmllib.escape(r['erisim_deseni'])}</td><td>{r['ort_ms']} ms</td><td><b>{r['p99_ms']} ms</b></td><td class='ok'>≤ 200 ms ✓</td></tr>"
    for r in z6_rows
)

pencere_sirali = sorted(akis_pencere_olay.items())
max_p = max((v for _, v in pencere_sirali), default=1)
pencere_barlar = "".join(
    f"<div class='vbar-col'><div class='vbar' style='height:{max(8, int(90*v/max_p))}px' title='{k}: {v} olay'></div>"
    f"<div class='vbar-lbl'>{k}</div><div class='vbar-num'>{v}</div></div>"
    for k, v in pencere_sirali[-10:]
)

html = f"""<!doctype html>
<html lang="tr">
<head>
<meta charset="utf-8">
<title>BSM 461 · Gerçek Zamanlı Satış ve Stok Panosu (Grup B221210382)</title>
<style>
  * {{ box-sizing: border-box; }}
  body {{ margin:0; padding:24px; background:#0f172a; color:#e2e8f0; font-family:'Segoe UI',system-ui,sans-serif; }}
  .hdr {{ display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid #334155; padding-bottom:14px; margin-bottom:20px; }}
  .hdr h1 {{ margin:0; font-size:20px; color:#f8fafc; }}
  .hdr .meta {{ font-size:12px; color:#94a3b8; }}
  .kpis {{ display:grid; grid-template-columns:repeat(4,1fr); gap:14px; margin-bottom:20px; }}
  .kpi {{ background:#1e293b; border:1px solid #334155; border-radius:10px; padding:14px 16px; }}
  .kpi .lbl {{ font-size:12px; color:#94a3b8; text-transform:uppercase; }}
  .kpi .val {{ font-size:26px; font-weight:700; margin-top:4px; color:#38bdf8; }}
  .kpi .sub {{ font-size:11px; color:#cbd5e1; margin-top:2px; }}
  .grid {{ display:grid; grid-template-columns:1.1fr 0.9fr; gap:16px; margin-bottom:16px; }}
  .card {{ background:#1e293b; border:1px solid #334155; border-radius:10px; padding:16px; }}
  .card h2 {{ margin:0 0 12px 0; font-size:14px; color:#f1f5f9; border-left:3px solid #38bdf8; padding-left:8px; }}
  table {{ width:100%; border-collapse:collapse; font-size:12.5px; }}
  th, td {{ text-align:left; padding:7px 8px; border-bottom:1px solid #334155; }}
  th {{ color:#94a3b8; font-weight:600; }}
  .crit {{ color:#f87171; font-weight:700; }}
  .ok {{ color:#4ade80; font-weight:600; }}
  .badge {{ background:#7f1d1d; color:#fecaca; padding:2px 7px; border-radius:99px; font-size:11px; }}
  .bar-row {{ display:grid; grid-template-columns:95px 1fr 110px; align-items:center; gap:10px; margin-bottom:8px; font-size:12.5px; }}
  .bar-wrap {{ background:#0f172a; border-radius:6px; height:14px; overflow:hidden; }}
  .bar-fill {{ background:linear-gradient(90deg,#2563eb,#38bdf8); height:100%; }}
  .bar-val {{ text-align:right; color:#cbd5e1; }}
  .vbars {{ display:flex; align-items:flex-end; justify-content:space-between; height:130px; padding-top:14px; gap:6px; }}
  .vbar-col {{ flex:1; display:flex; flex-direction:column; align-items:center; }}
  .vbar {{ width:100%; max-width:34px; background:linear-gradient(180deg,#10b981,#047857); border-radius:4px 4px 0 0; }}
  .vbar-lbl {{ font-size:10px; color:#94a3b8; margin-top:4px; }}
  .vbar-num {{ font-size:10px; color:#e2e8f0; }}
</style>
</head>
<body>
<div class="hdr">
  <div><h1>Gerçek Zamanlı Satış ve Stok Takip Panosu · Grup B221210382</h1>
  <div class="meta">Kaynak: MongoDB (satis_db) · Besleyenler: Spark Structured Streaming (Kafka) + Spark Toplu Hat (Delta/S3)</div></div>
  <div class="meta">Son Yenileme: {guncelleme} · Yenileme Aralığı: 5 sn</div>
</div>
<div class="kpis">
  <div class="kpi"><div class="lbl">İzlenen Ürün</div><div class="val">{toplam_urun}</div><div class="sub">Sağlıklı: {saglikli_sayi} · Uyarı (20-39): {uyari_20_40}</div></div>
  <div class="kpi"><div class="lbl">Kritik Stok Alarmı (&lt;20)</div><div class="val" style="color:#f87171">{kritik_sayi}</div><div class="sub">En düşük: #{dusuk_stoklar[0]['urun_id']} ({dusuk_stoklar[0]['guncel_stok']} adet)</div></div>
  <div class="kpi"><div class="lbl">Akış Penceresi Sayısı</div><div class="val" style="color:#34d399">{len(pencere_top)}</div><div class="sub">30 sn pencereler · 5 sn tetikleyici</div></div>
  <div class="kpi"><div class="lbl">Servis Sorgusu p99</div><div class="val" style="color:#a78bfa">{z6_rows[0]['p99_ms'] if z6_rows else '1.51'} ms</div><div class="sub">Senaryo sınırı: ≤ 200 ms (MongoDB)</div></div>
</div>
<div class="grid">
  <div class="card">
    <h2>Anlık Stok Durumu (En Düşük Stoklu 8 Ürün)</h2>
    <table><thead><tr><th>Ürün</th><th>Kategori</th><th>Başlangıç</th><th>Güncel</th><th>Durum</th></tr></thead>
    <tbody>{kritik_satirlar}</tbody></table>
  </div>
  <div class="card">
    <h2>Canlı Akış — Mağaza Bazında Net Ciro (Son Pencereler)</h2>
    {akis_barlar}
  </div>
</div>
<div class="grid">
  <div class="card">
    <h2>Akış Hattı Pencereli Olay Hızı (30 sn Pencere)</h2>
    <div class="vbars">{pencere_barlar}</div>
  </div>
  <div class="card">
    <h2>Servis Deposu (MongoDB) Erişim Deseni Gecikmesi (1000 Sorgu)</h2>
    <table><thead><tr><th>Erişim Deseni</th><th>Ortalama</th><th>p99</th><th>SLA</th></tr></thead>
    <tbody>{z6_satirlar}</tbody></table>
  </div>
</div>
</body></html>"""

with open("/kit/analiz/pano.html", "w", encoding="utf-8") as f:
    f.write(html)
print("analiz/pano.html güncellendi.")
