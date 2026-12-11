# -*- coding: utf-8 -*-
"""Z10 İki Grafik + Z2/Z3/Z8 Ölçüm Grafikleri — Gerçek toplu ve akış çıktılarından."""
import os
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick

plt.rcParams["font.sans-serif"] = ["DejaVu Sans", "Segoe UI", "Arial"]
plt.rcParams["axes.edgecolor"] = "#cbd5e1"
plt.rcParams["axes.linewidth"] = 0.8

os.makedirs("analiz", exist_ok=True)

# ── Grafik 1 (Z10 — Toplu Soru 1): Kategori Net Ciro, Brüt Kâr ve İade Oranı ─
kat = pd.read_csv("analiz/cikti/kategori_ozet.csv")
urun = pd.read_csv("analiz/cikti/urun_ozet.csv")

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2), dpi=200)
fig.patch.set_facecolor("white")

y = range(len(kat))
kat_s = kat.sort_values("net_ciro", ascending=True)
ax1.barh([i - 0.18 for i in y], kat_s["net_ciro"] / 1e9, height=0.35, color="#1d4ed8", label="Net Ciro (Milyar TL)")
ax1.barh([i + 0.18 for i in y], kat_s["brut_kar"] / 1e9, height=0.35, color="#10b981", label="Brüt Kâr (Milyar TL)")
ax1.set_yticks(list(y))
ax1.set_yticklabels(kat_s["kategori"], fontsize=10)
ax1.set_xlabel("Tutar (Milyar TL)", fontsize=10)
ax1.set_title("Kategori Bazında Net Ciro ve Brüt Kâr (14 Günlük Toplu Veri)", fontsize=11, fontweight="bold")
ax1.grid(axis="x", linestyle="--", alpha=0.4)
ax1.legend(loc="lower right", fontsize=9)
for i, (_, r) in enumerate(kat_s.iterrows()):
    ax1.text(r["net_ciro"] / 1e9 + 0.03, i - 0.18, f"{r['net_ciro']/1e9:.2f} Mrd · İade %{r['iade_orani_pct']}", va="center", fontsize=8.5, color="#1e293b")
ax1.set_xlim(0, kat_s["net_ciro"].max() / 1e9 * 1.38)

top_u = urun.head(10).sort_values("net_ciro", ascending=True)
colors = ["#2563eb" if i < 9 else "#dc2626" for i in range(len(top_u))]
ax2.barh([f"Ürün #{int(u)} ({k})" for u, k in zip(top_u["urun_id"], top_u["kategori"])],
         top_u["net_ciro"] / 1e6, color=colors)
ax2.set_xlabel("Net Ciro (Milyon TL)", fontsize=10)
ax2.set_title("En Yüksek Cirolu İlk 10 Ürün (Zipf Çarpıklığı)", fontsize=11, fontweight="bold")
ax2.grid(axis="x", linestyle="--", alpha=0.4)
for i, (_, r) in enumerate(top_u.iterrows()):
    ax2.text(r["net_ciro"] / 1e6 + 5, i, f"{r['net_ciro']/1e6:.1f}M TL", va="center", fontsize=8.5)
ax2.set_xlim(0, top_u["net_ciro"].max() / 1e6 * 1.25)

plt.tight_layout()
plt.savefig("analiz/grafik1_kategori_urun.png", bbox_inches="tight")
plt.close()

# ── Grafik 2 (Z10 — Toplu Soru 2): Saatlik Yoğunluk, Gün Deseni ve Mağaza m² Verimliliği ─
saat = pd.read_csv("analiz/cikti/saat_ozet.csv")
gun = pd.read_csv("analiz/cikti/gun_ozet.csv")
mag = pd.read_csv("analiz/cikti/magaza_ozet.csv")

fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(16, 4.8), dpi=200)
fig.patch.set_facecolor("white")

ax1.plot(saat["tr_saat"], saat["olay_sayisi"] / 1000, marker="o", linewidth=2.2, color="#0284c7")
ax1.fill_between(saat["tr_saat"], saat["olay_sayisi"] / 1000, alpha=0.12, color="#0284c7")
peak = saat.loc[saat["olay_sayisi"].idxmax()]
ax1.annotate(f"Tepe: {int(peak['tr_saat']):02d}:00\n({int(peak['olay_sayisi']):,} olay)",
             xy=(peak["tr_saat"], peak["olay_sayisi"] / 1000),
             xytext=(peak["tr_saat"] - 5.5, peak["olay_sayisi"] / 1000 * 0.95),
             arrowprops=dict(arrowstyle="->", color="#dc2626"), fontsize=8.5, fontweight="bold", color="#dc2626")
ax1.set_xticks(range(9, 23))
ax1.set_xlabel("Türkiye Saati (UTC+3)", fontsize=9.5)
ax1.set_ylabel("Olay Sayısı (Bin)", fontsize=9.5)
ax1.set_title("Saatlik Satış/Stok Yoğunluğu", fontsize=10.5, fontweight="bold")
ax1.grid(True, linestyle="--", alpha=0.4)

gun["dt"] = pd.to_datetime(gun["tarih"])
gun["etiket"] = gun["dt"].dt.strftime("%d.%m (%a)")
bar_cols = ["#dc2626" if d in (4, 5) else "#3b82f6" for d in gun["dt"].dt.weekday]
ax2.bar(range(len(gun)), gun["net_ciro"] / 1e6, color=bar_cols)
ax2.set_xticks(range(len(gun)))
ax2.set_xticklabels(gun["etiket"], fontsize=7.5, rotation=45, ha="right")
ax2.set_ylabel("Net Ciro (Milyon TL)", fontsize=9.5)
ax2.set_title("Günlük Net Ciro (Cuma–Cmt Zirvesi)", fontsize=10.5, fontweight="bold")
ax2.grid(axis="y", linestyle="--", alpha=0.4)

mag_top = mag.head(10).sort_values("ciro_per_m2", ascending=True)
m_cols = ["#10b981" if mid == 13 else "#64748b" for mid in mag_top["magaza_id"]]
ax3.barh([f"M#{int(m)} ({s}, {int(m2)}m²)" for m, s, m2 in zip(mag_top["magaza_id"], mag_top["sehir"], mag_top["metrekare"])],
         mag_top["ciro_per_m2"] / 1000, color=m_cols)
ax3.set_xlabel("Net Ciro / m² (Bin TL)", fontsize=9.5)
ax3.set_title("m² Verimliliği İlk 10 Mağaza", fontsize=10.5, fontweight="bold")
ax3.grid(axis="x", linestyle="--", alpha=0.4)
for i, (_, r) in enumerate(mag_top.iterrows()):
    ax3.text(r["ciro_per_m2"] / 1000 + 8, i, f"{r['ciro_per_m2']/1000:.0f}K", va="center", fontsize=8)
ax3.set_xlim(0, mag_top["ciro_per_m2"].max() / 1000 * 1.18)

plt.tight_layout()
plt.savefig("analiz/grafik2_zaman_ve_magaza.png", bbox_inches="tight")
plt.close()

# ── Grafik 3: Z2 (Biçim), Z3 (Bölümleme Çarpıklığı) ve Z8 (Watermark Ödünleşimi) ─
fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(15.5, 4.4), dpi=200)
fig.patch.set_facecolor("white")

# Z2: Boyut (MB) ve Sorgu Süresi (s)
biçimler = ["JSON\n(Açık Şema)", "Parquet\nSnappy", "Parquet\nZstd", "Parquet\nGzip"]
boyut_mb = [441.23, 81.63, 54.39, 56.59]
sure_s = [9.638, 1.717, 1.814, 1.095]
x = range(len(biçimler))
ax1_t = ax1.twinx()
b1 = ax1.bar([i - 0.18 for i in x], boyut_mb, width=0.35, color="#3b82f6", label="Boyut (MiB)")
b2 = ax1_t.bar([i + 0.18 for i in x], sure_s, width=0.35, color="#f97316", label="Sorgu Süresi (s)")
ax1.set_xticks(list(x))
ax1.set_xticklabels(biçimler, fontsize=8.5)
ax1.set_ylabel("Boyut (MiB)", color="#1d4ed8", fontsize=9)
ax1_t.set_ylabel("Sorgu Süresi (sn)", color="#c2410c", fontsize=9)
ax1.set_title("Z2: Biçim & Kodek (Boyut vs Hız)", fontsize=10.5, fontweight="bold")
ax1.grid(axis="y", linestyle="--", alpha=0.35)
ax1.legend([b1, b2], ["Boyut (MiB)", "Sorgu Süresi (sn)"], loc="upper right", fontsize=8)

# Z3: 8-Bölüm Çarpıklık (En dolu / ortalama)
anahtarlar = ["magaza_id\n(20 anahtar)", "urun_id\n(Zipf #1 %17.3)", "urun+magaza\n(Bileşik)", "urun_id+tuz\n(10 Tuz)"]
oranlar = [2.28, 1.93, 1.12, 1.09]
renk = ["#dc2626", "#f59e0b", "#10b981", "#059669"]
ax2.bar(range(4), oranlar, color=renk, width=0.55)
ax2.axhline(1.0, color="#334155", linestyle="--", linewidth=1, label="İdeal (1.00x)")
for i, v in enumerate(oranlar):
    ax2.text(i, v + 0.05, f"{v:.2f}x", ha="center", fontsize=9, fontweight="bold")
ax2.set_xticks(range(4))
ax2.set_xticklabels(anahtarlar, fontsize=8)
ax2.set_ylim(0, 2.65)
ax2.set_ylabel("En Dolu Bölüm / Ortalama", fontsize=9)
ax2.set_title("Z3: 8 Bölüme Dağılım Dengesi", fontsize=10.5, fontweight="bold")
ax2.legend(fontsize=8)

# Z8: Watermark Kayıp Oranı (%)
wm_df = pd.read_csv("kanit/z8_watermark_olcum.csv")
wms = ["30 seconds", "2 minutes", "10 minutes"]
k01 = [wm_df[(wm_df["senaryo"] == "kart_0.01") & (wm_df["watermark"] == w)]["kayip_pct"].values[0] for w in wms]
k30 = [wm_df[(wm_df["senaryo"] == "deney_0.30") & (wm_df["watermark"] == w)]["kayip_pct"].values[0] for w in wms]
ax3.plot(["30 sn", "2 dk", "10 dk"], k01, marker="o", linewidth=2.2, color="#2563eb", label="%1 Geç Veri (Kart)")
ax3.plot(["30 sn", "2 dk", "10 dk"], k30, marker="s", linewidth=2.2, color="#dc2626", label="%30 Geç Veri (Deney)")
ax3.axhline(0.1, color="#16a34a", linestyle="--", linewidth=1.1, label="Kayıp Sınırı (%0.1)")
for i, v in enumerate(k01):
    ax3.text(i, v + (0.6 if i < 2 else -1.0), f"%{v:.2f}", ha="center", fontsize=8, color="#1d4ed8")
for i, v in enumerate(k30):
    ax3.text(i, v + 0.8, f"%{v:.2f}", ha="center", fontsize=8, color="#b91c1c")
ax3.set_ylim(-1.2, 24)
ax3.set_ylabel("Atılan Olay Oranı (%)", fontsize=9)
ax3.set_title("Z8: Watermark Süresi vs Olay Kaybı", fontsize=10.5, fontweight="bold")
ax3.grid(True, linestyle="--", alpha=0.35)
ax3.legend(fontsize=8, loc="upper right")

plt.tight_layout()
plt.savefig("analiz/grafik3_muhendislik_olcumleri.png", bbox_inches="tight")
plt.close()

print("Grafik 1, 2 ve 3 kaydedildi.")
