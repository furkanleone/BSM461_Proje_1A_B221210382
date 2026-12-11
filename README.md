# BSM 461 Dönem Projesi — Gerçek Zamanlı Satış ve Stok Takibi (Şablon 2)

- **Grup Kodu:** `B221210382`
- **Şube:** `1. Öğretim 1A`
- **Üyeler:** Emir Furkan Aslan (`B221210382`), Gizem Molla (`B231210094`), Muhammed Emin Deniz (`B231210057`)
- **Seçilen Şablon:** Şablon 2 — Gerçek Zamanlı Satış ve Stok Takibi

---

## 1. Başlangıç Kitinden Yapılan Değişiklikler

- **`docker-compose.yml`:** `s3` (SeaweedFS) servisinin `healthcheck` komutunda `http://localhost:9333/cluster/status` adresi, container içindeki `/etc/hosts` dosyasında `localhost`'un önce IPv6 (`::1`) adresine çözümlenmesi nedeniyle başarısız oluyordu. SeaweedFS yalnızca IPv4 dinlediği için adres `http://127.0.0.1:9333/cluster/status` olarak güncellendi.
- **`is/toplu_is.py`:** Açık şemalı JSON okuma, kirli kayıt karantinası (`s3a://islenmis/satis_karantina/`), `siparis_id` ile tekilleştirme, Zstd + günlük tek dosya (`coalesce(1)`) Parquet/Delta yazımı, `urunler.csv` ve `magazalar.csv` boyut tablolarıyla Broadcast Join, iki toplu sorunun hesaplanması, `explain(mode="formatted")` çıktılarının `kanit/explain-*.txt` dosyalarına yazılması ve `--kiyas` ile 3 tekrarlı SortMergeJoin vs BroadcastJoin ölçümü eklendi.
- **`is/akis_iskelet.py`:** Şablon 2 senaryo kartına (`uyari_suresi_s=5`, `gec_orani=0.01`, `gec_en_fazla_dk=10`, `kayip_siniri=0.001`) göre kirli kayıt filtresi, `(siparis_id, olay_zamani)` bazlı tekilleştirme, yapılandırılabilir `--watermark`, `--pencere`, `--tetik` ve `konsol` / `s3` / `delta` çıktı kipleri eklendi.
- **Yeni Analiz ve Servis Betikleri:**
  - `araclar/servis_yukle.py`: S3 başlangıç stoğu, toplu özetler ve akış çıktılarından MongoDB (`satis_db`) koleksiyonlarını oluşturur; 1.000 tekrarlı erişim deseni p50/p95/p99 gecikmelerini ölçer.
  - `analiz/kesif_duckdb.py`, `analiz/grafikler.py`, `analiz/pano.py`: DuckDB keşif analizi, Z10 grafikleri (`analiz/grafik*.png`) ve MongoDB beslemeli Z9 canlı pano (`analiz/pano.html`, `kanit/pano.png`).
  - Deney betikleri (`is/z2_z4_olcum.py`, `is/z7_delta_deney.py`, `is/z7_atomik_kesme.py`, `is/z8_watermark_deney.py`, `is/z8_restart_deney.py`, `is/z11_kirilma_testleri.py`): Tüm zorunlu bileşen ölçümlerini tekrarlanabilir biçimde üretir.

---

## 2. Sıfırdan Kurulum ve Çalıştırma (Adım Adım)

> Tüm komutlar proje kök klasöründe (`docker-compose.yml` ile aynı dizinde) çalıştırılır.

### Adım 1 — Altyapıyı Başlatma ve Doğrulama

```powershell
# Çekirdek servisler (Kafka, S3, Spark, Araçlar) + Servis Deposu (MongoDB)
docker compose --profile servis up -d

# Doğrulama (Windows PowerShell)
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```

*(Linux/macOS veya Git Bash'te `./dogrula.sh --tam` komutu da aynı denetimi yapar.)*

### Adım 2 — Senaryo Kartı ve Toplu Veri Üretimi (3 Milyon Olay, 14 Gün)

```powershell
docker compose exec araclar python araclar/senaryo.py --grup B221210382 --sablon satis
docker compose exec araclar python araclar/uretici.py --grup B221210382 --sablon satis --toplu 3000000 --gun 14
```

### Adım 3 — Toplu Hattı Çalıştırma (Z2, Z4, Z5, Z7)

```powershell
# Ana toplu iş (temizleme, Parquet/Delta yazım, boyut join, explain çıktısı ve Z5 benchmark)
docker compose exec spark spark-submit is/toplu_is.py --sablon satis --kiyas

# İsteğe bağlı doğrulama deneyleri
docker compose exec spark spark-submit is/z2_z4_olcum.py
docker compose exec spark spark-submit is/z7_delta_deney.py
docker compose exec spark spark-submit is/z7_atomik_kesme.py
```

### Adım 4 — Kafka Konusu ve Akış Hattını Çalıştırma (Z8)

```powershell
# 8 bölümlü Kafka konusunu oluşturma
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 8 --replication-factor 1

# Terminal 1: Akış veri üreticisi (ör. saniyede 50 olay)
docker compose exec araclar python araclar/uretici.py --grup B221210382 --sablon satis --hiz 50

# Terminal 2: Spark Structured Streaming (konsol update veya s3/delta append)
docker compose exec spark spark-submit is/akis_iskelet.py --sablon satis --cikti s3 --watermark "10 minutes" --tetik "5 seconds"
```

### Adım 5 — Servis Deposu (MongoDB), Grafikler ve Pano (Z6, Z9, Z10)

```powershell
docker compose exec araclar python araclar/servis_yukle.py
docker compose exec araclar python analiz/pano.py
python analiz/grafikler.py
```

---

## 3. Depo Düzeni

```text
.
├── README.md                 # Sıfırdan kurulum ve çalıştırma rehberi
├── docker-compose.yml        # Kit Docker Compose tanımı (S3 healthcheck 127.0.0.1 düzeltmeli)
├── spark-defaults.conf       # Spark S3A / Delta Lake / Kafka ayarları
├── araclar/                  # Üretici, senaryo kartı, doğrulama ve MongoDB yükleyici
├── is/                       # Spark toplu, akış ve deney işleri
├── analiz/                   # DuckDB analizi, Python grafik betikleri ve HTML pano
└── kanit/                    # Ekran görüntüleri, explain() çıktıları, senaryo ve olcumler.csv
```
