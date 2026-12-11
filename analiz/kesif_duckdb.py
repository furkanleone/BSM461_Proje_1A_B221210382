# -*- coding: utf-8 -*-
"""S3'teki 14 günlük ham satış verisini DuckDB üzerinden keşfeden analiz betiği."""
import duckdb

con = duckdb.connect()
con.execute("LOAD httpfs;")
con.execute("""
    SET s3_endpoint='s3:8333';
    SET s3_use_ssl=false;
    SET s3_url_style='path';
    SET s3_access_key_id='bsm461';
    SET s3_secret_access_key='bsm461-gizli';
    SET s3_region='us-east-1';
""")

RAW = "s3://ham/satis/tarih=*/*.jsonl"

print("=== 1. Turkiye Saatine (UTC+3) Gore Olay ve Ciro Dagilimi ===")
print(con.sql(f"""
    SELECT ((extract('hour' FROM CAST(olay_zamani AS TIMESTAMP)) + 3) % 24)::INT AS tr_saat,
           count(*) AS olay_sayisi,
           round(sum(CASE WHEN tur='satis' THEN adet * birim_fiyat ELSE 0 END), 2) AS satis_cirosu
    FROM read_json_auto('{RAW}')
    WHERE olay_zamani IS NOT NULL AND adet IS NOT NULL AND birim_fiyat IS NOT NULL AND tur IS NOT NULL
    GROUP BY 1 ORDER BY 1
""").df().to_string(index=False))

print("\n=== 2. Gunlere Gore Olay, Net Ciro ve Iade Orani ===")
print(con.sql(f"""
    SELECT strftime(CAST(olay_zamani AS TIMESTAMP), '%Y-%m-%d (%a)') AS gun,
           count(*) AS toplam_olay,
           sum(CASE WHEN tur='satis' THEN adet ELSE 0 END) AS satilan_adet,
           sum(CASE WHEN tur='iade' THEN adet ELSE 0 END) AS iade_adet,
           round(sum(CASE WHEN tur='satis' THEN adet * birim_fiyat WHEN tur='iade' THEN -adet * birim_fiyat ELSE 0 END), 2) AS net_ciro
    FROM read_json_auto('{RAW}')
    WHERE olay_zamani IS NOT NULL AND adet IS NOT NULL AND birim_fiyat IS NOT NULL AND tur IS NOT NULL
    GROUP BY 1 ORDER BY 1
""").df().to_string(index=False))

print("\n=== 3. Magaza Performansi (magazalar.csv ile Join) ===")
print(con.sql(f"""
    SELECT m.magaza_id, m.sehir, m.metrekare,
           count(*) AS olay_sayisi,
           round(sum(CASE WHEN s.tur='satis' THEN s.adet * s.birim_fiyat WHEN s.tur='iade' THEN -s.adet * s.birim_fiyat ELSE 0 END), 2) AS net_ciro,
           round(sum(CASE WHEN s.tur='satis' THEN s.adet * s.birim_fiyat WHEN s.tur='iade' THEN -s.adet * s.birim_fiyat ELSE 0 END) / m.metrekare, 2) AS ciro_per_m2
    FROM read_json_auto('{RAW}') s
    JOIN read_csv_auto('s3://ham/boyut/satis/magazalar.csv') m ON s.magaza_id = m.magaza_id
    WHERE s.olay_zamani IS NOT NULL AND s.adet IS NOT NULL AND s.birim_fiyat IS NOT NULL AND s.tur IS NOT NULL
    GROUP BY 1, 2, 3 ORDER BY net_ciro DESC
""").df().to_string(index=False))

print("\n=== 4. Kategori Performansi (urunler.csv ile Join) ===")
print(con.sql(f"""
    SELECT u.kategori,
           count(DISTINCT u.urun_id) AS urun_cesidi,
           sum(CASE WHEN s.tur='satis' THEN s.adet ELSE 0 END) AS satis_adet,
           sum(CASE WHEN s.tur='iade' THEN s.adet ELSE 0 END) AS iade_adet,
           round(100.0 * sum(CASE WHEN s.tur='iade' THEN s.adet ELSE 0 END) / NULLIF(sum(CASE WHEN s.tur='satis' THEN s.adet ELSE 0 END), 0), 2) AS iade_orani_pct,
           round(sum(CASE WHEN s.tur='satis' THEN s.adet * s.birim_fiyat WHEN s.tur='iade' THEN -s.adet * s.birim_fiyat ELSE 0 END), 2) AS net_ciro,
           round(sum(CASE WHEN s.tur='satis' THEN s.adet * (s.birim_fiyat - u.birim_maliyet) WHEN s.tur='iade' THEN -s.adet * (s.birim_fiyat - u.birim_maliyet) ELSE 0 END), 2) AS brut_kar
    FROM read_json_auto('{RAW}') s
    JOIN read_csv_auto('s3://ham/boyut/satis/urunler.csv') u ON s.urun_id = u.urun_id
    WHERE s.olay_zamani IS NOT NULL AND s.adet IS NOT NULL AND s.birim_fiyat IS NOT NULL AND s.tur IS NOT NULL
    GROUP BY 1 ORDER BY net_ciro DESC
""").df().to_string(index=False))
