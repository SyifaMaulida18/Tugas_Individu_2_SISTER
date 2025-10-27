# 🧩 Distributed System Demo (Queue, Lock, Cache)

Proyek ini merupakan demonstrasi sistem terdistribusi berbasis *FastAPI* yang mencakup tiga komponen utama:
- *Distributed Queue System*
- *Distributed Lock Manager (Raft Consensus)*
- *Distributed Cache Coherence*

Seluruh layanan dijalankan sebagai container menggunakan *Docker Compose*.

---

## 🚀 Cara Menjalankan

### Prasyarat
- Docker & Docker Compose sudah terinstal.

### Langkah Menjalankan
bash
git clone https://github.com/<username>/<repo-name>.git
cd <repo-name>
docker-compose up --build


Setelah semua container aktif, akses dokumentasi API:
- Swagger UI: http://localhost:<port>/docs
- Redoc: http://localhost:<port>/redoc

---

## ⚙ Pengujian Manual

### 📨 Distributed Queue
powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/enqueue" -Body '{"message":"halo node 1"}' -ContentType "application/json"
Invoke-RestMethod -Method Post -Uri "http://localhost:8001/enqueue" -Body '{"message":"tes node 2"}' -ContentType "application/json"
Invoke-RestMethod -Method Get -Uri "http://localhost:8000/dequeue"
Invoke-RestMethod -Method Get -Uri "http://localhost:8000/dequeue"


### 💾 Distributed Cache (MESI)
powershell
docker-compose exec redis redis-cli SET "db:main_memory:user:123" '{"name": "Data Awal", "value": 0}'
$body1 = '{"key": "user:123", "data": {"name": "Data Diubah Node 1", "value": 99}}'
Invoke-RestMethod -Method Post -Uri "http://localhost:7000/cache/write" -Body $body1 -ContentType "application/json"
Invoke-RestMethod -Method Get -Uri "http://localhost:7001/cache/read?key=user:123"
Invoke-RestMethod -Method Get -Uri "http://localhost:7002/cache/read?key=user:123"
Invoke-RestMethod -Method Get -Uri "http://localhost:7001/cache/read?key=user:123"


### 🔐 Distributed Lock Manager
powershell
Invoke-RestMethod -Method Get -Uri "http://localhost:9000/"
Invoke-RestMethod -Method Post -Uri "http://localhost:9000/lock/acquire" -Body '{"lock_name":"demo","client_id":"c1","timeout_sec":5}' -ContentType "application/json"
Invoke-RestMethod -Method Post -Uri "http://localhost:9000/lock/release" -Body '{"lock_name":"demo","client_id":"c1"}' -ContentType "application/json"


---

## 🧪 Pengujian Beban (Locust)
bash
pip install locust uhashring
locust -f benchmarks/load_test_scenarios.py

Buka UI: [http://localhost:8089](http://localhost:8089)

---

## 🔧 Troubleshooting
- *Lihat log layanan tertentu:*  
  docker-compose logs -f <service_name>
- *Reset sistem sepenuhnya:*  
  docker-compose down -v && docker-compose up --build
- *Periksa container aktif:*  
  docker ps

---
Youtube : https://youtu.be/vgmqTw1XaeU?si=xGMBnkYbKEyjgEVt
Laporan : https://drive.google.com/file/d/1XYg33julRBvQu2xEB8--nIuwFIOexhY6/view?usp=sharing

MIT License © 2025 — Pengembangan: *Syifa Maulida*
