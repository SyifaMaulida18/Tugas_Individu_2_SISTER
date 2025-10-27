# --- src/nodes/cache_node.py ---
import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import redis.asyncio as redis
import asyncio
import json
from cachetools import LRUCache

# Impor konfigurasi
try:
    from src.utils import config
except ImportError:
    import sys, os
    sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
    from utils import config

# --- Konfigurasi Cache ---
CACHE_MAX_SIZE = 128  # Max 128 item di cache LRU
CACHE_BUS_CHANNEL = "cache-bus" # Nama channel Pub/Sub
MAIN_MEMORY_PREFIX = "db:main_memory:" # Prefix untuk data di Redis

# State MESI (kita sederhanakan M, S, I)
class CacheState:
    MODIFIED = "M"
    SHARED = "S"
    INVALID = "I"

# --- Pydantic Models ---
class CacheWriteRequest(BaseModel):
    key: str
    data: dict | str | int

# --- Inisialisasi ---
app = FastAPI(
    title=f"Distributed Cache Node - {config.NODE_ID}",
    version="1.0.0"
)

# 1. "Local Cache" (LRU)
# Format: local_cache['key'] = {'data': ..., 'state': CacheState.S}
local_cache = LRUCache(maxsize=CACHE_MAX_SIZE)

# 2. "Main Memory" (Redis)
redis_client = None
# 3. "System Bus" (Redis Pub/Sub)
pubsub_client = None

# --- Background Task: Pub/Sub Listener ---

async def pubsub_listener():
    """Tugas background yang mendengarkan 'System Bus'."""
    global local_cache, redis_client
    
    # Tunggu koneksi utama dibuat
    while redis_client is None or pubsub_client is None:
        await asyncio.sleep(0.1)
    
    print(f"[{config.NODE_ID}] PubSub Listener dimulai, subscribe ke '{CACHE_BUS_CHANNEL}'")
    
    try:
        ps = pubsub_client.pubsub()
        await ps.subscribe(CACHE_BUS_CHANNEL)
        
        async for message in ps.listen():
            if message['type'] != 'message':
                continue
                
            try:
                msg_data = json.loads(message['data'])
                msg_node_id = msg_data.get('node_id')
                
                # JANGAN proses pesan yang kita kirim sendiri
                if msg_node_id == config.NODE_ID:
                    continue

                msg_type = msg_data.get('type')
                key = msg_data.get('key')
                
                if not key:
                    continue
                
                # Cek cache lokal
                entry = local_cache.get(key)
                if not entry:
                    continue # Tidak ada di cache kita, abaikan

                # --- Logika Inti Koherensi ---
                
                if msg_type == 'INVALIDATE':
                    # Node lain menulis ke key ini.
                    # Tandai cache lokal kita sebagai 'Invalid'
                    if entry['state'] != CacheState.INVALID:
                        print(f"[{config.NODE_ID}] BUS-RX: INVALIDATE('{key}'). Mengubah state ke 'I'.")
                        entry['state'] = CacheState.INVALID
                
                elif msg_type == 'READ_REQUEST':
                    # Node lain melakukan 'cache miss' dan butuh data ini.
                    # Jika kita punya data 'Modified', tulis kembali ke Main Memory.
                    if entry['state'] == CacheState.MODIFIED:
                        print(f"[{config.NODE_ID}] BUS-RX: READ_REQUEST('{key}'). Melakukan Write-Back ke Redis.")
                        # Tulis kembali ke Main Memory (Redis)
                        await redis_client.set(
                            f"{MAIN_MEMORY_PREFIX}{key}",
                            json.dumps(entry['data'])
                        )
                        # Ubah state kita menjadi 'Shared'
                        entry['state'] = CacheState.SHARED
                
            except Exception as e:
                print(f"[{config.NODE_ID}] Error memproses pesan bus: {e}")
                
    except Exception as e:
        print(f"[{config.NODE_ID}] Koneksi PubSub terputus: {e}")
        # Coba hubungkan kembali
        asyncio.create_task(pubsub_listener())

# --- Startup & Shutdown Events ---
@app.on_event("startup")
async def startup():
    """Hubungkan ke Redis dan jalankan listener Pub/Sub."""
    global redis_client, pubsub_client
    print(f"[{config.NODE_ID}] Startup. Menghubungkan ke Redis...")
    
    try:
        # Klien untuk Main Memory
        redis_client = redis.Redis(
            host=config.REDIS_HOST, port=config.REDIS_PORT, decode_responses=True
        )
        await redis_client.ping()
        
        # Klien untuk Pub/Sub (harus koneksi terpisah)
        pubsub_client = redis.Redis(
            host=config.REDIS_HOST, port=config.REDIS_PORT
        )
        await pubsub_client.ping()
        print(f"[{config.NODE_ID}] Terhubung ke Redis (Main Memory & Pub/Sub).")
        
    except Exception as e:
        print(f"[{config.NODE_ID}] GAGAL terhubung ke Redis: {e}")
        return

    # --- PENTING: Jalankan listener di background ---
    print(f"[{config.NODE_ID}] Menjalankan PubSub listener di background...")
    asyncio.create_task(pubsub_listener())


@app.on_event("shutdown")
async def shutdown():
    if redis_client:
        await redis_client.close()
    if pubsub_client:
        await pubsub_client.close()
    print(f"[{config.NODE_ID}] Koneksi Redis ditutup.")

# --- Fungsi Helper untuk Broadcast ---
async def broadcast_bus_message(msg_type: str, key: str):
    """Mengirim pesan ke semua node lain via 'System Bus'."""
    message = {
        'node_id': config.NODE_ID,
        'type': msg_type,
        'key': key
    }
    await pubsub_client.publish(CACHE_BUS_CHANNEL, json.dumps(message))


# --- Endpoint API (Untuk Klien) ---

@app.get("/cache/read")
async def cache_read(key: str):
    """Membaca data dari cache (Skenario Read)."""
    global local_cache
    
    # 1. Cek Local Cache
    entry = local_cache.get(key)
    
    # 2. Cache Hit (dan Valid)
    if entry and entry['state'] != CacheState.INVALID:
        print(f"[{config.NODE_ID}] CACHE HIT: key='{key}' (State: {entry['state']})")
        return {"source": "local_cache", "state": entry['state'], "data": entry['data']}
        
    # 3. Cache Miss (atau Invalid)
    print(f"[{config.NODE_ID}] CACHE MISS: key='{key}'. Mengambil dari Main Memory...")
    
    # 3a. Beri tahu node lain (jika mereka punya data 'M', mereka akan write-back)
    await broadcast_bus_message("READ_REQUEST", key)
    
    # 3b. Beri waktu 50ms bagi node lain untuk write-back (simulasi)
    await asyncio.sleep(0.05) 
    
    # 3c. Baca dari Main Memory (Redis)
    data_str = await redis_client.get(f"{MAIN_MEMORY_PREFIX}{key}")
    
    if data_str is None:
        raise HTTPException(status_code=404, detail=f"Key '{key}' tidak ditemukan di Main Memory")
    
    data = json.loads(data_str)
    
    # 3d. Simpan di cache lokal sebagai 'Shared'
    local_cache[key] = {'data': data, 'state': CacheState.SHARED}
    
    return {"source": "main_memory", "state": CacheState.SHARED, "data": data}


@app.post("/cache/write")
async def cache_write(req: CacheWriteRequest):
    """Menulis data ke cache (Skenario Write)."""
    global local_cache
    
    print(f"[{config.NODE_ID}] WRITE: key='{req.key}'. Mengubah state ke 'M'.")
    
    # 1. Tulis ke Local Cache sebagai 'Modified'
    local_cache[req.key] = {
        'data': req.data,
        'state': CacheState.MODIFIED
    }
    
    # 2. Broadcast 'INVALIDATE' ke semua node lain
    await broadcast_bus_message("INVALIDATE", req.key)
    
    return {"status": "written_local", "state": CacheState.MODIFIED, "key": req.key}

@app.post("/cache/writeback")
async def cache_writeback(key: str):
    """(Helper) Memaksa 'M' ditulis kembali ke Main Memory."""
    entry = local_cache.get(key)
    if not entry or entry['state'] != CacheState.MODIFIED:
        raise HTTPException(status_code=400, detail="Key tidak ada atau tidak 'Modified'")
        
    print(f"[{config.NODE_ID}] MANUAL WRITE-BACK: key='{key}'")
    
    # Tulis ke Main Memory
    await redis_client.set(
        f"{MAIN_MEMORY_PREFIX}{key}",
        json.dumps(entry['data'])
    )
    # Ubah state lokal ke 'Shared'
    entry['state'] = CacheState.SHARED
    return {"status": "written_to_main_memory", "state": CacheState.SHARED}

# --- Main execution ---
if __name__ == "__main__":
    print(f"Memulai Cache Node {config.NODE_ID} di port {config.API_PORT}")
    uvicorn.run(app, host="0.0.0.0", port=config.API_PORT)
