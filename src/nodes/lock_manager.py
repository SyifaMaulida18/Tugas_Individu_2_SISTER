# --- src/nodes/lock_manager.py ---
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel
import asyncio
import redis.asyncio as redis

# Impor konfigurasi
try:
    from src.utils import config
    from src.consensus.raft import RaftNode, NodeState
except ImportError:
    import sys, os
    sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
    from utils import config
    from consensus.raft import RaftNode, NodeState

# --- Pydantic Models untuk RPC ---
class RequestVoteArgs(BaseModel):
    term: int
    candidate_id: str
    
class AppendEntriesArgs(BaseModel):
    term: int
    leader_id: str
    entries: list

# --- Pydantic Models untuk Client API ---
class LockRequest(BaseModel):
    lock_name: str
    client_id: str
    timeout_sec: int = 10 # Lease time


# Inisialisasi FastAPI App
app = FastAPI(
    title=f"Distributed Lock Manager - {config.NODE_ID}",
    version="1.0.0"
)

# Inisialisasi Redis Client
redis_client = None

# Inisialisasi Node Raft
raft_node = RaftNode(config.NODE_ID, config.API_PORT)

# --- PERBAIKAN: Mapping URL Internal (Raft) ke Publik (Locust) ---
# Ini memberi tahu server cara membuat URL redirect yang benar
INTERNAL_TO_PUBLIC_URLS = {
    "http://lock_node1:9000": "http://localhost:9000",
    "http://lock_node2:9001": "http://localhost:9001",
    "http://lock_node3:9002": "http://localhost:9002",
}

@app.on_event("startup")
async def startup():
    """Saat startup: Hubungkan ke Redis dan jalankan timer Raft."""
    global redis_client
    print(f"[{config.NODE_ID}] Startup. Menghubungkan ke Redis...")
    
    try:
        redis_client = redis.Redis(
            host=config.REDIS_HOST, port=config.REDIS_PORT, decode_responses=True
        )
        await redis_client.ping()
        print(f"[{config.NODE_ID}] Terhubung ke Redis.")
    except Exception as e:
        print(f"[{config.NODE_ID}] GAGAL terhubung ke Redis: {e}")
    
    print(f"[{config.NODE_ID}] Menjalankan timer Raft di background...")
    asyncio.create_task(raft_node.run_timer())


@app.on_event("shutdown")
async def shutdown():
    if redis_client:
        await redis_client.close()
        print(f"[{config.NODE_ID}] Koneksi Redis ditutup.")

def _check_redis_client():
    if redis_client is None:
        raise HTTPException(status_code=500, detail="Redis client tidak terhubung")

def _get_leader_redirect_or_wait(request: Request) -> Response | None:
    """
    Jika node ini bukan Leader, kembalikan response 307 Redirect.
    """
    if raft_node.state == NodeState.LEADER:
        return None # Lanjutkan proses
    
    leader_internal_url = raft_node.current_leader_url
    
    if leader_internal_url:
        # --- LOGIKA PERBAIKAN REDIRECT ---
        
        # 1. Dapatkan URL publik dari leader (misal: "http://localhost:9001")
        public_leader_url_str = INTERNAL_TO_PUBLIC_URLS.get(leader_internal_url)
        
        if not public_leader_url_str:
            # Fallback jika mapping tidak ditemukan (seharusnya tidak terjadi)
            print(f"[WARN] Tidak ditemukan mapping URL publik untuk {leader_internal_url}")
            public_leader_url_str = "http://localhost:9000" # Default

        # 2. Ambil path dari request asli (misal: "/lock/acquire")
        redirect_path = request.url.path
        
        # 3. Buat URL redirect yang lengkap dan benar
        public_redirect_url = f"{public_leader_url_str}{redirect_path}"
        
        print(f"[{config.NODE_ID}] Meredirect ke Leader di {public_redirect_url}")

        return JSONResponse(
            status_code=307, # Temporary Redirect
            content={'detail': f'Bukan leader. Silakan coba {public_leader_url_str}'},
            headers={'Location': public_redirect_url} # Gunakan URL publik
        )
    else:
        # Pemilihan sedang berlangsung
        raise HTTPException(status_code=503, detail="Service Unavailable: Leader sedang dipilih. Coba lagi.")

# --- Endpoint Status (Untuk Debug) ---
@app.get("/")
def read_root():
    return {
        "node_id": raft_node.node_id,
        "state": raft_node.state.name,
        "current_term": raft_node.current_term,
        "voted_for": raft_node.voted_for,
        "current_leader": raft_node.current_leader_url,
        "log_length": len(raft_node.log)
    }

# --- Endpoint RPC (Komunikasi Antar-Node) ---

@app.post("/rpc/request_vote")
def rpc_request_vote(args: RequestVoteArgs):
    result = raft_node.handle_request_vote(args.term, args.candidate_id)
    return result

@app.post("/rpc/append_entries")
def rpc_append_entries(args: AppendEntriesArgs):
    result = raft_node.handle_append_entries(args.term, args.leader_id, args.entries)
    return result

# --- Endpoint Client API (DIAKTIFKAN) ---

@app.post("/lock/acquire")
async def acquire_lock(lock_req: LockRequest, request: Request):
    _check_redis_client()
    
    redirect = _get_leader_redirect_or_wait(request)
    if redirect:
        return redirect

    print(f"[{config.NODE_ID}] (Leader) Menerima permintaan acquire: {lock_req.lock_name}")
    
    command = {
        'op': 'ACQUIRE',
        'lock_name': lock_req.lock_name,
        'client_id': lock_req.client_id,
        'timeout': lock_req.timeout_sec
    }
    replicated = await raft_node.replicate_log_entry(command)
    
    if not replicated:
        raise HTTPException(status_code=503, detail="Gagal mereplikasi log ke mayoritas node")

    lock_key = f"dlock:{lock_req.lock_name}"
    
    was_set = await redis_client.set(
        lock_key,
        lock_req.client_id,
        nx=True, 
        ex=lock_req.timeout_sec
    )
    
    if was_set:
        print(f"[{config.NODE_ID}] (Leader) Lock '{lock_req.lock_name}' DIBERIKAN ke {lock_req.client_id}")
        return {'status': 'acquired', 'lock': lock_req.lock_name, 'client_id': lock_req.client_id}
    else:
        current_owner = await redis_client.get(lock_key)
        print(f"[{config.NODE_ID}] (Leader) Lock '{lock_req.lock_name}' GAGAL, sudah dipegang oleh {current_owner}")
        raise HTTPException(status_code=409, detail=f"Conflict: Lock sudah dipegang oleh {current_owner}")

@app.post("/lock/release")
async def release_lock(lock_req: LockRequest, request: Request):
    _check_redis_client()
    
    redirect = _get_leader_redirect_or_wait(request)
    if redirect:
        return redirect
        
    print(f"[{config.NODE_ID}] (Leader) Menerima permintaan release: {lock_req.lock_name}")
    
    command = {
        'op': 'RELEASE',
        'lock_name': lock_req.lock_name,
        'client_id': lock_req.client_id
    }
    replicated = await raft_node.replicate_log_entry(command)
    
    if not replicated:
        raise HTTPException(status_code=503, detail="Gagal mereplikasi log ke mayoritas node")
        
    lock_key = f"dlock:{lock_req.lock_name}"
    current_owner = await redis_client.get(lock_key)
    
    if current_owner is None:
        print(f"[{config.NODE_ID}] (Leader) Lock '{lock_req.lock_name}' sudah dilepas.")
        return {'status': 'not_held', 'lock': lock_req.lock_name}
        
    if current_owner == lock_req.client_id:
        await redis_client.delete(lock_key)
        print(f"[{config.NODE_ID}] (Leader) Lock '{lock_req.lock_name}' DILEPAS oleh {lock_req.client_id}")
        return {'status': 'released', 'lock': lock_req.lock_name}
    else:
        print(f"[{config.NODE_ID}] (Leader) GAGAL release '{lock_req.lock_name}'. Pemilik: {current_owner}")
        raise HTTPException(status_code=403, detail=f"Forbidden: Anda ({lock_req.client_id}) bukan pemilik lock ({current_owner})")

# --- Main execution ---
if __name__ == "__main__":
    print(f"Memulai Lock Manager {config.NODE_ID} di port {config.API_PORT}")
    uvicorn.run(app, host="0.0.0.0", port=config.API_PORT)
