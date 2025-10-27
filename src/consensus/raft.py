# --- src/consensus/raft.py ---
import asyncio
import random
import aiohttp
from enum import Enum
import time

# Impor konfigurasi
try:
    from src.utils import config
except ImportError:
    import sys, os
    sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
    from utils import config

class NodeState(Enum):
    FOLLOWER = 1
    CANDIDATE = 2
    LEADER = 3

class RaftNode:
    """Implementasi inti dari state machine Raft."""
    
    def __init__(self, node_id: str, port: int):
        self.node_id = node_id
        self.port = port
        self.self_url = f"http://{self.node_id}:{self.port}"
        self.state = NodeState.FOLLOWER
        
        # Persistent state
        self.current_term = 0
        self.voted_for = None
        self.log = [] # Format: {'term': term, 'command': command_dict}

        # Volatile state
        self.commit_index = 0
        self.last_applied = 0
        self.last_heartbeat = time.time()
        self.election_timeout = self._get_new_election_timeout()
        self.current_leader_url = None # BARU: Untuk melacak leader

        # Volatile state (Leader only)
        self.next_index = {}
        self.match_index = {}
        
        self.other_node_urls = []
        for node_url in config.RAFT_NODES:
            if self.node_id not in node_url:
                self.other_node_urls.append(node_url)
        
        print(f"[{self.node_id}] RaftNode diinisialisasi. State: {self.state}")
        print(f"[{self.node_id}] Mayoritas: {config.RAFT_MAJORITY}")
        print(f"[{self.node_id}] Node lain: {self.other_node_urls}")

    def _get_new_election_timeout(self) -> float:
        return random.uniform(1.5, 3.0)

    def _reset_election_timer(self):
        self.last_heartbeat = time.time()
        self.election_timeout = self._get_new_election_timeout()

    async def run_timer(self):
        """Main loop untuk node Raft. Berjalan di background."""
        while True:
            await asyncio.sleep(0.1) # Cek setiap 100ms
            
            if self.state == NodeState.LEADER:
                if (time.time() - self.last_heartbeat) > 0.5: # Kirim heartbeat setiap 0.5 detik
                    await self.send_heartbeats()
                    self.last_heartbeat = time.time()
                
            elif (time.time() - self.last_heartbeat) > self.election_timeout:
                print(f"[{self.node_id}] Timeout! (State: {self.state})")
                await self.start_election()

    async def start_election(self):
        """Memulai proses pemilihan leader baru."""
        self.state = NodeState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.votes_received = 1 # Vote untuk diri sendiri
        self._reset_election_timer()
        self.current_leader_url = None # BARU: Tidak ada leader selama pemilihan

        print(f"[{self.node_id}] Memulai Pemilihan. Term: {self.current_term}.")

        tasks = []
        for node_url in self.other_node_urls:
            tasks.append(self.send_vote_request(node_url))
        
        await asyncio.gather(*tasks)

    async def send_vote_request(self, node_url: str):
        """Mengirim RPC RequestVote ke satu node."""
        payload = {
            'term': self.current_term,
            'candidate_id': self.self_url
        }
        
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=1.0)) as session:
                async with session.post(f"{node_url}/rpc/request_vote", json=payload) as response:
                    if response.status == 200:
                        data = await response.json()
                        if data.get('vote_granted') and data.get('term') == self.current_term:
                            self.votes_received += 1
                            print(f"[{self.node_id}] Mendapat vote dari {node_url}. Total: {self.votes_received}")
                            
                            if self.state == NodeState.CANDIDATE and self.votes_received >= config.RAFT_MAJORITY:
                                await self.become_leader()
                    
                    elif response.status != 200:
                         print(f"[{self.node_id}] Gagal request vote ke {node_url}: {response.status}")

        except Exception:
            pass 

    async def send_heartbeats(self):
        """Leader mengirim AppendEntries (kosong) sebagai heartbeat."""
        tasks = []
        for node_url in self.other_node_urls:
            tasks.append(self.send_append_entries(node_url, [])) # Kirim log kosong
        await asyncio.gather(*tasks)

    async def send_append_entries(self, node_url: str, entries: list) -> bool: # DIUBAH
        """Mengirim RPC AppendEntries (untuk log atau heartbeat). Mengembalikan True jika berhasil."""
        payload = {
            'term': self.current_term,
            'leader_id': self.self_url,
            'entries': entries
        }
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=0.5)) as session:
                async with session.post(f"{node_url}/rpc/append_entries", json=payload) as response:
                    if response.status == 200:
                        data = await response.json()
                        return data.get('success', False) # Follower merespons success
                    return False # Gagal jika status != 200
        except Exception:
            return False # Gagal jika koneksi error

    async def become_leader(self):
        """Transisi state menjadi Leader."""
        if self.state != NodeState.CANDIDATE:
            return 
            
        print(f"[{self.node_id}] MENJADI LEADER UNTUK TERM {self.current_term}!")
        self.state = NodeState.LEADER
        self.current_leader_url = self.self_url # BARU: Set diri sendiri sebagai leader
        
        await self.send_heartbeats()
        self.last_heartbeat = time.time()

    async def replicate_log_entry(self, command: dict) -> bool: # FUNGSI BARU
        """
        (Hanya Leader) Mereplikasi satu log entry ke semua follower
        dan menunggu mayoritas.
        """
        if self.state != NodeState.LEADER:
            return False

        # 1. Tambahkan ke log sendiri
        log_entry = {'term': self.current_term, 'command': command}
        self.log.append(log_entry)
        
        # 2. Kirim ke semua follower
        tasks = []
        for node_url in self.other_node_urls:
            tasks.append(self.send_append_entries(node_url, [log_entry]))
        
        results = await asyncio.gather(*tasks)
        
        # 3. Hitung konfirmasi (termasuk diri sendiri)
        success_count = sum(1 for r in results if r is True) + 1
        
        if success_count >= config.RAFT_MAJORITY:
            print(f"[{self.node_id}] Log entry berhasil direplikasi ke mayoritas ({success_count})")
            # (Di implementasi penuh, di sinilah kita menaikkan commit_index)
            return True
        else:
            print(f"[{self.node_id}] Gagal mereplikasi log. Hanya ({success_count}) konfirmasi.")
            # (Leader akan mencoba lagi nanti, tapi kita anggap gagal untuk saat ini)
            return False

    # --- Penangan RPC (Dipanggil oleh server FastAPI) ---

    def handle_request_vote(self, term: int, candidate_id: str) -> dict:
        """Logika untuk membalas permintaan vote."""
        
        if term < self.current_term:
            return {'term': self.current_term, 'vote_granted': False}
        
        if term > self.current_term:
            print(f"[{self.node_id}] Menemukan term {term} > {self.current_term}. Kembali ke Follower.")
            self.state = NodeState.FOLLOWER
            self.current_term = term
            self.voted_for = None
            self.current_leader_url = None # BARU
        
        grant_vote = False
        if (self.voted_for is None or self.voted_for == candidate_id):
            grant_vote = True
            self.voted_for = candidate_id
            self._reset_election_timer() 
            print(f"[{self.node_id}] Memberi vote untuk {candidate_id} di term {term}")

        return {'term': self.current_term, 'vote_granted': grant_vote}

    def handle_append_entries(self, term: int, leader_id: str, entries: list) -> dict:
        """Logika untuk membalas AppendEntries (termasuk heartbeats)."""

        if term < self.current_term:
            return {'term': self.current_term, 'success': False}
        
        self._reset_election_timer()
        self.current_leader_url = leader_id # BARU: Simpan siapa leader
        
        if self.state == NodeState.CANDIDATE:
            print(f"[{self.node_id}] Menerima heartbeat dari {leader_id}. Kembali ke Follower.")
            self.state = NodeState.FOLLOWER
        
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            
        # BARU: Tambahkan log entry baru (jika ada)
        if entries:
            print(f"[{self.node_id}] Menerima {len(entries)} log entries dari {leader_id}")
            self.log.extend(entries) # (Simplifikasi: kita tidak cek konsistensi index)
        
        return {'term': self.current_term, 'success': True}