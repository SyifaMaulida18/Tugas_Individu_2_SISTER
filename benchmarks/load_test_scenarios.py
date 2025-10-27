# --- benchmarks/load_test_scenarios.py ---
import random
import string
import time # Tambahkan import time
from locust import HttpUser, task, between, User, run_single_user, SequentialTaskSet
from uhashring import HashRing


# --- Konfigurasi Consistent Hashing ---
# Klien (Locust) HARUS tahu alamat semua node.
# Alamat ini adalah alamat di HOST (localhost)
# karena Locust akan berjalan di PC Anda, bukan di dalam Docker.
NODES = {
    "node1": "http://localhost:8000",
    "node2": "http://localhost:8001",
    "node3": "http://localhost:8002",
}

# Buat Hash Ring.
# 'uhashring' akan menangani distribusi key ke node.
# Jika satu node mati, 'uhashring' akan otomatis me-remap key ke node lain.
RING = HashRing(nodes=list(NODES.keys()))


# Fungsi utilitas untuk membuat string acak
def random_string(length=10):
    return ''.join(random.choice(string.ascii_letters) for _ in range(length))


class DistributedQueueUser(HttpUser):
    wait_time = between(0.1, 0.5)

    # Pilih salah satu node secara acak untuk consumer (dequeue)
    def on_start(self):
        self.node_id = random.choice(list(NODES.keys()))
        self.host = NODES[self.node_id]
        print(f"User baru dibuat. Akan menargetkan {self.host} untuk dequeue.")

    @task(10)
    def enqueue_message(self):
        """
        Mensimulasikan PRODUCER.
        1. Buat message key acak.
        2. Gunakan consistent hashing (RING) untuk menentukan node mana yang harus di-hit.
        3. Kirim request POST ke node tersebut.
        """
        message_key = f"key-{random_string(8)}"
        message_data = f"data_untuk_{message_key}"

        # Tentukan node target berdasarkan hashing
        target_node_id = RING.get_node(message_key)
        target_host = NODES[target_node_id]

        # Kirim request ke node yang sesuai
        with self.client.post(
            f"{target_host}/enqueue",
            json={"message": message_data},
            name="/enqueue (hashed)",
            catch_response=True,
        ) as response:
            if response.status_code != 200:
                response.failure(f"Gagal enqueue ke {target_host} ({response.status_code})")
            else:
                response.success()

    @task(5)
    def dequeue_and_ack(self):
        """
        Mensimulasikan CONSUMER.
        Consumer hanya mengambil pesan dari satu node (self.host).
        """
        message_data = None

        # Dequeue
        with self.client.get(
            f"{self.host}/dequeue",
            name="/dequeue",
            catch_response=True,
        ) as response:
            if response.status_code == 200:
                try:
                    data = response.json()
                    if data.get("status") == "dequeued":
                        message_data = data.get("message")
                except Exception:
                    response.failure("Response JSON tidak valid")
            else:
                response.failure(f"Gagal dequeue dari {self.host}")

        # Jika ada message, kirim ACK
        if message_data:
            ack_response = self.client.post(
                f"{self.host}/ack",
                json={"message": message_data},
                name="/ack",
            )
            if ack_response.status_code != 200:
                print(f"Gagal ACK ke {self.host}")

# --- KELAS BARU UNTUK MENGUJI LOCK MANAGER ---

# Alamat node lock manager (dari sisi host/Locust)
LOCK_NODES = [
    "http://localhost:9000",
    "http://localhost:9001",
    "http://localhost:9002",
]

# Kita gunakan TaskSet sekuensial untuk simulasi yang realistis:
# 1. Acquire Lock -> 2. Tahan Lock -> 3. Release Lock

class LockTaskSequence(SequentialTaskSet):
    
    def on_start(self):
        """Dipanggil saat user memulai sequence ini."""
        self.client_id = f"client-{random_string(6)}"
        self.lock_name = "test-lock-1" # Kita semua akan memperebutkan lock yang sama

    @task
    def acquire_lock(self):
        """Coba dapatkan lock."""
        print(f"[{self.client_id}] Mencoba acquire '{self.lock_name}'...")
        with self.client.post(
            "/lock/acquire",
            json={
                "lock_name": self.lock_name,
                "client_id": self.client_id,
                "timeout_sec": 10
            },
            catch_response=True, # Tangkap response agar kita bisa cek
            name="/lock/acquire"
        ) as response:
            if response.status_code == 200:
                print(f"[{self.client_id}] BERHASIL acquire '{self.lock_name}'")
                response.success()
                self.acquired_lock = True
            
            elif response.status_code == 409: # 409 Conflict
                # Ini adalah "gagal" yang diharapkan, lock dipegang orang lain
                print(f"[{self.client_id}] GAGAL acquire (sudah dipegang)")
                response.success() # Kita anggap success karena server merespons dgn benar
                self.acquired_lock = False
                
            elif response.status_code == 307: # 307 Redirect
                # Follower mengarahkan kita. Locust akan otomatis follow redirect.
                print(f"[{self.client_id}] Di-redirect ke Leader...")
                # Biarkan Locust menangani redirect, jangan tandai success/failure
                pass
                
            else:
                print(f"[{self.client_id}] Error: {response.status_code} - {response.text}")
                response.failure(f"Status code: {response.status_code}")
                self.acquired_lock = False

    @task
    def hold_lock(self):
        """Simulasi 'pekerjaan' saat memegang lock."""
        if not getattr(self, "acquired_lock", False):
            # Jika kita tidak dapat lock, lewati task ini
            return
            
        print(f"[{self.client_id}] ... Memegang lock ...")
        time.sleep(random.uniform(0.5, 1.5)) # Tahan lock selama 0.5 - 1.5 detik

    @task
    def release_lock(self):
        """Lepaskan lock jika kita memegangnya."""
        if not getattr(self, "acquired_lock", False):
            # Jika kita tidak dapat lock, lewati task ini
            # dan loop kembali (interrupt sequence)
            self.interrupt() 
            return
            
        print(f"[{self.client_id}] Melepas lock '{self.lock_name}'...")
        self.client.post(
            "/lock/release",
            json={
                "lock_name": self.lock_name,
                "client_id": self.client_id,
                "timeout_sec": 10
            },
            name="/lock/release"
        )
        self.acquired_lock = False
        self.interrupt() # Selesai, ulangi sequence dari awal

class LockUser(HttpUser):
    """User yang akan menguji Lock Manager."""
    tasks = [LockTaskSequence]
    wait_time = between(0.5, 1.0)
    
    def on_start(self):
        """Pilih node lock secara acak untuk di-hit."""
        self.host = random.choice(LOCK_NODES)
        print(f"LockUser baru. Menargetkan {self.host}")
