import json
import os
import time
from contextlib import contextmanager
from pathlib import Path

DATA_FILE = Path(__file__).resolve().with_name("ipc_data.json")
LOCK_FILE = Path(__file__).resolve().with_name("ipc_data.lock")
HEARTBEAT_TTL = 6.0

@contextmanager
def file_lock():
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)

    with open(LOCK_FILE, "a+b") as lock_fp:
        lock_fp.seek(0, os.SEEK_END)
        if lock_fp.tell() == 0:
            lock_fp.write(b"\0")
            lock_fp.flush()
        lock_fp.seek(0)

        if os.name == "nt":
            import msvcrt
            while True:
                try:
                    lock_fp.seek(0)
                    msvcrt.locking(lock_fp.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    time.sleep(0.05)

            try:
                yield
            finally:
                lock_fp.seek(0)
                msvcrt.locking(lock_fp.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(lock_fp.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_fp.fileno(), fcntl.LOCK_UN)


def empty_state():
    return {
        "servers": {},
        "clients": {},
        "requests": {},
    }


def read_state_unlocked():
    if not DATA_FILE.exists():
        return empty_state()

    try:
        with open(DATA_FILE, "r", encoding="utf-8") as file:
            state = json.load(file)
        if not isinstance(state, dict):
            raise ValueError("The root of the data file must be a JSON object.")
        for key in ("servers", "clients", "requests"):
            if not isinstance(state.get(key), dict):
                state[key] = {}
        return state
    except (json.JSONDecodeError, OSError, ValueError) as exc:
        raise RuntimeError(f"Не удалось прочитать общий файл {DATA_FILE}: {exc}") from exc


def write_state_unlocked(state):
    with open(DATA_FILE, "w", encoding="utf-8") as file:
        json.dump(state, file, ensure_ascii=False, indent=2)
        file.flush()
        os.fsync(file.fileno())


def update_client_heartbeat(client_id):
    with file_lock():
        state = read_state_unlocked()
        client = state["clients"].get(client_id)
        if client:
            client["heartbeat"] = time.time()
            write_state_unlocked(state)
            return True
    return False

def register_server(server_id, server_name):
    with file_lock():
        state = read_state_unlocked()
        state["servers"][server_id] = {
            "name": server_name,
            "pid": os.getpid(),
            "status": "running",
            "heartbeat": time.time()
        }
        write_state_unlocked(state) 
    return server_id

def update_server_heartbeat(server_id):
    with file_lock():
        state = read_state_unlocked()
        server = state["servers"].get(server_id)
        if not server or server.get("status") != "running":
            return False
        server["heartbeat"] = time.time()
        write_state_unlocked(state)
    return True


def get_available_servers():
    now = time.time()
    with file_lock():
        state = read_state_unlocked()
        return [
            (server_id, item.get("name", server_id))
            for server_id, item in state["servers"].items()
            if item.get("status") == "running"
            and now - item.get("heartbeat", 0) <= HEARTBEAT_TTL]


def register_client(client_id, server_id):
    now = time.time()
    with file_lock():
        state = read_state_unlocked()
        server = state["servers"].get(server_id)
        if not server or server.get("status") != "running" or now - server.get("heartbeat", 0) > HEARTBEAT_TTL:
            return False
        state["clients"][client_id] = {
            "server_id": server_id,
            "status": "connecting",
            "heartbeat": now,
            "error": None
        }
        write_state_unlocked(state)
    return True


def unregister_server(server_id):
    with file_lock():
        state = read_state_unlocked()
        state["servers"].pop(server_id, None)
        for client in state["clients"].values():
            if client.get("server_id") == server_id:
                client["status"] = "error"
                client["error"] = "The server has disconnected."

        for request in state["requests"].values():
            if (
                request.get("server_id") == server_id
                and request.get("status") not in ("ok", "error")
            ):
                request["status"] = "error"
                request["error"] = "The server has disconnected."
                request["updated"] = time.time()

        write_state_unlocked(state)
