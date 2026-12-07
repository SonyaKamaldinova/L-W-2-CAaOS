import time
import uuid
import argparse
from file import (
    file_lock, read_state_unlocked, write_state_unlocked,
    register_server, update_server_heartbeat, unregister_server
)

POLL_INTERVAL = 0.1
HEARTBEAT_INTERVAL = 2.0

def process_connection_requests(server_id):
    with file_lock():
        state = read_state_unlocked()
        changed = False

        for client_id, client in state["clients"].items():
            if (
                client.get("server_id") == server_id
                and client.get("status") == "connecting"
            ):
                client["status"] = "connected"
                client["heartbeat"] = time.time()
                changed = True

                print(f"Client connected: {client_id}")

        if changed:
            write_state_unlocked(state)
            
def process_requests():
    with file_lock():
        state = read_state_unlocked()
        changed = False
        
        for req_id, req in state["requests"].items():
            
            if req.get("server_id") != server_id or req.get("status") != "queued"):
                continue
                
            client_id = req.get("client_id")
            client = state["clients"].get(client_id)
            
            if not client or client.get("status") != "connected":
                req["status"] = "error"
                req["error"] = "The client disconnected."
                req["updated"] = time.time()
                changed = True
                continue

            message = req.get("message", "")

            if not isinstance(message, str) or not message.isascii() or not message.isalpha():
                req["status"] = "error"
                req["error"] = ("The message must contain only English letters.")
                
            elif message.lower() == "ping":
                req["status"] = "ok",
                req["response"] = "pong"
                print(f"Received ping from client {client_id}")
                }
                
            else:
                req["status"] = "error"
                req["error"] = "Unknown command."

            req["updated"] = time.time()
            changed = True

        if changed:
            write_state_unlocked(state)

def run_server():
    parser = argparse.ArgumentParser(description="IPC ping-pong server")
    parser.add_argument("--name", default=None, help="server name in the client list")
    args = parser.parse_args()
    server_id = f"server-{uuid.uuid4().hex[:6]}"
    print(f"[{server_id}] Server started.")
    print(f"Server ID: {server_id}")
    register_server(server_id, args.name)
    
    print("Client expectations...")

    try:
        while True:
            if not update_server_heartbeat(server_id):
                print("Error: server registration lost.")
                break

            process_connection_requests(server_id)
            process_requests(server_id)

            time.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        print("\nServer stop command received.")

    finally:
        unregister_server(server_id)
        print(f"\n[{server_id}] Shutting down...")

if __name__ == "__main__":
    run_server()
