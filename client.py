import argparse
import os
import sys
import time
import uuid

from file import (
    file_lock,
    read_state_unlocked,
    write_state_unlocked,
    get_available_servers,
    update_client_heartbeat,
    HEARTBEAT_TTL,
    register_client
)

CLIENT_ID = f"client-{os.getpid()}-{uuid.uuid4().hex[:6]}"

def wait_for_servers(wait_seconds):
    deadline = time.time() + wait_seconds
    while time.time() < deadline:
        servers = get_available_servers()
        if servers:
            return servers
        time.sleep(10)

    return get_available_servers()

def wait_for_connection(client_id, server_id, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        with file_lock():
            state = read_state_unlocked()
            client = state["clients"].get(client_id)
            server = state["servers"].get(server_id)

            if not client:
                return False, "Client registration lost."

            if client.get("status") == "connected":
                return True, None

            if client.get("status") == "error":
                return False, client.get("error", "Connection error.")

            if (not server or server.get("status") != "running" or time.time() - server.get("heartbeat", 0) > HEARTBEAT_TTL):
                return False, "Server unavailable."

        update_client_heartbeat(client_id)
        time.sleep(0.1)

    return False, "Connection timed out."

def send_ping(client_id, server_id, message="ping"):
    request_id = "request-" + uuid.uuid4().hex
    with file_lock():
        state = read_state_unlocked()
        client = state["clients"].get(client_id)
        server = state["servers"].get(server_id)

        if not client or client.get("status") != "connected":
            raise RuntimeError("The client is not connected to the server.")

        if (not server or server.get("status") != "running" or time.time() - server.get("heartbeat", 0) > HEARTBEAT_TTL):
            raise RuntimeError("Server unavailable.")

        state["requests"][request_id] = {
            "client_id": client_id,
            "server_id": server_id,
            "message": message,
            "status": "queued",
            "response": None,
            "error": None,
            "created": time.time(),
            "updated": time.time()
        }

        client["heartbeat"] = time.time()
        write_state_unlocked(state)

    return request_id

def wait_for_pong(request_id, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        with file_lock():
            state = read_state_unlocked()
            request = state["requests"].get(request_id)

            if not request:
                return None, "Request not found."

            if request.get("status") == "done":
                return request.get("response"), None

            if request.get("status") == "error":
                return None, request.get("error", "Server error.")

        time.sleep(0.1)

    return None, "The server did not respond in time."

def cleanup_client(client_id):
    with file_lock():
        state = read_state_unlocked()
        state["clients"].pop(client_id, None)
        request_ids = [
            request_id
            for request_id, request in state["requests"].items()
            if request.get("client_id") == client_id
        ]

        for request_id in request_ids:
            state["requests"].pop(request_id, None)

        write_state_unlocked(state)

def main():
    parser = argparse.ArgumentParser(description="IPC ping-pong client")
    parser.add_argument("--wait", type=float, default=30)
    parser.add_argument("--timeout", type=float, default=10)
    args = parser.parse_args()

    print("The client is launching.")
    servers = wait_for_servers(max(0, args.wait))
    if not servers:
        print("Error: no working servers. Client is shutting down.")
        return

    print("\nAvailable servers:")
    for index, (server_id, name) in enumerate(servers, 1):
        print(f"  {index}. {name} (ID: {server_id})")

    while True:
        choice = input("Select a server by number: ").strip()
        try:
            server_id, server_name = servers[int(choice) - 1]
            break
        except (ValueError, IndexError):
            print("Invalid number. Please try again.")

    if not register_client(CLIENT_ID, server_id):
        print("Error: the selected server is unavailable.")
        return

    print(f"[client] id = {CLIENT_ID}")
    print(f"Connection request sent to the server {server_name}.")
    connected, error = wait_for_connection(CLIENT_ID, server_id, args.timeout)

    if not connected:
        print("Connection error:", error)
        cleanup_client(CLIENT_ID)
        return

    print("Connection established.")
    print("Enter ping to send a message.")
    print("To exit, enter exit or quit.")
    try:
        while True:
            message = input("\nMessage: ").strip()

            if message.lower() in ("exit", "quit"):
                break

            if message.lower() != "ping":
                print("Error: only ping is allowed to be sent.")
                continue

            try:
                request_id = send_ping(CLIENT_ID, server_id, message)

                response, error = wait_for_pong(request_id, args.timeout)

                if error:
                    print("Error:", error)
                else:
                    print("Server response:", response)

            except RuntimeError as error:
                print("Error:", error)
                break

    except (KeyboardInterrupt, EOFError):
        print("\nTermination command received.")

    finally:
        cleanup_client(CLIENT_ID)
        print("\n[client] stopped by user")


if __name__ == "__main__":
    sys.exit(main())
