import os
import sys
import time
import uuid
#пока реализована архитектура
#в неё заложены доп функции, которые нужны
#имена ориентировачные, привяжу к реальным и добавлю комменты
from file import (
    #register_client,
    update_client_heartbeat,
    get_available_servers,
    #send_ping,
    #wait_for_pong,
    #cleanup_request,
)

CLIENT_ID = f"client-{os.getpid()}-{uuid.uuid4().hex[:6]}"
HEARTBEAT_INTERVAL = 2.0
PING_TIMEOUT = 5.0
PING_INTERVAL = 1.0


def pick_server():
    servers = get_available_servers()
    return servers[0][0] if servers else None


def run_ping_cycle():
    """Один цикл: выбрать сервер → ping → ждать pong → cleanup."""
    server_id = pick_server()
    if server_id is None:
        print("[client] нет доступных серверов, ждём...")
        return

    """request_id = send_ping(CLIENT_ID, server_id)
    print(f"[client] -> ping to {server_id} (req={request_id[:8]})")

    response = wait_for_pong(request_id, timeout=PING_TIMEOUT)
    if response is None:
        print(f"[client] таймаут pong от {server_id}")
    else:
        print(f"[client] <- pong from {server_id}: {response}")

    cleanup_request(request_id)"""


def main():
    print(f"[client] id = {CLIENT_ID}")
    #register_client(CLIENT_ID)

    last_heartbeat = time.time()
    try:
        while True:
            if time.time() - last_heartbeat >= HEARTBEAT_INTERVAL:
                update_client_heartbeat(CLIENT_ID)
                last_heartbeat = time.time()

            try:
                run_ping_cycle()
            except Exception as exc:
                print(f"[client] ошибка цикла: {exc}")

            time.sleep(PING_INTERVAL)
    except KeyboardInterrupt:
        print("\n[client] остановлен пользователем")


if __name__ == "__main__":
    sys.exit(main())
#Запускаnm эту логику только тогда, когда файл исполняют как 
# самостоятельную программу, а не когда его импортируют в 
# другой скрипт
