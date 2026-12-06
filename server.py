#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Сервер для лабораторной работы №2.
Реализует межпроцессное взаимодействие через общий файл.
Обрабатывает запросы 'ping' от клиентов и отвечает 'pong'.
Поддерживает множество клиентов (каждый клиент имеет уникальный ID).
"""

import os
import sys
import time
import json
import signal
import portalocker  # кроссплатформенная блокировка файлов

# ---------- Конфигурация ----------
CHANNEL_FILE = "ipc_channel.json"   # общий файл для обмена сообщениями
LOCK_FILE = "ipc_channel.lock"      # файл для блокировки (можно использовать тот же, но лучше отдельный)
POLL_INTERVAL = 0.1                 # пауза между опросами файла (сек)
SERVER_ID = "server_1"              # идентификатор сервера (если серверов несколько)

# ---------- Вспомогательные функции ----------

def load_channel():
    """
    Читает содержимое общего файла и возвращает словарь.
    Если файл пуст или повреждён, возвращает пустую структуру.
    """
    if not os.path.exists(CHANNEL_FILE):
        return {"requests": {}, "responses": {}}
    try:
        with open(CHANNEL_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            # Гарантируем наличие нужных ключей
            data.setdefault("requests", {})
            data.setdefault("responses", {})
            return data
    except (json.JSONDecodeError, OSError):
        # Если файл битый или недоступен — начинаем с чистого листа
        return {"requests": {}, "responses": {}}


def save_channel(data):
    """
    Атомарно записывает словарь в общий файл.
    Сначала пишет во временный файл, затем переименовывает.
    """
    tmp_file = CHANNEL_FILE + ".tmp"
    with open(tmp_file, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp_file, CHANNEL_FILE)  # атомарная замена


def process_requests(data):
    """
    Обрабатывает все запросы из секции 'requests'.
    Для каждого запроса вида 'client_id': 'ping' создаёт ответ 'pong'.
    Если запрос не 'ping' (например, 'shutdown'), обрабатывает особо.
    Возвращает обновлённый словарь data.
    """
    requests = data.get("requests", {})
    responses = data.get("responses", {})

    for client_id, msg in list(requests.items()):
        msg_lower = str(msg).strip().lower()
        if msg_lower == "ping":
            # Успешный ответ
            responses[client_id] = "pong"
        elif msg_lower == "shutdown":
            # Клиент просит завершить работу сервера (опционально)
            responses[client_id] = "server_shutdown"
            # Здесь можно инициировать остановку сервера (см. ниже)
        else:
            # Неизвестная команда — отправляем ошибку
            responses[client_id] = f"error: unknown command '{msg}'"
        # Удаляем обработанный запрос, чтобы не обрабатывать его повторно
        del requests[client_id]

    data["requests"] = requests
    data["responses"] = responses
    return data


# ---------- Основной цикл сервера ----------

def run_server():
    """
    Главный цикл сервера: захват блокировки, чтение, обработка, запись, снятие блокировки.
    Работает до получения сигнала SIGINT/SIGTERM или до команды 'shutdown'.
    """
    print(f"[{SERVER_ID}] Сервер запущен. Общий файл: {CHANNEL_FILE}")

    # Обработчик сигналов для корректного завершения
    stop_flag = {"stop": False}
    def signal_handler(signum, frame):
        print(f"\n[{SERVER_ID}] Получен сигнал {signum}. Завершение работы...")
        stop_flag["stop"] = True

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    while not stop_flag["stop"]:
        try:
            # Открываем lock-файл и захватываем эксклюзивную блокировку
            with open(LOCK_FILE, "a+") as lock_f:
                portalocker.lock(lock_f, portalocker.LOCK_EX)

                # Читаем текущее состояние канала
                data = load_channel()

                # Обрабатываем запросы
                data = process_requests(data)

                # Сохраняем обновлённое состояние
                save_channel(data)

                # Снимаем блокировку (automatic при выходе из with, но явно для ясности)
                portalocker.unlock(lock_f)

        except Exception as e:
            # Любая ошибка не должна «убивать» сервер — логируем и продолжаем
            print(f"[{SERVER_ID}] Ошибка: {e}", file=sys.stderr)

        # Пауза, чтобы не грузить ЦП
        time.sleep(POLL_INTERVAL)

    # Корректное завершение: закрываем файлы, выводим сообщение
    print(f"[{SERVER_ID}] Сервер остановлен.")


if __name__ == "__main__":
    run_server()
