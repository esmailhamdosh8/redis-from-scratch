import threading
import socket
import time
import argparse
import os
from collections import deque
from .commands import COMMAND_REGISTRY, build_response
from .config import Config, thread_config


def parser_helper(conn, chunk: bytes, chr: str) -> tuple[int, bytes]:
    chr_ascii = ord(chr)
    ans = 0
    is_byte_digit = lambda num: num >= 48 and num <= 57
    to_digit = lambda num: num - 48
    while True:
        i = 0
        n = len(chunk)
        while i < n:
            if chunk[i] == chr_ascii:
                i += 1
            elif is_byte_digit(chunk[i]):
                ans = ans * 10 + to_digit(chunk[i])
                i += 1
            else:
                if len(chunk) - 1 - i > 1:
                    chunk = chunk[i + 2:]
                else:
                    if len(chunk) - 1 == i:
                        conn.recv(1, socket.MSG_WAITALL)
                    chunk = conn.recv(1024)
                break
        else:
            chunk = conn.recv(1024)
            continue
        break
    return ans, chunk

def parser(conn, buf: bytes) -> tuple[list[bytes], bytes]:
    request = []
    star, chunk = parser_helper(conn, buf, '*')
    for _ in range(star):
        amp, chunk = parser_helper(conn, chunk, '$')
        while len(chunk) < amp + 2:
            chunk += conn.recv(1024)
        request.append(chunk[:amp])
        chunk = chunk[amp + 2:]
    return request, chunk


def init_thread(conn, respond_to):
    thread_config.in_multi = False
    thread_config.queue = deque()
    thread_config.watched_keys = {}
    thread_config.conn = conn
    thread_config.respond_to = respond_to
    thread_config.user = "default"
    thread_config.password = None
    thread_config.auth = Config.DEFAULT_AUTH


def handle_connection(conn, respond_to):
    init_thread(conn, respond_to)
    try:
        buf = b""
        while True:
            request, buf = parser(conn, buf)
            if request:
                response = build_response(request, int(time.time() * 1000))
                conn.sendall(response)
    finally:
        conn.close()

def get_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=6379)
    parser.add_argument('--replicaof', type=str)
    parser.add_argument('--dir', type=str, default=os.getcwd())
    parser.add_argument('--dbfilename', type=str)
    parser.add_argument('--appendonly', type=str, default='no')
    parser.add_argument('--appenddirname', type=str, default='appendonlydir')
    parser.add_argument('--appendfilename', type=str, default='appendonly.aof')
    parser.add_argument('--appendfsync', type=str, default='everysec')
    return vars(parser.parse_args())


def main():
    Config.args = get_args()
    init_thread(None, 'client')
    port = Config.args["port"]
    listening_socket = socket.create_server(('localhost', port), reuse_port=True)
    while True:
        conn, _ = listening_socket.accept()
        threading.Thread(target=handle_connection, args=(conn, 'client'), daemon=True).start()


if __name__ == '__main__':
    main()