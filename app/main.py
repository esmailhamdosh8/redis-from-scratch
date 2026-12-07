import threading
import socket
import time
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
    
def handle_connection(conn, respond_to):
    try:
        buf = b""
        while True:
            request, buf = parser(conn, buf)
            if request:
                response = build_response(request, int(time.time() * 1000))
                conn.sendall(response)
    finally:
        conn.close()


def main():
    listening_socket = socket.create_server(('localhost', 6379), reuse_port=True)

    while True:
        conn, _ = listening_socket.accept()
        threading.Thread(target=handle_connection, args=(conn, 'client'), daemon=True).start()


if __name__ == '__main__':
    main()