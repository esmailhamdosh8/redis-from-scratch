import threading
import socket
import time
import argparse
import os
from collections import deque
from .commands import COMMAND_REGISTRY, build_response
from .config import Config, thread_config
from .helper import build_command, read_bytes, Conn

def cleaning_expired_keys():
    while True:
        try:
            now_ms = int(time.time() * 1000)
            for key in list(Config.data):
                entry = Config.data.get(key)
                if entry is None:
                    continue
                meta = entry[1]
                if "exp_ms" in meta and now_ms - meta["update_ms"] >= meta["exp_ms"]:
                    if Config.data.get(key) is entry:
                        Config.data.pop(key, None)
        except Exception as e:
            print(f"expiry thread error: {e}", flush=True)
        time.sleep(0.01)

def write_to_replicas():
    while True:
        if Config.replica_commands:
            conn, response = Config.replica_commands.popleft()
            conn.sendall(response)
        time.sleep(0.01)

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
                command = request[0].decode("utf-8").lower()
                if thread_config.respond_to == 'client' and Config.replica and command in Config.write_commands:
                    conn.sendall(b"-ERR Read-Only Replica\r\n")
                    continue
                response = build_response(request, int(time.time() * 1000))
                if thread_config.respond_to == 'master':
                    Config.replication_offset += len(build_command(request))
                    if request[:2] == [b"REPLCONF", b"GETACK"]:
                        conn.sendall(response)
                elif thread_config.respond_to == 'client':
                    conn.sendall(response)
                elif thread_config.respond_to == 'slave':
                    Config.replica_commands.append((conn, response))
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

def setup_communication_with_master(replicaof, port):
    Config.replica = True

    master_host, _, master_port = replicaof.partition(' ')
    master_port = int(master_port)
    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_socket.connect((master_host, master_port))
    client_socket.sendall(b"*1\r\n$4\r\nPING\r\n")
    if b"+PONG\r\n" != client_socket.recv(7, socket.MSG_WAITALL): return
    client_socket.sendall(f"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n{port}\r\n".encode())
    if b"+OK\r\n" != client_socket.recv(5, socket.MSG_WAITALL): return
    client_socket.sendall(b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n")
    if b"+OK\r\n" != client_socket.recv(5, socket.MSG_WAITALL): return
    client_socket.sendall(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n")
    data = client_socket.recv(149, socket.MSG_WAITALL)
    Config.replication_id = data.split(b" ")[1].decode()
    threading.Thread(target=handle_connection, args=(client_socket, 'master'), daemon=True).start()

def load_aof(_dir, append_dir, append_filename, append_only):
    if append_only != 'yes':
        return

    dir_path = os.path.join(_dir, append_dir)
    manifest_path = os.path.join(dir_path, append_filename + ".manifest")

    if not os.path.exists(manifest_path):
        os.makedirs(dir_path, exist_ok=True)
        incr_name = f"{append_filename}.1.incr.aof"
        open(os.path.join(dir_path, incr_name), 'ab').close()  # create, never truncate
        with open(manifest_path, 'w') as f:
            f.write(f"file {incr_name} seq 1 type i\n")
        return

    Config.replaying = True
    try:
        with open(manifest_path, 'r') as f:
            for line in f:
                parts = line.split()
                if len(parts) < 2 or parts[-1] != 'i':
                    continue
                with open(os.path.join(dir_path, parts[1]), 'rb') as a_file:
                    conn_obj = Conn(a_file.read())
                buf = b""
                while not conn_obj.is_empty() or buf != b"":
                    request, buf = parser(conn_obj, buf)
                    if request:
                        build_response(request, int(time.time() * 1000))
    finally:
        Config.replaying = False

def load_rdb(dbfilename, _dir):
    if dbfilename is None:
        return
    path = os.path.join(_dir, dbfilename)
    if not os.path.exists(path):
        return
    now_ms = int(time.time() * 1000)
    with open(path, "rb") as file:
        if file.read(9) != b"REDIS0011":
            raise ValueError("Invalid RDB magic number")

        # metadata: zero or more (FA, name, value) triples, ends at FE
        while file.peek(1)[:1] == b"\xfa":
            file.read(1)
            read_bytes(file, file.read(1))  # name
            read_bytes(file, file.read(1))  # value

        if file.read(1) != b"\xfe":
            return  # no database section
        file.read(1)  # db index
        if file.read(1) != b"\xfb":
            return
        n = file.read(1)[0]  # hash table size
        file.read(1)         # expiry table size

        for _ in range(n):
            expire = None
            next_byte = file.peek(1)[:1]
            if next_byte == b"\xfc":
                file.read(1)
                expire = int.from_bytes(file.read(8), "little")         # absolute ms
            elif next_byte == b"\xfd":
                file.read(1)
                expire = int.from_bytes(file.read(4), "little") * 1000  # absolute ms
            value_type = file.read(1)
            if value_type != b"\x00":
                raise ValueError(f"Unsupported RDB value type: {value_type!r}")
            key = read_bytes(file, file.read(1))
            val = read_bytes(file, file.read(1))
            if expire is not None and expire <= now_ms:
                continue  # already expired
            meta = {"type": "string", "update_ms": now_ms}
            if expire is not None:
                meta["exp_ms"] = expire - now_ms
            Config.data[key] = [val, meta]
            Config.RDB_FILE_KEYS.append(key)

def main():
    Config.args = get_args()
    init_thread(None, 'client')
    load_rdb(Config.args["dbfilename"], Config.args["dir"])
    load_aof(Config.args["dir"], Config.args["appenddirname"], Config.args["appendfilename"], Config.args["appendonly"])
    threading.Thread(target=write_to_replicas, daemon=True).start()
    threading.Thread(target=cleaning_expired_keys, daemon=True).start()
    port = Config.args["port"]
    if Config.args["replicaof"]:
        setup_communication_with_master(Config.args["replicaof"], port)

    listening_socket = socket.create_server(('localhost', port), reuse_port=True)

    while True:
        conn, _ = listening_socket.accept()
        threading.Thread(target=handle_connection, args=(conn, 'client'), daemon=True).start()


if __name__ == '__main__':
    main()