from .config import Config, thread_config
from .helper import *
from collections import deque
import time
import math
import bisect
import os
import hashlib

def build_response(request: list[bytes], request_ms: int) -> bytes:
    command, *args = request
    command = command.decode('utf-8').lower()
    command_func = COMMAND_REGISTRY.get(command)
    if not thread_config.auth and command != "auth":
        return b"-NOAUTH Authentication required.\r\n"
    if len(Config.thread_channels[thread_config.conn]) >= 1 and command not in Config.subscribe_commands:
        response = f"-ERR Can't execute '{command}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n".encode()
    elif thread_config.in_multi and command not in Config.allowed_inside_multi:
        thread_config.queue.append((request, request_ms))
        response = b"+QUEUED\r\n"
    elif command_func is not None:
        response = command_func(args, request_ms)
        full_command = build_command(request)
        if not Config.replica and command in Config.write_commands:
            Config.replication_offset += len(full_command)
            for conn in Config.replicas:
                Config.replica_commands.append((conn, full_command))
        if command in Config.write_commands and not Config.replaying:
            flush_to_disk(full_command)
    else:
        response = b"-ERR unknown command\r\n"
    return response

class Commands:
    @staticmethod
    def PING(args: list[bytes], request_ms: int) -> bytes:
        if len(Config.thread_channels[thread_config.conn]) >= 1:
            return b"*2\r\n$4\r\npong\r\n$0\r\n\r\n"
        return b"+PONG\r\n"

    @staticmethod
    def ECHO(args: list[bytes], request_ms: int) -> bytes:
        return f"${len(args[0])}\r\n".encode() + args[0] + b"\r\n"

    @staticmethod
    def GET(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data:
            return b"$-1\r\n"
        value, meta = Config.data[key]
        if meta['type'] != 'string':
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        if "exp_ms" not in meta or request_ms - meta["update_ms"] <= meta["exp_ms"]:
            response = f"${len(value)}\r\n".encode() + value + b"\r\n"
        else:
            response = b"$-1\r\n"
        return response

    @staticmethod
    def SET(args: list[bytes], request_ms: int) -> bytes:
        key, value = args[0], args[1]
        meta = {"type": "string", "update_ms": request_ms}
        if len(args) > 2:
            duration_ms = int(args[3]) if args[2] == b"PX" else 1000 * int(args[3])
            meta["exp_ms"] = duration_ms            
        Config.data[key] = [value, meta]
        return b"+OK\r\n"

    @staticmethod
    def RPUSH(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data:
            Config.data[key] = [deque(), {"type": "lists", "create_ms": request_ms}]
        dq, meta = Config.data[key]
        if meta["type"] != "lists":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        meta["update_ms"] = request_ms
        for value in args[1:]:
            dq.append(value)
        return f":{len(dq)}\r\n".encode()

    @staticmethod
    def LPUSH(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data:
            Config.data[key] = [deque(), {"type": "lists", "create_ms": request_ms}]
        dq, meta = Config.data[key]
        if meta["type"] != "lists":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        meta["update_ms"] = request_ms        
        for value in args[1:]:
            dq.appendleft(value)
        return f":{len(dq)}\r\n".encode()

    @staticmethod
    def LRANGE(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data:
            return b"*0\r\n"
        dq, meta = Config.data[key]
        if meta["type"] != "lists":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        n = len(dq)
        def helper(x):
            if x >= n: return n - 1
            if x >= 0: return x
            if -x > n: return 0
            return x + n
        start, stop = helper(int(args[1])), helper(int(args[2]))
        if start > stop:
            response = b"*0\r\n"
        else:
            response = f"*{stop - start + 1}\r\n".encode()
            i = 0
            for val in dq:
                if i < start: i += 1; continue
                if i > stop: break
                response += f"${len(val)}\r\n".encode() + val + b"\r\n"
                i += 1
        return response

    @staticmethod
    def LLEN(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data: 
            return b":0\r\n"
        dq, meta = Config.data[key]
        if meta["type"] != 'lists':
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        return f":{len(dq)}\r\n".encode()

    @staticmethod
    def LPOP(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data:
            return b"$-1\r\n"
        dq, meta = Config.data[key]
        if meta["type"] != 'lists':
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        if not dq:
            return b"$-1\r\n"
        meta["update_ms"] = request_ms
        num_to_remove = 1 if len(args) == 1 else min(int(args[1]), len(dq))
        response = f"*{num_to_remove}\r\n".encode() if len(args) > 1 else b""
        for _ in range(num_to_remove):
            pop_value = dq.popleft()
            response += f"${len(pop_value)}\r\n".encode() + pop_value + b"\r\n"
        return response

    @staticmethod
    def BLPOP(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data:
            Config.data[key] = [deque(), {"type": "lists", "create_ms": request_ms}]
        dq, meta = Config.data[key]
        if meta["type"] != "lists":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"

        timeout = float(args[1])
        deadline = None if timeout == 0 else time.time() + timeout
        while True:
            if dq:
                meta["update_ms"] = time.time()
                pop_value = dq.popleft()
                response = f"*2\r\n${len(key)}\r\n".encode() + key +\
                        f"\r\n${len(pop_value)}\r\n".encode() + pop_value + b"\r\n"
                break
            if deadline is not None and time.time() > deadline:
                response = b"*-1\r\n"
                break
            time.sleep(0.01)
        return response

    @staticmethod
    def TYPE(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data:
            return b"+none\r\n"
        
        meta = Config.data[key][1]
        if meta["type"] == 'string':
            if "exp_ms" not in meta or request_ms - meta["update_ms"] <= meta["exp_ms"]:
                response = b"+string\r\n"
            else:
                response = b"+none\r\n"
        else:
            response = f"+{meta["type"]}\r\n".encode()
        return response

    @staticmethod
    def XADD(args: list[bytes], request_ms: int) -> bytes:
        response = None
        key, entry_id, *parts = args
        if key not in Config.data:
            Config.data[key] = [[], {"type": "stream", "create_ms": request_ms}]
        stream, meta = Config.data[key]
        if meta["type"] != 'stream':
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        try:
            milliseconds, seq = generate_entry_id(entry_id, stream)
            meta["update_ms"] = request_ms
            stream.append([milliseconds, seq, {}])
            entry = stream[-1][2]
            n = len(parts)
            for i in range(0, n, 2):
                key_entry = parts[i]
                val_entry = parts[i + 1]
                entry[key_entry] = val_entry
            processed_entry_id = f"{milliseconds}-{seq}"
            response = f"${len(processed_entry_id)}\r\n{processed_entry_id}\r\n".encode()
        except Exception as e:
            response = e.args[0]
        return response

    @staticmethod
    def XRANGE(args: list[bytes], request_ms: int) -> bytes:
        key, entry_id_1, entry_id_2 = args[:3]
        if key not in Config.data:
            return b"*0\r\n"
        stream, meta = Config.data[key]
        if meta["type"] != 'stream':
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        if entry_id_1 == b"-":
            milli_1 = 0
            seq_1 = 0
        elif b"-" in entry_id_1:
            milli_1, _, seq_1 = entry_id_1.partition(b"-")
            milli_1, seq_1 = int(milli_1), int(seq_1)
        else:
            milli_1 = int(entry_id_1)
            seq_1 = 0

        if entry_id_2 == b"+":
            milli_2, seq_2 = math.inf, math.inf
        elif b"-" in entry_id_2:
            milli_2, _, seq_2 = entry_id_2.partition(b"-")
            milli_2, seq_2 = int(milli_2), int(seq_2)
        else:
            milli_2 = int(entry_id_2)
            seq_2 = math.inf
        start_index = bisect.bisect_left(stream, (milli_1, seq_1), key=lambda x: (x[0], x[1]))
        end_index = bisect.bisect_right(stream, (milli_2, seq_2), key=lambda x: (x[0], x[1])) - 1
        response = f"*{end_index - start_index + 1}\r\n".encode()
        for i in range(start_index, end_index + 1):
            entry_id = f"{stream[i][0]}-{stream[i][1]}"
            entry = stream[i][2]
            response += f"*2\r\n${len(entry_id)}\r\n{entry_id}\r\n*{len(entry) * 2}\r\n".encode()
            for key, val in entry.items():
                response += f"${len(key)}\r\n".encode() + key + f"\r\n${len(val)}\r\n".encode() + val + b"\r\n"
        return response

    @staticmethod
    def XREAD(args: list[bytes], request_ms: int) -> bytes:
        block_ms = -1 if args[0] == b"streams" else int(args[1])
        start_of_keys = 1 if args[0] == b"streams" else 3
        m = (len(args) - start_of_keys) // 2    
        response = f"*{m}\r\n".encode()
        for i in range(m):
            stream_key = args[start_of_keys + i]
            if stream_key in Config.data and Config.data[stream_key][1]["type"] != 'stream':
                return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"

        for i in range(m):
            stream_key = args[start_of_keys + i]
            entry_id = args[start_of_keys + i + m]
            stream = Config.data[stream_key][0] if stream_key in Config.data else []
            if entry_id == b"$":
                if stream:
                    milli, seq = stream[-1][0], stream[-1][1]
                else:
                    milli, seq = 0, 0
            else:
                milli, _, seq = entry_id.partition(b"-")
                milli, seq = int(milli), int(seq)
            deadline = time.time() * 1000 + block_ms if block_ms != 0 else math.inf
            while True:
                n = len(stream)
                start_index = bisect.bisect_right(stream, (milli, seq), key=lambda x: (x[0], x[1]))
                if block_ms == -1 or start_index != n:
                    response += f"*2\r\n${len(stream_key)}\r\n".encode() + stream_key + f"\r\n*{n - start_index}\r\n".encode()
                    for i in range(start_index, n):
                        entry_id = f"{stream[i][0]}-{stream[i][1]}"
                        entry = stream[i][2]
                        response += f"*2\r\n${len(entry_id)}\r\n{entry_id}\r\n*{2 * len(entry)}\r\n".encode()
                        for key, val in entry.items():
                            response += f"${len(key)}\r\n".encode() + key + f"\r\n${len(val)}\r\n".encode() + val + b"\r\n"
                    break
                elif time.time() * 1000 > deadline:
                    return b"*-1\r\n"
                else:
                    time.sleep(0.01)
        return response

    @staticmethod
    def INCR(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data:
            Config.data[key] = [b"1", {"type": "string", "update_ms": request_ms}]
        elif Config.data[key][1]["type"] != 'string':
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        else:
            val = Config.data[key][0]
            try:
                Config.data[key][0] = str(int(val) + 1).encode()
            except:
                return b"-ERR value is not an integer or out of range\r\n"
        return b":" + Config.data[key][0] + b"\r\n"

    @staticmethod
    def MULTI(args: list[bytes], request_ms: int) -> bytes:
        if thread_config.in_multi:
            return b"-ERR MULTI calls can not be nested"
        thread_config.in_multi = True
        return b"+OK\r\n"

    @staticmethod
    def EXEC(args: list[bytes], request_ms: int) -> bytes:
        response = b"-ERR EXEC without MULTI\r\n"
        if thread_config.in_multi:
            thread_config.in_multi = False
            for watched_key, val in thread_config.watched_keys.items():
                if val is not None and (watched_key not in Config.data or val != Config.data[watched_key][1]["update_ms"]):
                    response = b"*-1\r\n"
                    break
                if val is None and watched_key in Config.data:
                    response = b"*-1\r\n"
                    break
            else:
                response = f"*{len(thread_config.queue)}\r\n".encode()
                while thread_config.queue:
                    request, rqst_ms = thread_config.queue.popleft()
                    response += build_response(request, rqst_ms)
            thread_config.watched_keys = {}
            thread_config.queue = deque()
        return response

    @staticmethod
    def DISCARD(args: list[bytes], request_ms: int) -> bytes:
        if not thread_config.in_multi:
            return b"-ERR DISCARD without MULTI\r\n"
        else:
            thread_config.in_multi = False
            thread_config.queue = deque()
            thread_config.watched_keys = {}
            return b"+OK\r\n"

    @staticmethod
    def WATCH(args: list[bytes], request_ms: int) -> bytes:
        if thread_config.in_multi:
            return b"-ERR WATCH inside MULTI is not allowed\r\n"
        else:
            for key in args:
                if key in Config.data:
                    thread_config.watched_keys[key] = Config.data[key][1]["update_ms"]
                else:
                    thread_config.watched_keys[key] = None
            return b"+OK\r\n"

    @staticmethod
    def UNWATCH(args: list[bytes], request_ms: int) -> bytes:
        thread_config.watched_keys = {}
        return b"+OK\r\n"

    @staticmethod
    def INFO(args: list[bytes], request_ms: int) -> bytes:
        role = "slave" if Config.replica else "master"
        infos = [f"role:{role}", f"master_replid:{Config.replication_id}", f"master_repl_offset:{Config.replication_offset}"]
        if len(args) > 0 and args[0] == b"replication":
            info = "\r\n".join(infos)
        else:
            info = infos[0]
        return f"${len(info)}\r\n{info}\r\n".encode()

    @staticmethod
    def REPLCONF(args: list[bytes], request_ms: int) -> bytes:
        if args[0] == b"GETACK": # replica
            return f"*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${len(str(Config.replication_offset))}\r\n{Config.replication_offset}\r\n".encode()
        if args[0] == b"ACK":
            Config.replicas[thread_config.conn]["offset"] = int(args[1])
            return b""    

        if args[0] == b"listening-port":
            Config.future_replicas[thread_config.conn] = {"listening-port": int(args[1])}
        elif args[0] == b"capa":
            Config.future_replicas[thread_config.conn]["capa"] = args[1]
        return b"+OK\r\n"

    @staticmethod
    def PSYNC(args: list[bytes], request_ms: int) -> bytes:
        # replication_id = args[0]
        # replication_offset = args[1]
        empty_body = bytes.fromhex("524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2")
        thread_config.conn.sendall(b"+FULLRESYNC " + Config.replication_id.encode() + b" 0\r\n" + f"${len(empty_body)}\r\n".encode() + empty_body)
        Config.replicas[thread_config.conn] = Config.future_replicas[thread_config.conn]
        del Config.future_replicas[thread_config.conn]
        thread_config.respond_to = 'slave'
        return b""

    @staticmethod
    def WAIT(args: list[bytes], request_ms: int) -> bytes:
        num_replicas = int(args[0])
        time_to_wait = int(args[1])
        if Config.replication_offset == 0:
            return f":{len(Config.replicas)}\r\n".encode()
        getack_command = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n"
        for conn in Config.replicas:
            Config.replica_commands.append((conn, getack_command))
        deadline = int(time.time() * 1000) + time_to_wait
        while True:
            num = 0
            for replica_meta in Config.replicas.values():
                if "offset" in replica_meta and replica_meta["offset"] >= Config.replication_offset:
                    num += 1
                    if num >= num_replicas: break
            else:
                if int(time.time() * 1000) <= deadline:
                    time.sleep(0.01)
                    continue
            break
        Config.replication_offset += len(getack_command)
        return f":{num}\r\n".encode()

    @staticmethod
    def CONFIG(args: list[bytes], request_ms: int) -> bytes:
        if args[0] == b'GET':
            argument = Config.args.get(args[1].decode("utf-8"))
            if argument is None:
                return b"-ERR No Such Argument Exists\r\n"
            return f"*2\r\n${len(args[1])}\r\n".encode() + args[1] + f"\r\n${len(argument)}\r\n{argument}\r\n".encode()
        return b"-ERR No Such Command Exists\r\n"

    @staticmethod
    def KEYS(args: list[bytes], request_ms: int) -> bytes:
        if Config.args["dbfilename"] is None:
            return b"*0\r\n"
        path = os.path.join(Config.args["dir"], Config.args["dbfilename"])
        if not os.path.exists(path): 
            return b"*0\r\n"
        keys = Config.RDB_FILE_KEYS
        return f"*{len(keys)}\r\n".encode() + b"\r\n".join(f"${len(key)}\r\n".encode() + key for key in keys) + b"\r\n"

    @staticmethod
    def SUBSCRIBTE(args: list[bytes], request_ms: int) -> bytes:
        channel = args[0]
        Config.thread_channels[thread_config.conn].add(channel)
        return f"*3\r\n$9\r\nsubscribe\r\n${len(channel)}\r\n".encode()\
        + channel +\
        f"\r\n:{len(Config.thread_channels[thread_config.conn])}\r\n".encode()

    @staticmethod
    def PUBLISH(args: list[bytes], request_ms: int) -> bytes:
        channel = args[0]
        message = args[1]
        ans = 0
        for conn, channels in Config.thread_channels.items():
            if channel in channels:
                ans += 1
                conn.sendall(f"*3\r\n$7\r\nmessage\r\n${len(channel)}\r\n".encode() + channel + f"\r\n${len(message)}\r\n".encode() + message + b"\r\n")
        return f":{ans}\r\n".encode()    

    @staticmethod
    def UNSUBSCRIBE(args: list[bytes], request_ms: int) -> bytes:
        channel = args[0]
        Config.thread_channels[thread_config.conn].discard(channel)
        return f"*3\r\n$11\r\nunsubscribe\r\n${len(channel)}\r\n".encode()\
            + channel +\
            f"\r\n:{len(Config.thread_channels[thread_config.conn])}\r\n".encode()

    @staticmethod
    def ZADD(args: list[bytes], request_ms: int) -> bytes:
        key, score, value = args[:3]
        if key not in Config.data:
            Config.data[key] = [ZSET(), {"type":"sorted_set", "create_ms": request_ms}]
        sorted_set, meta = Config.data[key]
        if meta["type"] != 'sorted_set':
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        meta["update_ms"] = request_ms
        score = float(score.decode('utf-8'))
        ans = sorted_set.add(value, score)
        return f":{ans}\r\n".encode()

    @staticmethod
    def ZRANK(args: list[bytes], request_ms: int) -> bytes:
        key, value = args[:2]
        if key not in Config.data: return b"$-1\r\n"
        if Config.data[key][1]["type"] != "sorted_set": 
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        sorted_set = Config.data[key][0]
        if value not in sorted_set: return b"$-1\r\n"
        return f":{sorted_set.index(value)}\r\n".encode()

    @staticmethod
    def ZRANGE(args: list[bytes], request_ms: int) -> bytes:
        key, start, end = args[:3]
        start, end = int(start), int(end)
        if key not in Config.data: return b"*0\r\n"
        if Config.data[key][1]["type"] != "sorted_set":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        sorted_set = Config.data[key][0]
        n = len(sorted_set)
        if start >= n: return b"*0\r\n"
        def helper(x):
                if x >= n: return n - 1
                if x >= 0: return x
                if -x > n: return 0
                return x + n
        start, end = helper(start), helper(end)
        if start > end: return b"*0\r\n"
        size = end - start + 1
        response = f"*{size}\r\n".encode()
        for i in range(start, end + 1):
            _, value = sorted_set[i]
            response += f"${len(value)}\r\n".encode() + value + b"\r\n"
        return response

    @staticmethod
    def ZCARD(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data: return b":0\r\n"
        if Config.data[key][1]["type"] != "sorted_set":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        sorted_set = Config.data[key][0]
        return f":{len(sorted_set)}\r\n".encode()

    @staticmethod
    def ZSCORE(args: list[bytes], request_ms: int) -> bytes:
        key, value = args[:2]
        if key not in Config.data: return b":0\r\n"
        if Config.data[key][1]["type"] != "sorted_set":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        sorted_set = Config.data[key][0]
        if value not in sorted_set: return b"$-1\r\n"
        num = sorted_set.get_score(value)
        return f"${len(str(num))}\r\n{num}\r\n".encode()

    @staticmethod
    def ZREM(args: list[bytes], request_ms: int) -> bytes:
        key, value = args[:2]
        if key not in Config.data: return b":0\r\n"
        if Config.data[key][1]["type"] != "sorted_set":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        sorted_set = Config.data[key][0]
        if value not in sorted_set: return b":0\r\n"
        del sorted_set[value]
        return b":1\r\n"

    @staticmethod
    def SETBIT(args: list[bytes], request_ms: int) -> bytes:
        key, offset, bit = args[0], int(args[1]), args[2]
        if key not in Config.data:
            Config.data[key] = [bytes(), {"type": "string", "update_ms": request_ms}]
        bitmap, meta = Config.data[key]
        if meta["type"] != "string":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        bitmap = bytearray(bitmap)
        index, pos = offset // 8, 7 - (offset % 8)                       
        if index >= len(bitmap):                                         
            bitmap.extend(bytes(index + 1 - len(bitmap)))                
        old_bit = bitmap[index] & (1 << pos)                             
        response = f":{0 if old_bit == 0 else 1}\r\n".encode()
        if bit == b"1":
            bitmap[index] |= (1 << pos)                                  
        else:
            bitmap[index] &= ~(1 << pos)     
        Config.data[key][0] = bytes(bitmap)
        return response

    @staticmethod
    def GETBIT(args: list[bytes], request_ms: int) -> bytes:
        key, offset = args[0], int(args[1])
        if key not in Config.data: return b":0\r\n"
        val, meta = Config.data[key] # bitmap
        if meta["type"] != "string":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        index, pos = offset // 8, 7 - (offset % 8)                  
        old_bit = val[index] & (1 << pos) if index < len(val) else 0
        return f":{0 if old_bit == 0 else 1}\r\n".encode()

    @staticmethod
    def STRLEN(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data: return b":0\r\n"
        val, meta = Config.data[key]
        if meta["type"] != "string":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        return f":{len(val)}\r\n".encode()

    @staticmethod
    def BITCOUNT(args: list[bytes], request_ms: int) -> bytes:
        key = args[0]
        if key not in Config.data: return b":0\r\n"
        val, meta = Config.data[key]
        if meta["type"] != "string":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        if len(args) == 1:
            bit_count = sum(byte.bit_count() for byte in val)
            return f":{bit_count}\r\n".encode()
        start, end = int(args[1]), int(args[2])
        if start >= len(val) or start > end: return b":0\r\n"
        bit_cnt = 0
        for i in range(start, min(end + 1, len(val))):
            bit_cnt += val[i].bit_count()
        return f":{bit_cnt}\r\n".encode()

    @staticmethod
    def BITOP(args: list[bytes], request_ms: int) -> bytes:
        op, dst, keys = args[0], args[1], args[2:]
        num_bytes = 0
        stop = False
        ans = None
        for key in keys:
            if key not in Config.data:
                if op == b'AND':
                    ans = bytes()
                    stop = True
                continue
            val, meta = Config.data[key]
            if meta["type"] != "string":
                return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
            num_bytes = max(num_bytes, len(val))
            if stop: continue
            if ans is None:
                ans = val
            elif op == b'AND':
                n = min(len(ans), len(val))
                ans = bytes(ans[i] & val[i] for i in range(n))
            elif op == b'OR':
                n = max(len(ans), len(val))
                def helper(i, ans, val):
                    if i < len(ans) and i < len(val): return ans[i] | val[i]
                    if i < len(ans): return ans[i]
                    return val[i]
                ans = bytes(helper(i, ans, val) for i in range(n))
        Config.data[dst] = [ans, {"type": "string", "update_ms": request_ms}]
        return f":{num_bytes}\r\n".encode()

    @staticmethod
    def GEOADD(args: list[bytes], request_ms: int) -> bytes:
        key, long, lat, name = args[0], float(args[1]), float(args[2]), args[3]
        if long < -180 or long > 180 or lat < -85.05112878 or lat > 85.05112878:
            return f"-ERR invalid longitude,latitude pair {long},{lat}\r\n".encode()
        if key not in Config.data:
            Config.data[key] = [ZSET(), {"type": "sorted_set", "update_ms": request_ms}]
        sorted_set, meta = Config.data[key]
        if meta["type"] != "sorted_set":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        score = geo_score(long, lat)
        sorted_set.add(name, score)
        return f":1\r\n".encode()

    @staticmethod
    def GEOPOS(args: list[bytes], request_ms: int) -> bytes:
        key, names = args[0], args[1:]
        if key not in Config.data:
            return f"*{len(names)}\r\n".encode() + b"*-1\r\n" * len(names)
        sorted_set, meta = Config.data[key]
        if meta["type"] != "sorted_set":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        response = f"*{len(names)}\r\n".encode()
        for name in names:
            if name not in sorted_set: 
                response += b"*-1\r\n"
            else:
                long, lat = geo_decode(sorted_set.get_score(name))
                response += f"*2\r\n${len(str(long))}\r\n{long}\r\n${len(str(lat))}\r\n{lat}\r\n".encode()
        return response

    @staticmethod
    def GEODIST(args: list[bytes], request_ms: int) -> bytes:
        key, name1, name2 = args[:3]
        if key not in Config.data:
            return b"$-1\r\n"
        sorted_set, meta = Config.data[key]
        if meta["type"] != "sorted_set":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        score1, score2 = sorted_set.get_score(name1), sorted_set.get_score(name2)
        long1, lat1 = geo_decode(score1)
        long2, lat2 = geo_decode(score2)
        distance = f"{geo_distance(long1, lat1, long2, lat2):.4f}"
        return f"${len(distance)}\r\n{distance}\r\n".encode()

    
    @staticmethod
    def GEOSEARCH(args: list[bytes], request_ms: float) -> bytes:
        key = args[0]
        center_lon, center_lat = float(args[2]), float(args[3])
        radius = float(args[5])
        unit = args[6].lower()

        if unit not in UNIT_TO_METERS:
            return b"-ERR unsupported unit provided. please use M, KM, FT, MI\r\n"
        radius_m = radius * UNIT_TO_METERS[unit]

        if key not in Config.data:
            return b"*0\r\n"
        sorted_set, meta = Config.data[key]
        if meta["type"] != "sorted_set":
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"

        matches = []
        for _, name in sorted_set:
            lon, lat = geo_decode(sorted_set.get_score(name))
            if geo_distance(center_lon, center_lat, lon, lat) <= radius_m:
                matches.append(name)

        response = f"*{len(matches)}\r\n".encode()
        for name in matches:
            response += f"${len(name)}\r\n".encode() + name + b"\r\n"
        return response

    @staticmethod
    def ACL(args: list[bytes], request_ms: int) -> bytes:
        n = len(args)
        if n == 1 and args[0] == b'WHOAMI':
            user = thread_config.user
            return f"${len(user)}\r\n{user}\r\n".encode()
        elif n == 2 and args[0] == b'GETUSER':
            user = args[1].decode()
            if user in Config.users:
                nopass = b"*0\r\n"
                user_password = Config.users[user]["password"]
                password = f"*1\r\n${len(user_password)}\r\n{user_password}\r\n".encode()
            else:
                nopass = b"*1\r\n$6\r\nnopass\r\n"
                password = b"*0\r\n"
            return b"*4\r\n$5\r\nflags\r\n" + nopass + b"$9\r\npasswords\r\n" + password
        elif n == 3 and args[0] == b'SETUSER':
            user = args[1].decode()
            if user == "default":
                Config.DEFAULT_AUTH = False
            if user == thread_config.user:
                thread_config.auth = True
            digest = hashlib.sha256(args[2][1:]).hexdigest()
            Config.users[user] = {"password": digest}
            return b"+OK\r\n"

    @staticmethod
    def AUTH(args: list[bytes], request_ms: int) -> bytes:
        username, password = args[:2]
        username = username.decode()
        digest = hashlib.sha256(password).hexdigest()
        if username not in Config.users or Config.users[username]["password"] != digest:
            return b"-WRONGPASS invalid username-password pair or user is disabled.\r\n"
        thread_config.user = username
        thread_config.password = digest
        thread_config.auth = True
        return b"+OK\r\n"

COMMAND_REGISTRY = {
    'ping': Commands.PING,
    'echo': Commands.ECHO,
    'get': Commands.GET,
    'set': Commands.SET,
    'rpush': Commands.RPUSH,
    'lpush': Commands.LPUSH,
    'lrange': Commands.LRANGE,
    'llen': Commands.LLEN,
    'lpop': Commands.LPOP,
    'blpop': Commands.BLPOP,
    'type': Commands.TYPE,
    'xadd': Commands.XADD,
    'xrange': Commands.XRANGE,
    'xread': Commands.XREAD,
    'incr': Commands.INCR,
    'multi': Commands.MULTI,
    'exec': Commands.EXEC,
    'discard': Commands.DISCARD,
    'watch': Commands.WATCH,
    'unwatch': Commands.UNWATCH,
    'info': Commands.INFO,
    'replconf': Commands.REPLCONF,
    'psync': Commands.PSYNC,
    'wait': Commands.WAIT,
    'config': Commands.CONFIG,
    'keys': Commands.KEYS,
    'subscribe': Commands.SUBSCRIBTE,
    'publish': Commands.PUBLISH,
    'unsubscribe': Commands.UNSUBSCRIBE,
    'zadd': Commands.ZADD,
    'zrank': Commands.ZRANK,
    'zrange': Commands.ZRANGE,
    'zcard': Commands.ZCARD,
    'zscore': Commands.ZSCORE,
    'zrem': Commands.ZREM,
    'setbit': Commands.SETBIT,
    'getbit': Commands.GETBIT,
    'strlen': Commands.STRLEN,
    'bitcount': Commands.BITCOUNT,
    'bitop': Commands.BITOP,
    'geoadd': Commands.GEOADD,
    'geopos': Commands.GEOPOS,
    'geodist': Commands.GEODIST,
    'geosearch': Commands.GEOSEARCH,
    'acl': Commands.ACL,
    'auth': Commands.AUTH,
}