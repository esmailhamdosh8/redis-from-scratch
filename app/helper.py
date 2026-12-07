import time
from .config import Config
from sortedcontainers import SortedSet
import os
import math

def generate_entry_id(entry_id: bytes, stream: list[list]) -> tuple[int, int]:
    ERR_ZERO = b"-ERR The ID specified in XADD must be greater than 0-0\r\n"
    ERR_SMALL = b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"
    
    last_ms, last_seq = stream[-1][:2] if stream else (0, 0)

    if entry_id == b"*":
        ms = max(int(time.time() * 1000), last_ms)
        seq = last_seq + 1 if ms == last_ms else 0
    else:
        ms_part, _, seq_part = entry_id.partition(b"-")
        ms = int(ms_part)
        if seq_part == b"*":
            seq = last_seq + 1 if ms == last_ms else 0
        else:
            seq = int(seq_part)

    if (ms, seq) == (0, 0):
        raise Exception(ERR_ZERO)
    if stream and (ms, seq) <= (last_ms, last_seq):
        raise Exception(ERR_SMALL)
    return ms, seq

def build_command(parts: list[bytes]) -> bytes:
    return f"*{len(parts)}\r\n".encode() + b"\r\n".join(f"${len(part)}\r\n".encode() + part for part in parts) + b"\r\n"

def read_bytes(file, first_byte):
    first_byte = int.from_bytes(first_byte)
    if first_byte & 192 == 0: # 1100 0000
        bytes_to_read = first_byte & 63 # 0011 1111
    elif first_byte & 192 == 64:
        bytes_to_read = (first_byte & 63) * 256 + int.from_bytes(file.read(1))
    elif first_byte & 192 == 128:
        bytes_to_read = int.from_bytes(file.read(4), byteorder='big')
    else:
        r6 = first_byte & 63
        if r6 <= 2:
            bytes_to_read = 1 << r6
        else:
            return b"-ERR Unsupported Number (6-bit) For 0x11\r\n"
    return file.read(bytes_to_read)

def flush_to_disk(full_command):
    if Config.args["appendonly"] != 'yes': return
    dir_path = os.path.join(Config.args["dir"], Config.args["appenddirname"])
    manifest_file = os.path.join(dir_path, Config.args["appendfilename"] + ".manifest")
    with open(manifest_file, 'r') as file:
        for line in file.readlines():
            line = line.split()
            if line[-1] != 'i': continue
            appendonly_file = os.path.join(dir_path, line[1])
            with open(appendonly_file, 'ab') as a_file:
                a_file.write(full_command)
                a_file.flush()
                os.fsync(a_file.fileno())

class Conn:
    def __init__(self, binary):
        self.binary = binary

    def recv(self, n, MSG_WAITALL=None):
        if n > len(self.binary):
            if MSG_WAITALL: raise ValueError("Parse Error")
            ret = self.binary
            self.binary = b""
        else:
            ret = self.binary[:n]
            self.binary = self.binary[n:]
        return ret

    def is_empty(self):
        return len(self.binary) == 0

class ZSET():
    def __init__(self):
        self.scores = {}
        self.ordered = SortedSet()

    def add(self, value, score):
        ans = 1
        if value in self.scores:
            ans = 0
            self.ordered.discard((self.scores[value], value))
        self.scores[value] = score
        self.ordered.add((score, value))
        return ans

    def __len__(self):
        return len(self.ordered)

    def __contains__(self, item):
        return item in self.scores

    def index(self, value):
        score = self.scores[value]
        return self.ordered.index((score, value))

    def __getitem__(self, i):
        return self.ordered[i]

    def __delitem__(self, value):
        score = self.scores[value]
        self.ordered.remove((score, value))
        del self.scores[value]

    def __iter__(self):
        return iter(self.ordered)

    def get_score(self, value):
        return self.scores[value]


LAT_MAX = 85.05112878

def spread(x):
    x &= (1 << 26) - 1
    x = (x | (x << 16)) & 0x0000FFFF0000FFFF
    x = (x | (x << 8))  & 0x00FF00FF00FF00FF
    x = (x | (x << 4))  & 0x0F0F0F0F0F0F0F0F
    x = (x | (x << 2))  & 0x3333333333333333
    x = (x | (x << 1))  & 0x5555555555555555
    return x

def geo_score(lon, lat):
    lat_bits = int((lat + LAT_MAX) / (2 * LAT_MAX) * (1 << 26))
    lon_bits = int((lon + 180) / 360 * (1 << 26))
    return spread(lat_bits) | (spread(lon_bits) << 1)


def squash(x):
    x &= 0x5555555555555555
    x = (x | (x >> 1))  & 0x3333333333333333
    x = (x | (x >> 2))  & 0x0F0F0F0F0F0F0F0F
    x = (x | (x >> 4))  & 0x00FF00FF00FF00FF
    x = (x | (x >> 8))  & 0x0000FFFF0000FFFF
    x = (x | (x >> 16)) & 0x00000000FFFFFFFF
    return x

def geo_decode(score):
    score = int(score)
    lat_bits = squash(score)
    lon_bits = squash(score >> 1)

    lat_lo = lat_bits / (1 << 26) * (2 * LAT_MAX) - LAT_MAX
    lat_hi = (lat_bits + 1) / (1 << 26) * (2 * LAT_MAX) - LAT_MAX
    lon_lo = lon_bits / (1 << 26) * 360 - 180
    lon_hi = (lon_bits + 1) / (1 << 26) * 360 - 180

    return (lon_lo + lon_hi) / 2, (lat_lo + lat_hi) / 2

EARTH_RADIUS = 6372797.560856  # meters, the constant Redis uses

def geo_distance(lon1, lat1, lon2, lat2):
    lon1r, lon2r = math.radians(lon1), math.radians(lon2)
    lat1r, lat2r = math.radians(lat1), math.radians(lat2)
    v = math.sin((lon2r - lon1r) / 2)
    u = math.sin((lat2r - lat1r) / 2)
    a = u * u + math.cos(lat1r) * math.cos(lat2r) * v * v
    return 2.0 * EARTH_RADIUS * math.asin(math.sqrt(a))


UNIT_TO_METERS = {b"m": 1.0, b"km": 1000.0, b"ft": 0.3048, b"mi": 1609.34}
