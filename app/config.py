import threading
import secrets
from collections import deque
from collections import defaultdict

class Config:
    data = {}
    allowed_inside_multi = ('exec', 'discard', 'watch', 'unwatch')
    replica = False
    replication_id = secrets.token_hex(20)
    replication_offset = 0
    future_replicas = {}
    replicas = {}
    replica_commands = deque()
    write_commands = ('set', 'lpush', 'rpush', 'lpop', 'blpop', 'xadd', 'incr', 'zadd', 'zrem', 'setbit', 'bitop', 'geoadd')
    subscribe_commands = ('subscribe', 'unsubscribe', 'ping', 'quit', 'reset')
    replaying = False
    thread_channels = defaultdict(set)
    RDB_FILE_KEYS = []
    users = {}
    DEFAULT_AUTH = True

thread_config = threading.local()