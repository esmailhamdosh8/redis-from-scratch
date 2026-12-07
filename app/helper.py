import time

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
