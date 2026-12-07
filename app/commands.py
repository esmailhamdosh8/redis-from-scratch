def build_response(request: list[bytes], request_ms: int) -> bytes:
    command, *args = request
    command = command.decode('utf-8').lower()
    command_func = COMMAND_REGISTRY.get(command)
    if command_func is not None:
        response = command_func(args, request_ms)
    else:
        response = b"-ERR unknown command\r\n"
    return response

class Commands:
    @staticmethod
    def PING(args: list[bytes], request_ms: int) -> bytes:
        return b"+PONG\r\n"

COMMAND_REGISTRY = {
    'ping': Commands.PING
}