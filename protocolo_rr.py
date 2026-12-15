import json
import socket
import struct


_HEADER_FORMAT = "!IIIHI"
_HEADER_SIZE = struct.calcsize(_HEADER_FORMAT)
_MAX_DATAGRAM_SIZE = 65507


def empacotar_mensagem(
    msg_type: int,
    request_id: int,
    remote_ref: str,
    operation_id: int,
    arguments: bytes,
) -> bytes:
    """Serializa cabecalho e campos variaveis em um datagrama binario."""
    if msg_type not in (0, 1):
        raise ValueError("messageType deve ser 0 (Request) ou 1 (Reply)")
    if not 0 <= request_id <= 0xFFFFFFFF:
        raise ValueError("requestId deve caber em um inteiro sem sinal de 32 bits")
    if not 0 <= operation_id <= 0xFFFFFFFF:
        raise ValueError("operationId deve caber em um inteiro sem sinal de 32 bits")
    if not isinstance(arguments, bytes):
        raise TypeError("arguments deve ser bytes")

    ref_bytes = remote_ref.encode("utf-8")
    if len(ref_bytes) > 0xFFFF:
        raise ValueError("remoteReference excede o limite de 65535 bytes")
    if _HEADER_SIZE + len(ref_bytes) + len(arguments) > _MAX_DATAGRAM_SIZE:
        raise ValueError("mensagem excede o tamanho maximo de um datagrama UDP")
    header = struct.pack(
        _HEADER_FORMAT, msg_type, request_id, operation_id, len(ref_bytes), len(arguments)
    )
    return header + ref_bytes + arguments


def desempacotar_mensagem(data: bytes) -> dict:
    """Valida e decodifica um datagrama do protocolo Request-Reply."""
    if len(data) < _HEADER_SIZE:
        raise ValueError("datagrama menor que o cabecalho Request-Reply")

    msg_type, request_id, operation_id, ref_len, args_len = struct.unpack(
        _HEADER_FORMAT, data[:_HEADER_SIZE]
    )
    if msg_type not in (0, 1):
        raise ValueError("messageType invalido")
    expected_size = _HEADER_SIZE + ref_len + args_len
    if len(data) != expected_size:
        raise ValueError("comprimentos declarados nao correspondem ao tamanho do datagrama")

    offset = _HEADER_SIZE
    try:
        remote_ref = data[offset : offset + ref_len].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("remoteReference nao contem UTF-8 valido") from exc
    offset += ref_len
    return {
        "messageType": msg_type,
        "requestId": request_id,
        "remoteReference": remote_ref,
        "operationId": operation_id,
        "arguments": data[offset : offset + args_len],
    }


class RequestReplyClient:
    def __init__(self, timeout: float = 1.0, max_retries: int = 3):
        if timeout <= 0:
            raise ValueError("timeout deve ser positivo")
        if max_retries < 1:
            raise ValueError("max_retries deve ser pelo menos 1")
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.settimeout(timeout)
        self.max_retries = max_retries
        self._seq = 0

    def doOperation(self, remote_ref: tuple[str, int], operation_id: int, arguments: bytes) -> bytes:
        """Envia uma requisicao, aguarda resposta correspondente e retransmite em timeout."""
        host, port = remote_ref
        self._seq = (self._seq + 1) & 0xFFFFFFFF
        req_id = self._seq
        remote_reference = f"{host}:{port}"
        packet = empacotar_mensagem(0, req_id, remote_reference, operation_id, arguments)

        for _ in range(self.max_retries):
            self.sock.sendto(packet, (host, port))
            try:
                while True:
                    raw_reply, sender = self.sock.recvfrom(_MAX_DATAGRAM_SIZE)
                    if sender != (host, port):
                        continue
                    try:
                        reply = desempacotar_mensagem(raw_reply)
                    except (ValueError, struct.error):
                        continue
                    if (
                        reply["messageType"] == 1
                        and reply["requestId"] == req_id
                        and reply["remoteReference"] == remote_reference
                        and reply["operationId"] == operation_id
                    ):
                        return reply["arguments"]
            except (TimeoutError, ConnectionResetError):
                continue

        raise TimeoutError(
            f"Sem resposta do servidor apos {self.max_retries} tentativas (requestId={req_id})."
        )

    def close(self) -> None:
        """Fecha o socket UDP do cliente."""
        self.sock.close()


class RequestReplyServer:
    def __init__(self, host: str = "127.0.0.1", port: int = 6789):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((host, port))
        self.addr = self.sock.getsockname()
        # Historico completo por endpoint e requestId, enquanto o servidor estiver ativo.
        self.history: dict[tuple[str, int], dict[int, tuple[str, int, bytes]]] = {}
        self.execution_count = 0
        self._running = False

    def getRequest(self) -> tuple[dict, tuple[str, int]]:
        """Recebe e decodifica a proxima requisicao valida, ignorando datagramas invalidos."""
        while True:
            data, client_addr = self.sock.recvfrom(_MAX_DATAGRAM_SIZE)
            try:
                request = desempacotar_mensagem(data)
            except (ValueError, struct.error):
                continue
            return request, client_addr

    def sendReply(
        self,
        reply_bytes: bytes,
        client_host: str,
        client_port: int,
        request_id: int,
        remote_ref: str,
        op_id: int,
    ) -> None:
        """Empacota e envia a resposta ao endpoint do cliente."""
        packet = empacotar_mensagem(1, request_id, remote_ref, op_id, reply_bytes)
        self.sock.sendto(packet, (client_host, client_port))

    def _executar_operacao(self, operation_id: int, arguments: bytes) -> bytes:
        """Executa a operacao identificada; a operacao 1 soma dois inteiros JSON."""
        self.execution_count += 1
        try:
            payload = json.loads(arguments.decode("utf-8"))
            if operation_id == 1:
                resultado = {"resultado": int(payload["a"]) + int(payload["b"])}
                return json.dumps(resultado).encode("utf-8")
            return json.dumps({"erro": "Operacao desconhecida"}).encode("utf-8")
        except (KeyError, ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            return json.dumps({"erro": f"Parametros invalidos: {exc}"}).encode("utf-8")

    def serve_forever(self) -> None:
        """Atende requisicoes e reenvia respostas em duplicatas sem repetir operacoes."""
        self._running = True
        self.sock.settimeout(0.2)
        while self._running:
            try:
                req, client_addr = self.getRequest()
            except TimeoutError:
                continue
            except OSError:
                break

            if req["messageType"] != 0:
                continue

            req_id = req["requestId"]
            remote_ref = req["remoteReference"]
            op_id = req["operationId"]
            client_history = self.history.setdefault(client_addr, {})
            cached = client_history.get(req_id)
            if cached is not None:
                cached_remote_ref, cached_op_id, cached_result = cached
                # Rejeita reutilizacao conflitante do mesmo ID; retransmissoes identicas recebem cache.
                if (cached_remote_ref, cached_op_id) == (remote_ref, op_id):
                    self.sendReply(cached_result, *client_addr, req_id, remote_ref, op_id)
                continue

            result_bytes = self._executar_operacao(op_id, req["arguments"])
            client_history[req_id] = (remote_ref, op_id, result_bytes)
            self.sendReply(result_bytes, *client_addr, req_id, remote_ref, op_id)

    def shutdown(self) -> None:
        """Interrompe o atendimento e fecha o socket do servidor."""
        self._running = False
        self.sock.close()
