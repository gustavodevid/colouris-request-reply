import socket
import struct
from dataclasses import dataclass
from typing import Tuple, Optional, Dict

MSG_TYPE_REQUEST = 0
MSG_TYPE_REPLY = 1
MAX_REQUEST_ID = (2**32) - 1
BUFFER_SIZE = 8192 


class RemoteInvocationError(Exception):
    """Exceção lançada quando doOperation esgota todas as tentativas sem resposta."""
    pass


@dataclass
class RemoteRef:
    """
    Representa uma referência para um servidor remoto (Seção 5.2).
    Armazena o endereço IP/hostname e a porta do servidor, além de um identificador de objeto/serviço.
    """
    host: str
    port: int
    object_id: int = 1

    def get_address(self) -> Tuple[str, int]:
        """Retorna a tupla (host, port) utilizada pelo socket UDP."""
        return (self.host, self.port)

    def to_bytes(self) -> bytes:
        """
        Serializa a RemoteRef em bytes para transmissão no cabeçalho da mensagem.
        Formato: [tamanho_host (2B)] + [host_utf8] + [port (2B)] + [object_id (4B)]
        """
        host_bytes = self.host.encode("utf-8")
        return struct.pack(f"!H{len(host_bytes)}sHI", len(host_bytes), host_bytes, self.port, self.object_id)

    @classmethod
    def from_bytes(cls, data: bytes, offset: int = 0) -> Tuple["RemoteRef", int]:
        """
        Deserializa uma RemoteRef a partir de um buffer de bytes a partir de um offset.
        Retorna a instância de RemoteRef e o novo offset após a leitura.
        """
        host_len = struct.unpack_from("!H", data, offset)[0]
        offset += 2
        host = struct.unpack_from(f"!{host_len}s", data, offset)[0].decode("utf-8")
        offset += host_len
        port, object_id = struct.unpack_from("!HI", data, offset)
        offset += 6
        return cls(host=host, port=port, object_id=object_id), offset


@dataclass
class RRMessage:
    """
    Estrutura da mensagem de requisição-resposta conforme Figura 5.4 de Coulouris:
    - messageType: int (0=Request, 1=Reply)
    - requestId: int (sequencial 32-bit unsigned)
    - remoteReference: RemoteRef
    - operationId: int
    - arguments: bytes (argumentos na requisição ou resultados na resposta)
    """
    message_type: int
    request_id: int
    remote_reference: RemoteRef
    operation_id: int
    arguments: bytes

    def pack(self) -> bytes:
        """
        Empacota todos os campos da mensagem em um único vetor de bytes (formato big-endian)
        pronto para envio via datagrama UDP.
        """
        ref_bytes = self.remote_reference.to_bytes()
        header = struct.pack("!II", self.message_type, self.request_id)
        op_and_len = struct.pack("!II", self.operation_id, len(self.arguments))
        return header + ref_bytes + op_and_len + self.arguments

    @classmethod
    def unpack(cls, raw_data: bytes) -> "RRMessage":
        """
        Desempacota um datagrama UDP bruto reconstruindo o objeto RRMessage.
        """
        message_type, request_id = struct.unpack_from("!II", raw_data, 0)
        remote_ref, offset = RemoteRef.from_bytes(raw_data, offset=8)
        operation_id, args_len = struct.unpack_from("!II", raw_data, offset)
        offset += 8
        arguments = raw_data[offset : offset + args_len]
        return cls(
            message_type=message_type,
            request_id=request_id,
            remote_reference=remote_ref,
            operation_id=operation_id,
            arguments=arguments,
        )


class RequestReplyClient:
    """
    Implementação do lado cliente do protocolo Request-Reply (RR) sobre UDP.
    Gerencia geração de requestId, timeouts e retransmissões.
    """

    def __init__(self, timeout: float = 2.0, max_retries: int = 3):
        """
        Inicializa o socket UDP do cliente e configura parâmetros de tolerância a falhas.
        
        :param timeout: Tempo limite (segundos) aguardando resposta antes de retransmitir.
        :param max_retries: Número máximo de retransmissões antes de lançar RemoteInvocationError.
        """
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.settimeout(timeout)
        self.max_retries = max_retries
        self._current_request_id = 0

    def _next_request_id(self) -> int:
        """
        Gera o próximo identificador sequencial de requisição.
        Ao atingir 2^32 - 1, reinicia em 0 conforme especificado na Seção 5.2.
        """
        self._current_request_id = (self._current_request_id + 1) % (MAX_REQUEST_ID + 1)
        return self._current_request_id

    def doOperation(self, s: RemoteRef, operationId: int, arguments: bytes) -> bytes:
        """
        Primitiva doOperation (Figura 5.3):
        Envia uma mensagem de requisição para o servidor remoto especificado em 's',
        bloqueia aguardando a resposta e retorna o vetor de bytes com o resultado.
        Em caso de timeout, retransmite a mesma mensagem (mesmo requestId).

        :param s: Instância de RemoteRef apontando para o servidor remoto.
        :param operationId: Identificador numérico da operação remota.
        :param arguments: Argumentos empacotados em vetor de bytes.
        :return: Vetor de bytes contendo o resultado da operação.
        :raises RemoteInvocationError: Se o servidor não responder após max_retries tentativas.
        """
        req_id = self._next_request_id()
        request_msg = RRMessage(
            message_type=MSG_TYPE_REQUEST,
            request_id=req_id,
            remote_reference=s,
            operation_id=operationId,
            arguments=arguments,
        )
        payload = request_msg.pack()
        server_addr = s.get_address()

        for attempt in range(1, self.max_retries + 1):
            try:
                self.sock.sendto(payload, server_addr)

                # Aguarda resposta correspondente ao req_id atual (descarta atrasadas)
                while True:
                    raw_reply, _ = self.sock.recvfrom(BUFFER_SIZE)
                    reply_msg = RRMessage.unpack(raw_reply)

                    if (
                        reply_msg.message_type == MSG_TYPE_REPLY
                        and reply_msg.request_id == req_id
                    ):
                        return reply_msg.arguments

            except socket.timeout:
                print(f"[CLIENTE] Timeout na tentativa {attempt}/{self.max_retries} (requestId={req_id}). Retransmitindo...")

        raise RemoteInvocationError(
            f"Falha na invocação remota (operationId={operationId}) após {self.max_retries} tentativas."
        )

    def close(self):
        """Fecha o socket UDP do cliente."""
        self.sock.close()


class RequestReplyServer:
    """
    Implementação do lado servidor do protocolo Request-Reply (RR) sobre UDP.
    Suporta filtragem de duplicatas e histórico de últimas respostas (semântica no máximo uma vez).
    """

    def __init__(self, host: str = "0.0.0.0", port: int = 5000):
        """
        Cria e vincula (bind) o socket UDP na porta especificada.
        """
        self.host = host
        self.port = port
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((self.host, self.port))
        
        # Histórico: mapeia (client_ip, client_port) -> (ultimo_request_id, raw_reply_bytes)
        # Conforme Seção 5.2, cada nova requisição do cliente confirma a resposta anterior,
        # bastando armazenar a última resposta enviada por cliente.
        self._history: Dict[Tuple[str, int], Tuple[int, bytes]] = {}
        self._active_context: Optional[RRMessage] = None

    def getRequest(self) -> Tuple[RRMessage, Tuple[str, int]]:
        """
        Primitiva getRequest (Figura 5.3):
        Lê uma requisição do cliente por meio da porta do servidor.
        Filtra requisições duplicadas automaticamente usando o histórico:
        - Se o requestId for igual ao último já respondido para aquele cliente,
          retransmite a resposta armazenada sem reexecutar a operação.
        - Caso seja uma nova requisição, retorna a mensagem desempacotada e o endereço do cliente.

        :return: Tupla (RRMessage, (client_host, client_port))
        """
        while True:
            raw_data, client_addr = self.sock.recvfrom(BUFFER_SIZE)
            msg = RRMessage.unpack(raw_data)

            if msg.message_type != MSG_TYPE_REQUEST:
                continue

            # Verifica duplicata no histórico
            if client_addr in self._history:
                last_req_id, cached_reply_packet = self._history[client_addr]
                if msg.request_id == last_req_id:
                    print(f"[SERVIDOR] Requisição duplicada detectada de {client_addr} (requestId={msg.request_id}). Reenviando do histórico.")
                    self.sock.sendto(cached_reply_packet, client_addr)
                    continue

            self._active_context = msg
            return msg, client_addr

    def sendReply(self, reply: bytes, clientHost: str, clientPort: int) -> None:
        """
        Primitiva sendReply (Figura 5.3):
        Empacota o resultado na mensagem de resposta (copiando requestId, remoteReference e operationId),
        armazena no histórico do cliente e envia via datagrama UDP.

        :param reply: Vetor de bytes contendo o resultado da operação executada.
        :param clientHost: Endereço IP do cliente de destino.
        :param clientPort: Porta UDP do cliente de destino.
        """
        if self._active_context is None:
            raise RuntimeError("sendReply chamado sem uma requisição ativa obtida via getRequest().")

        reply_msg = RRMessage(
            message_type=MSG_TYPE_REPLY,
            request_id=self._active_context.request_id,
            remote_reference=self._active_context.remote_reference,
            operation_id=self._active_context.operation_id,
            arguments=reply,
        )
        packed_reply = reply_msg.pack()
        client_addr = (clientHost, clientPort)

        # Atualiza o histórico com a última resposta para este cliente
        self._history[client_addr] = (self._active_context.request_id, packed_reply)
        self.sock.sendto(packed_reply, client_addr)
        self._active_context = None

    def close(self):
        """Fecha o socket UDP do servidor."""
        self.sock.close()