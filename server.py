import json
import time
from protocol import RequestReplyServer

# Identificadores de operações disponíveis no serviço
OP_SOMA = 1
OP_DEPOSITAR = 2
OP_CONSULTAR_SALDO = 3
OP_SIMULAR_ATRASO = 4


class ContaBancariaService:
    """Serviço de exemplo com operações idempotentes e não-idempotentes."""

    def __init__(self):
        self.saldo = 1000.0

    def executar(self, operation_id: int, args_bytes: bytes) -> bytes:
        """Despacha a operação solicitada e retorna o resultado serializado em bytes."""
        payload = json.loads(args_bytes.decode("utf-8")) if args_bytes else {}

        if operation_id == OP_SOMA:
            resultado = payload["a"] + payload["b"]
            return json.dumps({"resultado": resultado}).encode("utf-8")

        elif operation_id == OP_DEPOSITAR:
            # Operação NÃO-IDEMPOTENTE: se executada duas vezes por duplicata, corrompe o saldo
            valor = float(payload["valor"])
            self.saldo += valor
            return json.dumps({"status": "ok", "novo_saldo": self.saldo}).encode("utf-8")

        elif operation_id == OP_CONSULTAR_SALDO:
            return json.dumps({"saldo": self.saldo}).encode("utf-8")

        elif operation_id == OP_SIMULAR_ATRASO:
            # Simula processamento lento para testar timeout e filtragem de duplicatas no cliente
            atraso = float(payload.get("segundos", 3.0))
            print(f"[SERVIÇO] Simulando processamento lento ({atraso}s)...")
            time.sleep(atraso)
            self.saldo += 50.0
            return json.dumps({"status": "processado_com_atraso", "saldo": self.saldo}).encode("utf-8")

        else:
            return json.dumps({"erro": f"Operação {operation_id} desconhecida"}).encode("utf-8")


def main():
    server = RequestReplyServer(host="127.0.0.1", port=5000)
    service = ContaBancariaService()
    print("[SERVIDOR] Escutando requisições UDP em 127.0.0.1:5000...")

    try:
        while True:
            # 1. Obtém requisição (getRequest)
            req_msg, (client_host, client_port) = server.getRequest()
            print(
                f"[SERVIDOR] Requisição recebida de {client_host}:{client_port} | "
                f"requestId={req_msg.request_id} | operationId={req_msg.operation_id}"
            )

            # 2. Executa a operação no serviço local
            reply_bytes = service.executar(req_msg.operation_id, req_msg.arguments)

            # 3. Envia a resposta (sendReply)
            server.sendReply(reply_bytes, client_host, client_port)

    except KeyboardInterrupt:
        print("\n[SERVIDOR] Encerrando servidor...")
    finally:
        server.close()


if __name__ == "__main__":
    main()