import json
from protocol import RemoteRef, RequestReplyClient, RemoteInvocationError
from server import OP_SOMA, OP_DEPOSITAR, OP_CONSULTAR_SALDO, OP_SIMULAR_ATRASO


def main():
    # Referência remota para o servidor local
    server_ref = RemoteRef(host="127.0.0.1", port=5000, object_id=1)

    # Cliente configurado com timeout de 1.5s e até 3 retransmissões
    client = RequestReplyClient(timeout=1.5, max_retries=3)

    try:
        # Teste 1: Operação simples (Soma)
        args_soma = json.dumps({"a": 15, "b": 27}).encode("utf-8")
        res_bytes = client.doOperation(server_ref, OP_SOMA, args_soma)
        print("1. Resultado Soma:", json.loads(res_bytes.decode("utf-8")))

        # Teste 2: Operação não-idempotente (Depósito)
        args_dep = json.dumps({"valor": 250.0}).encode("utf-8")
        res_bytes = client.doOperation(server_ref, OP_DEPOSITAR, args_dep)
        print("2. Resultado Depósito:", json.loads(res_bytes.decode("utf-8")))

        # Teste 3: Simulação de Timeout + Retransmissão + Filtragem de Duplicata
        # O servidor demora 2.5s para responder; o cliente tem timeout de 1.5s e retransmitirá.
        # O histórico no servidor deve impedir que os +50.0 sejam adicionados duas vezes.
        print("\n3. Invocando operação lenta para testar timeout e filtragem de duplicatas...")
        args_lento = json.dumps({"segundos": 2.5}).encode("utf-8")
        res_bytes = client.doOperation(server_ref, OP_SIMULAR_ATRASO, args_lento)
        print("3. Resultado Operação Lenta:", json.loads(res_bytes.decode("utf-8")))

        # Verifica saldo final (deve ser 1000 + 250 + 50 = 1300, e não 1350)
        res_saldo = client.doOperation(server_ref, OP_CONSULTAR_SALDO, b"")
        print("4. Saldo Final Auditado:", json.loads(res_saldo.decode("utf-8")))

    except RemoteInvocationError as e:
        print(f"[ERRO] {e}")
    finally:
        client.close()


if __name__ == "__main__":
    main()