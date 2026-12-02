# Protocolo Request-Reply (RR) sobre Sockets UDP

Implementação do protocolo de comunicação **Request-Reply (Requisição-Resposta)** descrito no **Capítulo 5 (Seção 5.2)** do livro _Sistemas Distribuídos: Conceitos e Projeto_ (George Coulouris et al., 5ª edição), utilizando sockets UDP diretamente em Python.

---

## Visão Geral da Arquitetura

O protocolo implementa comunicação síncrona cliente-servidor sobre datagramas UDP (`socket.SOCK_DGRAM`) com garantias de confiabilidade da semântica **no máximo uma vez (_at-most-once_)**:

1. **Formato da Mensagem (Figura 5.4):**
   Cada datagrama trafega em formato binário _big-endian_ contendo:
   - `messageType` (`uint32`): `0` para `Request`, `1` para `Reply`.
   - `requestId` (`uint32`): identificador sequencial crescente gerado pelo cliente (reinicia em `0` ao atingir $2^{32}-1$).
   - `remoteReference` (`RemoteRef`): endereço IP/host, porta e identificador do objeto remoto.
   - `operationId` (`uint32`): código numérico da operação remota invocada.
   - `arguments` (`bytes`): payload de bytes contendo os argumentos (na requisição) ou resultados (na resposta).

2. **Tolerância a Falhas (Seção 5.2):**
   - **Timeouts e Retransmissão:** Caso a resposta não chegue dentro do tempo limite configurado, `doOperation` retransmite a mesma mensagem preservando o `requestId`.
   - **Filtragem de Duplicatas e Histórico:** O servidor identifica cada cliente pela tupla `(IP, porta)` e mantém em memória a última resposta enviada (`_history`). Se uma requisição com o mesmo `requestId` chegar novamente, o servidor devolve a resposta em cache sem reexecutar a operação.

---

## Documentação dos Métodos

### Módulo `protocol.py`

#### Classe `RemoteRef`

Representa a referência para um servidor/objeto remoto.

- **`get_address() -> Tuple[str, int]`**: Retorna a tupla `(host, port)` usada pelas chamadas de socket UDP.
- **`to_bytes() -> bytes`**: Serializa `host`, `port` e `object_id` em uma sequência binária com prefixo de tamanho (`!H{len}sHI`) para inclusão no cabeçalho da mensagem.
- **`from_bytes(data: bytes, offset: int = 0) -> Tuple[RemoteRef, int]`**: Lê os bytes a partir de `offset`, reconstrói a instância `RemoteRef` e retorna o novo deslocamento no buffer.

#### Classe `RRMessage`

Representa a estrutura formal da mensagem de requisição ou resposta (Figura 5.4).

- **`pack() -> bytes`**: Empacota `message_type`, `request_id`, `remote_reference`, `operation_id` e o tamanho/conteúdo de `arguments` em um único vetor de bytes pronto para envio via `sendto()`.
- **`unpack(raw_data: bytes) -> RRMessage`**: Faz o parsing inverso de um datagrama recebido via `recvfrom()`, extraindo cabeçalhos e payload.

#### Classe `RequestReplyClient`

Implementa o módulo de comunicação do cliente.

- **`__init__(timeout: float = 2.0, max_retries: int = 3)`**: Cria o socket UDP (`AF_INET`, `SOCK_DGRAM`), define o tempo limite de espera (`settimeout`) e inicializa o contador de `requestId`.
- **`_next_request_id() -> int`**: Incrementa o identificador sequencial aplicando módulo $2^{32}$ para realizar o _wrap-around_ seguro quando o limite de inteiro sem sinal de 32 bits é atingido.
- **`doOperation(s: RemoteRef, operationId: int, arguments: bytes) -> bytes`**: Primitiva principal do cliente (Figura 5.3). Empacota a requisição com um novo `requestId`, envia ao endereço de `s` e bloqueia aguardando a resposta. Valida se o `requestId` da resposta corresponde à chamada atual (descartando pacotes atrasados de chamadas antigas). Em caso de `socket.timeout`, retransmite até `max_retries` vezes antes de lançar `RemoteInvocationError`.
- **`close()`**: Libera o descritor do socket UDP do cliente.

#### Classe `RequestReplyServer`

Implementa o módulo de comunicação do servidor.

- **`__init__(host: str = "0.0.0.0", port: int = 5000)`**: Cria o socket UDP, associa-o à interface e porta especificadas (`bind`) e inicializa o dicionário `_history`.
- **`getRequest() -> Tuple[RRMessage, Tuple[str, int]]`**: Primitiva de recepção do servidor (Figura 5.3). Aguarda datagramas via `recvfrom()`, desempacota a `RRMessage` e verifica se o par `(client_addr, requestId)` já consta no `_history`. Se for duplicata, reenvia a resposta armazenada imediatamente e continua aguardando; caso contrário, salva o contexto da requisição ativa e a entrega à camada de serviço.
- **`sendReply(reply: bytes, clientHost: str, clientPort: int) -> None`**: Primitiva de resposta do servidor (Figura 5.3). Constrói uma `RRMessage` do tipo `MSG_TYPE_REPLY` copiando o `requestId` da requisição ativa, empacota em bytes, atualiza o `_history` do cliente e envia o datagrama via `sendto()`.
- **`close()`**: Libera o descritor do socket UDP do servidor.

---

## Como Testar o Protocolo

### Pré-requisitos

- Python 3.8 ou superior instalado (nenhuma biblioteca externa é necessária).

### Passo a Passo

1. **Clone o repositório:**
   ```bash
   git clone https://github.com/gustavodevid/colouris-request-reply.git/
   cd coulouris-request-reply
   ```
