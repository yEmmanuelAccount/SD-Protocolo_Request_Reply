# Protocolo Request-Reply em Python sobre UDP

Implementacao didatica das primitivas de requisicao e resposta descritas na secao 5.2 de Coulouris et al. O cliente envia uma requisicao UDP e aguarda uma resposta correspondente. Em caso de timeout, retransmite a mesma mensagem com o mesmo `requestId`. O servidor mantem um historico em memoria para evitar reexecutar requisicoes repetidas enquanto estiver em execucao.

## Arquivos

- `protocolo_rr.py`: empacotamento, cliente UDP, servidor e operacao de exemplo.
- `teste_protocolo.py`: testes automatizados do formato, operacao, duplicatas e timeout.

## Formato da mensagem

O cabecalho usa `struct` com o formato `!IIIHI` em ordem de bytes de rede (big-endian):

| Campo | Codificacao | Descricao |
| --- | --- | --- |
| `messageType` | inteiro sem sinal de 32 bits | `0` para Request; `1` para Reply. |
| `requestId` | inteiro sem sinal de 32 bits | Identificador ecoado na resposta. |
| `operationId` | inteiro sem sinal de 32 bits | Codigo da operacao solicitada. |
| tamanho de `remoteReference` | inteiro sem sinal de 16 bits | Comprimento, em bytes, da referencia UTF-8 seguinte. |
| tamanho de `arguments` | inteiro sem sinal de 32 bits | Comprimento, em bytes, dos argumentos/resultados seguintes. |
| `remoteReference` | UTF-8 | Referencia textual do endpoint remoto, por exemplo `127.0.0.1:6789`. |
| `arguments` | bytes | Argumentos na requisicao ou resultado na resposta. |

O cabecalho tem 18 bytes. A implementacao rejeita datagramas cujo tamanho nao corresponda aos comprimentos declarados. O tamanho total  limitado ao maximo de um datagrama UDP (65507 bytes neste codigo); isso nao garante que a rede consiga transportar datagramas grandes sem fragmentacao ou perda.

## API implementada

### Funcoes de empacotamento

- `empacotar_mensagem(msg_type, request_id, remote_ref, operation_id, arguments) -> bytes`: valida campos e comprimentos, codifica a referencia em UTF-8 e concatena cabecalho, referencia e argumentos.
- `desempacotar_mensagem(data) -> dict`: valida tamanho, tipo e codificacao da referencia; retorna os campos como dicionario. Pacotes invalidos geram `ValueError`.

### `RequestReplyClient`

- `__init__(timeout=1.0, max_retries=3)`: cria socket UDP, configura timeout e numero de envios. `timeout` deve ser positivo e `max_retries` pelo menos 1.
- `doOperation(remote_ref, operation_id, arguments) -> bytes`: recebe `remote_ref` como tupla `(host, porta)`, gera `requestId`, envia a requisicao e aguarda uma resposta do endpoint esperado com tipo, ID, referencia e operacao correspondentes. Reenvia a requisicao em timeout ou `ConnectionResetError`; ao esgotar tentativas, lanca `TimeoutError`.
- `close()`: fecha o socket do cliente.

### `RequestReplyServer`

- `__init__(host="127.0.0.1", port=6789)`: cria e associa o socket UDP. A porta `0` permite ao sistema escolher uma porta livre; o endereco efetivo fica em `addr`.
- `getRequest() -> tuple[dict, tuple[str, int]]`: aguarda e decodifica um datagrama valido, ignorando pacotes malformados, e retorna a mensagem e o endpoint do cliente.
- `sendReply(reply_bytes, client_host, client_port, request_id, remote_ref, op_id)`: monta uma mensagem `Reply` e a envia ao endpoint do cliente.
- `_executar_operacao(operation_id, arguments) -> bytes`: decodifica argumentos JSON UTF-8; a operacao `1` soma os inteiros `a` e `b`. Operacoes desconhecidas ou parametros invalidos retornam JSON com campo `erro`.
- `serve_forever()`: processa requisicoes. Para cada endpoint de cliente, mantem respostas indexadas por `requestId`; duplicatas com a mesma referencia e operacao recebem a resposta armazenada sem nova execucao. Reutilizacao do ID com referencia/operacao diferentes  e descartada.
- `shutdown()`: encerra o atendimento e fecha o socket.

O historico e mantido somente em memoria e cresce durante a vida do servidor. A identidade usada e o par `(IP, porta)` observado no socket. Isso demonstra filtragem de duplicatas no processo ativo, mas nao oferece persistencia apos reinicio nem identidade de cliente autenticada.

## Como executar

Requer Python 3.10 ou superior e usa apenas bibliotecas padrao. Para rodar a suite de testes na pasta do projeto:

```bash
python teste_protocolo.py -v
```

Os testes cobrem empacotamento/desempacotamento, validacao de campos e pacotes truncados, soma, erros de parametros, JSON malformado e operacao desconhecida, duplicatas inclusive apos requisicoes posteriores, retransmissao real do cliente e timeout sem servidor. A suite tambem exercita envio e recepcao de respostas pela integracao cliente-servidor. No Windows, o timeout contempla ConnectionResetError que pode ocorrer quando a porta UDP esta fechada.
