# CloudWalk — Maelstrom txn-rw-register

Implementação em Python, usando somente a biblioteca padrão, para o desafio `txn-rw-register`.

## Escopo

- **Level 1:** implementado — `init`, `init_ok`, `txn`, `txn_ok`, estado local em memória e operações sequenciais.
- **Level 2:** implementação inicial — replicação síncrona por mensagens `replicate` / `replicate_ok`, versões Lamport e desempate determinístico por `node_id`.
- **Level 3:** não implementado — a replicação aguarda confirmação de todos os peers; portanto, uma partição pode impedir a conclusão de escritas.
- **Level 4:** não implementado — não há protocolo de consenso/commit que forneça as garantias mais fortes sob partições.

A replicação de nível 2 foi concebida para topologia sem partições. Não deve ser apresentada como linearizável nem como tolerante a partições.

## Requisitos

- Python 3.10 ou superior.
- Maelstrom e dependências do próprio Maelstrom para executar os workloads oficiais.
- Nenhuma biblioteca Python de terceiros.

## Executar localmente

No PowerShell ou no Bash, a partir desta pasta:

```powershell
python main.py ou python.exe main.py
```

Execute o código abaixo, enviando a msg:
```
echo '{"src":"c1","dest":"n1","body":{"type":"init","msg_id":1,"node_id":"n1","node_ids":["n1"]}}' | python.exe main.py
```

Teste da aplicação no terminal

<img width="617" height="97" alt="image" src="https://github.com/user-attachments/assets/76b467ef-fab3-4eab-bd4a-5d3119a56c09" />

Testes unitários


<img width="794" height="278" alt="image" src="https://github.com/user-attachments/assets/bf638b01-b9f4-41ec-aa55-b55825ec676f" />


O programa lê mensagens JSON linha a linha pelo stdin e escreve respostas JSON pelo stdout. Para encerrar, use `Ctrl+Z` e Enter no PowerShell, ou `Ctrl+C`.

## Executar testes locais

```powershell
python -m unittest discover -s tests -v
```

Os testes locais verificam o registro LWW e um fluxo de protocolo de nó único. Eles **não substituem** os testes oficiais do Maelstrom.

## Executar com Maelstrom

O Maelstrom normalmente inicia um executável por nó. Em ambiente Unix, este script pode ser usado como launcher:

```sh
#!/bin/sh
exec python3 /absolute/path/to/cloudwalk-txn-rw-register/main.py
```

Salve como `run.sh`, torne executável (`chmod +x run.sh`) e passe o caminho absoluto para `--bin`:

```sh
./maelstrom test -w txn-rw-register --bin /absolute/path/to/run.sh --node-count 1 --time-limit 20 --rate 1000 --concurrency 2n --consistency-models read-uncommitted --availability total
```

Level 2:

```sh
./maelstrom test -w txn-rw-register --bin /absolute/path/to/run.sh --node-count 2 --concurrency 2n --time-limit 20 --rate 1000 --consistency-models read-uncommitted
```

Use os comandos e caminhos reais da instalação. Não foi presumido que Maelstrom esteja instalado.

## Decisões técnicas

1. **Registro em memória:** adequado ao escopo do desafio; não há persistência após reinício.
2. **Operações sequenciais:** preservam a ordem dentro de uma transação.
3. **Replicação por ACK:** uma escrita distribuída só avança para a próxima operação depois de receber confirmação de todos os peers.
4. **Idempotência:** aplicar a mesma versão mais de uma vez não altera o resultado.
5. **Reordenação:** cada valor recebe versão `(contador_lamport, node_id)`; a maior versão vence, com desempate determinístico.
6. **Fila de transações local:** uma transação por nó é processada por vez, simplificando a coordenação e evitando intercalar operações de duas transações locais.

## Limitações conhecidas

- Se um peer não responder, a transação que aguarda ACK fica bloqueada. Isso impede disponibilidade total durante partições.
- O processo usa estado volátil.
- A ordenação LWW resolve conflitos de forma determinística, mas não oferece, por si só, isolamento serializável ou linearizabilidade.
- Não há timeout, retry com backoff, recuperação de peer ou persistência.
- O protocolo de replicação é uma implementação inicial para explorar Level 2; precisa ser validado pelo workload oficial.
- Mensagens de entrada malformadas são registradas em stderr e ignoradas; não há resposta de erro do workload.

## Protocolo de saída

Apenas JSON de protocolo é enviado a stdout. Diagnósticos vão para stderr.
