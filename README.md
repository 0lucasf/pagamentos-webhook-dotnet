# pagamentos-webhook-dotnet

API em C#/.NET 8 que recebe webhooks de pagamento, guarda cada evento no
PostgreSQL e processa em segundo plano, sem processar o mesmo evento
duas vezes.

Provedores de pagamento reenviam o mesmo webhook quando não recebem
resposta a tempo. Por isso o `eventoId` é a chave primária da tabela:
se o mesmo evento chegar de novo, a API responde que é duplicado e
não enfileira outra vez. Se o mesmo `eventoId` chegar com conteúdo
divergente (por exemplo, valor alterado), a resposta é `409` com os
campos divergentes, e o evento original fica intacto.

## Como funciona

1. `POST /webhooks/pagamentos` valida o payload e grava o evento com
   status `recebido`. Responde `202` na hora, sem esperar o processamento.
2. Um serviço em segundo plano tira o evento da fila e o reivindica
   com uma transição atômica de `recebido` para `processando` (só um
   processador vence, mesmo com dois simultâneos), faz a conciliação e
   marca `processado`.
3. Se a conciliação falhar, a tentativa é registrada e o evento volta
   para a fila. Depois de 3 tentativas, o status vira `falhou`.
4. Se a API reiniciar, os eventos que ficaram `recebido` ou
   `processando` no banco são reenfileirados na subida.
5. `GET /webhooks/pagamentos/{eventoId}` mostra o estado do evento.

## Rodando

Pré-requisitos: .NET 8 SDK e PostgreSQL (ou Docker para o banco).

```bash
docker compose up -d

export ConnectionStrings__Pagamentos="Host=localhost;Port=5432;Database=pagamentos;Username=pagamentos;Password=pagamentos"
dotnet run --project src/PagamentosWebhook.Api
```

A tabela é criada na subida da API (o schema também está em
`db/schema.sql`).

Sem a connection string, a API usa um repositório em memória — serve
para testar rápido, mas os eventos somem ao reiniciar.

### Segredo do webhook (opcional)

Definindo `WEBHOOK_SECRET`, a API exige o header `X-Webhook-Secret`
com o mesmo valor nas chamadas de webhook:

```bash
export WEBHOOK_SECRET="um-segredo-qualquer"
```

## Exemplo

```bash
curl -X POST http://localhost:5000/webhooks/pagamentos \
  -H 'Content-Type: application/json' \
  -d '{
    "eventoId": "evt_123",
    "tipo": "pagamento.aprovado",
    "pagamentoId": "pag_456",
    "valorCentavos": 25990,
    "moeda": "BRL",
    "ocorridoEm": "2026-12-30T12:00:00Z"
  }'
# 202 {"eventoId":"evt_123","duplicado":false,"status":"recebido"}

# Reenviando o mesmo evento:
# 200 {"eventoId":"evt_123","duplicado":true,"status":"processado"}

curl http://localhost:5000/webhooks/pagamentos/evt_123
```

Tipos aceitos: `pagamento.aprovado`, `pagamento.recusado` e
`pagamento.estornado`. Payload inválido retorna `400` com a lista de
erros.

## Testes

```bash
dotnet run --project tests/PagamentosWebhook.Tests
```

23 testes: validação do payload, processamento com sucesso, falha com
nova tentativa, falha definitiva, inserção duplicada, conflito de
payload divergente (`409`), dois processadores simultâneos conciliando
uma vez só, reabertura de evento interrompido e a API inteira (aceite,
idempotência, `400`, `404`, segredo e consulta de status).
Os testes usam o repositório em memória; o caminho com PostgreSQL foi
verificado manualmente contra um PostgreSQL 16 local.

## Estrutura

- `src/PagamentosWebhook.Api/Program.cs` — endpoints e configuração
- `src/PagamentosWebhook.Api/Validacao.cs` — regras do payload
- `src/PagamentosWebhook.Api/Repositorio.cs` — PostgreSQL (SQL
  parametrizado) e implementação em memória para testes
- `src/PagamentosWebhook.Api/Processamento.cs` — fila, processador com
  tentativas e serviço em segundo plano
- `tests/PagamentosWebhook.Tests/` — testes xUnit

## Limitações

- A fila é em memória (`Channel`): a recuperação após reinício depende
  dos eventos pendentes gravados no banco. Num sistema maior, o passo
  seguinte seria uma fila externa (RabbitMQ, Kafka) ou uma tabela de
  outbox.
- A conciliação é simulada: confere o evento e registra o resultado.
  Num sistema real, ela atualizaria o pedido/pagamento da loja.
- A reivindicação atômica impede dois processadores de conciliar o
  mesmo evento, mas a fila continua em memória num único processo:
  com várias instâncias, o passo seguinte seria uma fila externa ou
  outbox, e a reabertura de eventos interrompidos na subida pressupõe
  uma instância só (outra instância poderia estar processando).
