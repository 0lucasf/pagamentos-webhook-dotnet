# pagamentos-webhook-dotnet

API em C#/.NET 8 que recebe webhooks de pagamento, guarda cada evento no
PostgreSQL e processa em segundo plano, sem processar o mesmo evento
duas vezes — inclusive com várias instâncias rodando ao mesmo tempo e
com reinicializações no meio do caminho.

Provedores de pagamento reenviam o mesmo webhook quando não recebem
resposta a tempo. Por isso o `eventoId` é a chave primária da tabela:
se o mesmo evento chegar de novo, a API responde que é duplicado e
não processa outra vez. Se o mesmo `eventoId` chegar com conteúdo
divergente (por exemplo, valor alterado), a resposta é `409` com os
campos divergentes, e o evento original fica intacto. O mesmo instante
vindo com outro fuso horário, ou com fração de segundo além da
precisão do banco, é replay idempotente — não conflito: as datas são
normalizadas para UTC com precisão de microssegundo (a do
`TIMESTAMPTZ`) na entrada.

## Como funciona

A tabela de eventos é também a fila durável (padrão inbox): o evento
só é aceito (`202`) depois de gravado. A fila em memória de cada
processo é só um acelerador; a recuperação não depende dela.

1. `POST /webhooks/pagamentos` valida o payload, normaliza a data e
   grava o evento com status `recebido`. Responde `202` na hora.
2. Um serviço em segundo plano varre o banco a cada 2 segundos atrás
   de eventos devidos e os enfileira neste processo. A varredura é a
   recuperação durável: cobre reinício, evento gravado mas não
   enfileirado (queda entre gravar e enfileirar), nova tentativa
   vencida e locação expirada de outra instância.
3. Para processar, a instância reivindica o evento com uma locação
   (lease): transição atômica para `processando` com dono e
   expiração, usando o relógio do banco. Só uma instância vence.
   Uma instância recém-subida **não** reabre evento com locação
   válida de outra — só assume depois que a locação expira (queda ou
   trava da dona). Durante a conciliação, um heartbeat renova a
   locação; se a posse for perdida, a conciliação é cancelada.
4. Concluir ou registrar falha exige ser o dono da locação
   (fencing): uma instância antiga que acorda tarde não sobrescreve
   o resultado de quem assumiu o evento.
5. Se a conciliação falhar, a tentativa é registrada e a próxima fica
   agendada no banco (`proxima_tentativa_em`, backoff exponencial de
   2 s até 60 s). Depois de 3 tentativas, o status vira `falhou`.
   O backoff gravado sobrevive a reinício e vale para todas as
   instâncias.
6. Desligamento gracioso no meio do processamento devolve o evento
   para `recebido` na hora; queda dura é coberta pela expiração da
   locação (30 s, renovada pelo heartbeat).
7. `GET /webhooks/pagamentos/{eventoId}` mostra o estado do evento,
   incluindo dono/expiração da locação e próxima tentativa.

Não há uma tabela de outbox separada porque não há um segundo sistema
para alimentar: o próprio evento gravado é o trabalho pendente, e a
varredura com locação é o mecanismo de entrega. Um outbox faria
sentido se o efeito fosse publicar numa fila externa a partir de uma
transação de negócio maior.

## Conciliação simulada × real

A conciliação deste projeto é **simulada**: ela não atualiza pedido
nenhum, não credita saldo e não chama provedor externo. O "efeito" é
uma linha na tabela `efeitos_conciliacao`, chaveada pelo `eventoId`.
É esse ledger que torna a repetição segura: se o processo cair depois
do efeito e antes de marcar `processado`, a nova tentativa encontra o
efeito já registrado e não duplica.

Numa integração real, o efeito externo precisaria da mesma disciplina
de idempotência: usar o `eventoId` como chave de idempotência no
sistema de destino, ou gravar efeito e evento na mesma transação do
mesmo banco. Locação + fencing impedem duas instâncias de concluírem
o mesmo evento, mas nenhum lease, sozinho, torna um efeito externo
exactly-once — a conciliação pode ser chamada mais de uma vez para o
mesmo evento e precisa tolerar isso.

## Rodando

Pré-requisitos: .NET 8 SDK e PostgreSQL (ou Docker para o banco).

```bash
docker compose up -d

export ConnectionStrings__Pagamentos="Host=localhost;Port=5432;Database=pagamentos;Username=pagamentos;Password=<senha-do-compose>"
export WEBHOOK_SECRET="<um-segredo-com-16-ou-mais-caracteres>"
dotnet run --project src/PagamentosWebhook.Api
```

As tabelas são criadas/migradas na subida da API (o schema também está
em `db/schema.sql`, e aplicar de novo é seguro). Se o banco estiver
inacessível na subida, a API não sobe, em vez de aceitar webhook que
não consegue gravar.

### Produção: fail-fast

Com `ASPNETCORE_ENVIRONMENT=Production`, a API **não sobe** sem:

- `ConnectionStrings__Pagamentos` (persistência durável; o
  repositório em memória é só para desenvolvimento/testes e perde os
  eventos ao reiniciar), e
- `WEBHOOK_SECRET` com pelo menos 16 caracteres. Com o segredo
  definido, o `POST` exige assinatura HMAC (abaixo) e a consulta
  (`GET`) exige o header `X-Webhook-Secret` com o mesmo valor
  (comparação em tempo constante).

Fora de produção, rodar sem banco e/ou sem segredo é permitido para
testar rápido, mas a API registra um aviso bem visível nos dois casos.

## Autenticação do webhook (HMAC) e rate limit

Com `WEBHOOK_SECRET` definido (obrigatório em produção), o `POST`
exige assinatura HMAC-SHA256 no padrão dos provedores reais:

- `X-Webhook-Timestamp`: instante do envio, em segundos Unix;
- `X-Webhook-Signature`: `sha256=<hex>`, o HMAC (chave =
  `WEBHOOK_SECRET`) sobre `"{timestamp}.{corpo bruto}"`.

Assinar o corpo bruto significa que alterar qualquer campo depois de
assinar invalida a assinatura, e o segredo em si nunca trafega. A
comparação é em tempo constante. O timestamp assinado limita o
replay: requisição capturada e reenviada fora da janela de tolerância
(5 minutos por padrão, `WEBHOOK_TOLERANCIA_SEGUNDOS`) é recusada com
`401`, mesmo com a assinatura correta. Dentro da janela, o reenvio do
mesmo evento é o retry legítimo do provedor: a idempotência do
`eventoId` responde `duplicado: true` sem processar de novo.

A consulta (`GET /webhooks/pagamentos/{eventoId}`) não tem corpo para
assinar, então segue com o header `X-Webhook-Secret`.

Os dois endpoints têm rate limit por IP: 120 requisições por minuto
por padrão (`WEBHOOK_RATE_LIMIT_POR_MINUTO`), respondendo `429` com
`Retry-After` ao passar. Atrás de proxy reverso, configure
`ForwardedHeaders` para o limite contar o cliente real, não o proxy.

Sem `WEBHOOK_SECRET` (só desenvolvimento/testes; produção é
fail-fast), os endpoints ficam sem autenticação e a API registra um
aviso bem visível na subida. O rate limit vale mesmo assim.

## Exemplo

```bash
CORPO='{"eventoId":"evt_123","tipo":"pagamento.aprovado","pagamentoId":"pag_456","valorCentavos":25990,"moeda":"BRL","ocorridoEm":"2026-12-30T12:00:00Z"}'
TS=$(date +%s)
ASSINATURA=$(printf '%s.%s' "$TS" "$CORPO" \
  | openssl dgst -sha256 -hmac "$WEBHOOK_SECRET" | awk '{print $2}')

curl -X POST http://localhost:5000/webhooks/pagamentos \
  -H 'Content-Type: application/json' \
  -H "X-Webhook-Timestamp: $TS" \
  -H "X-Webhook-Signature: sha256=$ASSINATURA" \
  -d "$CORPO"
# 202 {"eventoId":"evt_123","duplicado":false,"status":"recebido"}

# Reenviando o mesmo evento (com timestamp e assinatura novos):
# 200 {"eventoId":"evt_123","duplicado":true,"status":"processado"}

curl -H "X-Webhook-Secret: $WEBHOOK_SECRET" \
  http://localhost:5000/webhooks/pagamentos/evt_123
```

Tipos aceitos: `pagamento.aprovado`, `pagamento.recusado` e
`pagamento.estornado`. Payload inválido retorna `400` com a lista de
erros. `ocorridoEm` precisa estar entre 2000 e 2100 (janela de
sanidade).

## Testes

```bash
dotnet run --project tests/PagamentosWebhook.Tests

# Com PostgreSQL real (os 7 testes de banco rodam junto; sem a
# variável, eles são pulados explicitamente, nunca fingem rodar):
TEST_POSTGRES_CONNECTION="Host=localhost;Port=5432;Database=pagamentos_test;Username=pagamentos;Password=<senha>" \
  dotnet run --project tests/PagamentosWebhook.Tests
```

56 testes: validação do payload, API inteira (aceite, idempotência,
`409` de payload divergente, replay do mesmo instante com outro fuso,
`400`, `404`, segredo na consulta), assinatura HMAC (válida aceita,
segredo errado/corpo alterado/sem headers recusados, segredo em
header não substitui assinatura no POST, timestamp fora da janela
recusado, replay dentro da janela como duplicado sem reprocessar,
rate limit `429` com `Retry-After`), processamento com
sucesso/falha/backoff,
8 instâncias simultâneas conciliando uma vez só, locação válida não
roubada por instância recém-subida, heartbeat em conciliação longa,
fencing do dono antigo, interrupção liberando o evento, queda dura
recuperando após a locação expirar, falha de comunicação ao marcar
processado reprocessando sem duplicar o efeito, varredura recuperando
evento gravado sem enfileirar e sobrevivendo a banco fora do ar,
fail-fast de produção, e — contra PostgreSQL 16 real, também na CI —
precisão de data do `TIMESTAMPTZ`, reivindicação concorrente entre
conexões, locação/backoff/efeito idempotente no banco e migração de
tabela antiga sem as colunas de locação.

## Estrutura

- `src/PagamentosWebhook.Api/Program.cs` — endpoints, rate limit,
  fail-fast de produção e a conciliação simulada (ledger de efeitos)
- `src/PagamentosWebhook.Api/Assinatura.cs` — verificação da
  assinatura HMAC sobre o corpo bruto + janela anti-replay
- `src/PagamentosWebhook.Api/Validacao.cs` — regras do payload
- `src/PagamentosWebhook.Api/Modelos.cs` — modelos e normalização de
  datas UTC/microssegundo
- `src/PagamentosWebhook.Api/Repositorio.cs` — PostgreSQL (SQL
  parametrizado, locação/fencing/backoff) e implementação em memória
  para testes, com a mesma semântica
- `src/PagamentosWebhook.Api/Processamento.cs` — fila aceleradora,
  processador com locação/heartbeat e varredura de recuperação
- `tests/PagamentosWebhook.Tests/` — testes xUnit (memória, API e
  PostgreSQL real)
- `db/schema.sql` — schema aplicável manualmente (idempotente)

## Limitações honestas

- A conciliação é simulada (ver acima). Sem um destino real com chave
  de idempotência, não existe exactly-once de efeito externo — o que
  existe é: evento nunca se perde, nunca é concluído por duas
  instâncias, e o efeito registrado é único por evento.
- A autenticação do `POST` é assinatura HMAC com um único segredo
  compartilhado: não há rotação com dois segredos simultâneos nem
  assinatura assimétrica. Trocar o segredo exige combinar a troca com
  quem envia. A consulta (`GET`) usa o segredo em header, que é mais
  fraco que assinatura — ela só lê o estado do evento, mas trate o
  segredo como credencial mesmo assim.
- O anti-replay é janela de timestamp + idempotência do `eventoId`,
  sem registro de nonces: dentro da janela de 5 minutos, o mesmo
  pedido pode ser reenviado e recebe a resposta de duplicado (sem
  reprocessar). É o comportamento esperado para retry de provedor,
  mas não é uma prova de que cada requisição é única.
- O rate limit é por IP e em memória, por instância: com várias
  instâncias, o teto efetivo é o limite vezes o número de instâncias,
  e atrás de proxy sem `ForwardedHeaders` todos os clientes dividem
  o mesmo balde.
- A varredura a cada 2 segundos põe um teto de latência na
  recuperação e nas novas tentativas (o caminho normal, enfileirado
  na chegada, não espera a varredura). Num volume muito maior, o
  passo seguinte seria `LISTEN/NOTIFY` ou uma fila externa.
- Evento em `falhou` (3 tentativas) precisa de intervenção manual:
  não há tela nem endpoint de reprocessamento/DLQ.
- Linhas antigas em `processando` sem locação (de antes desta
  versão) são tratadas como interrompidas e podem ser assumidas na
  subida. Num deploy com instâncias da versão antiga ainda rodando,
  pare as antigas antes de subir as novas.
- A locação usa o relógio do banco, então dessincronia entre
  instâncias não quebra a posse; mas uma pausa longa do processo
  (GC, suspensão da máquina) além da locação faz outra instância
  assumir — o fencing e o efeito idempotente são a proteção, não a
  locação sozinha.
