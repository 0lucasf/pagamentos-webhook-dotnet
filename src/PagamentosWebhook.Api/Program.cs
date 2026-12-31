using System.Security.Cryptography;
using System.Text;
using PagamentosWebhook.Api;

var builder = WebApplication.CreateBuilder(args);

// Limite de tamanho do corpo: webhook é payload pequeno.
builder.WebHost.ConfigureKestrel(opcoes =>
    opcoes.Limits.MaxRequestBodySize = 64 * 1024);

var connectionString = builder.Configuration.GetConnectionString("Pagamentos");
var segredoWebhook = builder.Configuration["WEBHOOK_SECRET"];

// Produção segura é fail-fast: sem banco (persistência durável) ou
// sem segredo forte, a API não sobe — em vez de subir aceitando
// webhook sem autenticação e guardando evento só na memória.
if (builder.Environment.IsProduction())
{
    var problemas = new List<string>();
    if (string.IsNullOrWhiteSpace(connectionString))
        problemas.Add(
            "ConnectionStrings__Pagamentos é obrigatória em produção " +
            "(o repositório em memória perde os eventos ao reiniciar).");
    if (string.IsNullOrWhiteSpace(segredoWebhook) || segredoWebhook.Length < 16)
        problemas.Add(
            "WEBHOOK_SECRET é obrigatório em produção, com pelo menos " +
            "16 caracteres.");
    if (problemas.Count > 0)
        throw new InvalidOperationException(
            "Configuração de produção inválida: " + string.Join(" ", problemas));
}

if (!string.IsNullOrWhiteSpace(connectionString))
{
    var repositorio = new RepositorioPostgres(connectionString);
    builder.Services.AddSingleton<IRepositorioEventos>(repositorio);
    builder.Services.AddSingleton(repositorio);
}
else
{
    // Sem connection string (testes/desenvolvimento rápido), usa
    // memória. Produção nunca chega aqui: o fail-fast acima barra.
    builder.Services.AddSingleton<IRepositorioEventos, RepositorioMemoria>();
}

builder.Services.AddSingleton<FilaEventos>();
builder.Services.AddSingleton(sp =>
{
    var repositorio = sp.GetRequiredService<IRepositorioEventos>();
    return new ProcessadorEventos(repositorio, ConciliarAsync);

    // Conciliação SIMULADA: não atualiza pedido nenhum nem chama
    // provedor externo; o "efeito" é uma linha no ledger
    // efeitos_conciliacao, chaveada pelo eventoId. É esse ledger que
    // torna a repetição segura: se o processo cair depois do efeito
    // e antes de marcar processado, a nova tentativa encontra o
    // efeito já registrado e não duplica. Numa integração real, o
    // efeito externo (baixar o pedido, creditar saldo...) precisaria
    // da mesma disciplina: usar o eventoId como chave de idempotência
    // no sistema de destino, ou gravar efeito e evento na mesma
    // transação do mesmo banco.
    async Task ConciliarAsync(EventoPagamento evento, CancellationToken ct)
    {
        await Task.Delay(50, ct); // simula o trabalho de conciliação
        if (evento.ValorCentavos <= 0)
            throw new InvalidOperationException(
                "Valor do evento inválido para conciliação.");
        await repositorio.RegistrarEfeitoConciliacaoAsync(evento, ct);
    }
});
builder.Services.AddHostedService<ServicoProcessamento>();

var app = builder.Build();

if (app.Services.GetService<RepositorioPostgres>() is { } postgres)
{
    // Cria/migra o schema na subida. Se o banco estiver inacessível,
    // a API não sobe (fail-fast) em vez de aceitar webhook que não
    // consegue gravar.
    await postgres.GarantirSchemaAsync(CancellationToken.None);
}
else
{
    app.Logger.LogWarning(
        "Sem ConnectionStrings__Pagamentos: usando repositório em " +
        "memória. Os eventos somem ao reiniciar; não use assim fora " +
        "de desenvolvimento/testes.");
}
if (string.IsNullOrEmpty(segredoWebhook))
    app.Logger.LogWarning(
        "WEBHOOK_SECRET não definido: os endpoints de webhook estão " +
        "sem autenticação. Em produção isso é proibido (fail-fast).");

app.MapGet("/saude", () => Results.Ok(new { status = "ok" }));

app.MapPost("/webhooks/pagamentos", async (
    HttpRequest requisicao,
    WebhookPagamento payload,
    IRepositorioEventos repositorio,
    FilaEventos fila,
    CancellationToken ct) =>
{
    if (!SegredoValido(requisicao, segredoWebhook))
        return Results.Unauthorized();

    var erros = Validacao.Validar(payload);
    if (erros.Count > 0)
        return Results.BadRequest(new { erros });

    var evento = new EventoPagamento(
        EventoId: payload.EventoId!,
        Tipo: payload.Tipo!,
        PagamentoId: payload.PagamentoId!,
        ValorCentavos: payload.ValorCentavos,
        Moeda: payload.Moeda!.ToUpperInvariant(),
        // UTC + precisão de microssegundo: o mesmo instante vindo com
        // outro fuso, ou com fração além do microssegundo, é o mesmo
        // evento no replay — não um conflito.
        OcorridoEm: DatasUtc.Normalizar(payload.OcorridoEm!.Value),
        Status: StatusEvento.Recebido,
        Tentativas: 0,
        Erro: null,
        RecebidoEm: DatasUtc.Agora(),
        ProcessadoEm: null);

    var inserido = await repositorio.TentarInserirAsync(evento, ct);
    if (!inserido)
    {
        // Mesmo eventoId de novo. Replay idêntico é idempotência: devolve
        // o estado atual sem processar outra vez. Conteúdo divergente
        // (ex.: valor alterado) é conflito: sinaliza com 409 e mantém o
        // evento original intacto, em vez de fingir que é o mesmo evento.
        var existente = await repositorio.ObterAsync(evento.EventoId, ct);
        var divergentes = existente is null
            ? []
            : CamposDivergentes(existente, evento);
        if (divergentes.Count > 0)
        {
            return Results.Conflict(new
            {
                eventoId = evento.EventoId,
                duplicado = true,
                conflito = true,
                status = existente!.Status,
                camposDivergentes = divergentes,
            });
        }
        return Results.Ok(new
        {
            eventoId = evento.EventoId,
            duplicado = true,
            status = existente?.Status,
        });
    }

    // O evento já está gravado (inbox durável): enfileirar aqui é só
    // para processar já. Se esta instância cair antes de processar, a
    // varredura periódica de qualquer instância encontra o evento
    // devido no banco.
    fila.TentarEnfileirar(evento.EventoId);
    return Results.Accepted(
        $"/webhooks/pagamentos/{evento.EventoId}",
        new { eventoId = evento.EventoId, duplicado = false, status = evento.Status });
});

app.MapGet("/webhooks/pagamentos/{eventoId}", async (
    HttpRequest requisicao,
    string eventoId,
    IRepositorioEventos repositorio,
    CancellationToken ct) =>
{
    if (!SegredoValido(requisicao, segredoWebhook))
        return Results.Unauthorized();

    var evento = await repositorio.ObterAsync(eventoId, ct);
    return evento is null ? Results.NotFound() : Results.Ok(evento);
});

app.Run();

// Campos do payload que precisam ser iguais num replay do mesmo eventoId.
static List<string> CamposDivergentes(EventoPagamento existente, EventoPagamento novo)
{
    var divergentes = new List<string>();
    if (existente.Tipo != novo.Tipo) divergentes.Add("tipo");
    if (existente.PagamentoId != novo.PagamentoId) divergentes.Add("pagamentoId");
    if (existente.ValorCentavos != novo.ValorCentavos) divergentes.Add("valorCentavos");
    if (existente.Moeda != novo.Moeda) divergentes.Add("moeda");
    if (DatasUtc.Normalizar(existente.OcorridoEm) !=
        DatasUtc.Normalizar(novo.OcorridoEm))
        divergentes.Add("ocorridoEm");
    return divergentes;
}

// Se WEBHOOK_SECRET estiver definido, exige o header X-Webhook-Secret
// (em produção ele é obrigatório — ver fail-fast na subida).
// Comparação em tempo constante para não vazar o segredo por timing.
static bool SegredoValido(HttpRequest requisicao, string? esperado)
{
    if (string.IsNullOrEmpty(esperado))
        return true;

    var recebido = requisicao.Headers["X-Webhook-Secret"].ToString();
    return CryptographicOperations.FixedTimeEquals(
        Encoding.UTF8.GetBytes(recebido),
        Encoding.UTF8.GetBytes(esperado));
}

// Permite os testes de integração subirem a API com WebApplicationFactory.
public partial class Program;
