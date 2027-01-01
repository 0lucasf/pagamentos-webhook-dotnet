using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.RateLimiting;
using PagamentosWebhook.Api;

var builder = WebApplication.CreateBuilder(args);

// Mesmas opções que o binding de JSON do ASP.NET Core usava
// (camelCase, case-insensitive), agora aplicadas ao corpo bruto já
// verificado pela assinatura HMAC.
var opcoesJsonWeb = new JsonSerializerOptions(JsonSerializerDefaults.Web);

// Limite de tamanho do corpo: webhook é payload pequeno.
builder.WebHost.ConfigureKestrel(opcoes =>
    opcoes.Limits.MaxRequestBodySize = 64 * 1024);

var connectionString = builder.Configuration.GetConnectionString("Pagamentos");
var segredoWebhook = builder.Configuration["WEBHOOK_SECRET"];

// Janela anti-replay da assinatura HMAC: requisição assinada há mais
// que isto (ou do futuro além disto) é recusada. 5 minutos é a
// tolerância usual dos provedores; ajustável por configuração.
var toleranciaAssinatura = TimeSpan.FromSeconds(
    ConfigInteira(builder.Configuration, "WEBHOOK_TOLERANCIA_SEGUNDOS", 300));

// Rate limit por IP nos endpoints de webhook: teto de requisições por
// minuto, para um cliente quebrado (ou um ataque) não martelar a API
// nem encher a fila. 120/min é folgado para provedor legítimo (que
// reenvia com backoff) e baixo o bastante para conter abuso.
var limitePorMinuto = ConfigInteira(
    builder.Configuration, "WEBHOOK_RATE_LIMIT_POR_MINUTO", 120);

builder.Services.AddRateLimiter(opcoes =>
{
    opcoes.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    opcoes.OnRejected = (contexto, _) =>
    {
        if (contexto.Lease.TryGetMetadata(
                MetadataName.RetryAfter, out var tentarEm))
            contexto.HttpContext.Response.Headers.RetryAfter =
                ((int)tentarEm.TotalSeconds).ToString();
        return ValueTask.CompletedTask;
    };
    opcoes.AddPolicy("webhooks", contexto =>
        RateLimitPartition.GetFixedWindowLimiter(
            // Sem IP (ex.: TestServer) todos caem na mesma partição.
            // Atrás de proxy reverso, configure ForwardedHeaders para
            // o limite ser por cliente real, não por proxy.
            contexto.Connection.RemoteIpAddress?.ToString() ?? "sem-ip",
            _ => new FixedWindowRateLimiterOptions
            {
                PermitLimit = limitePorMinuto,
                Window = TimeSpan.FromMinutes(1),
                QueueLimit = 0,
            }));
});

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

app.UseRateLimiter();

app.MapGet("/saude", () => Results.Ok(new { status = "ok" }));

app.MapPost("/webhooks/pagamentos", async (
    HttpRequest requisicao,
    IRepositorioEventos repositorio,
    FilaEventos fila,
    CancellationToken ct) =>
{
    // O corpo é lido bruto porque a assinatura HMAC é sobre os bytes
    // exatos recebidos; desserializar e re-serializar mudaria os bytes
    // e quebraria a verificação (e abriria brecha para payload
    // alterado passar como se fosse o assinado).
    using var memoria = new MemoryStream();
    await requisicao.Body.CopyToAsync(memoria, ct);
    var corpoBruto = memoria.ToArray();

    if (!string.IsNullOrEmpty(segredoWebhook) &&
        !AssinaturaWebhook.Valida(
            segredoWebhook,
            requisicao.Headers["X-Webhook-Timestamp"].ToString(),
            requisicao.Headers["X-Webhook-Signature"].ToString(),
            corpoBruto,
            DateTimeOffset.UtcNow,
            toleranciaAssinatura))
        return Results.Unauthorized();

    WebhookPagamento? payload;
    try
    {
        payload = JsonSerializer.Deserialize<WebhookPagamento>(
            corpoBruto, opcoesJsonWeb);
    }
    catch (JsonException)
    {
        payload = null;
    }
    if (payload is null)
        return Results.BadRequest(new
        {
            erros = new[] { "Corpo da requisição não é um JSON válido." },
        });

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
}).RequireRateLimiting("webhooks");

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
}).RequireRateLimiting("webhooks");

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

// Consulta (GET) não tem corpo para assinar: se WEBHOOK_SECRET
// estiver definido, exige o header X-Webhook-Secret (em produção ele
// é obrigatório — ver fail-fast na subida). O POST usa assinatura
// HMAC sobre o corpo bruto (ver AssinaturaWebhook), que é mais forte:
// o segredo em si nunca trafega e o payload não pode ser alterado.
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

// Configuração inteira positiva com padrão seguro: valor ausente,
// inválido ou <= 0 cai no padrão em vez de desligar a proteção.
static int ConfigInteira(IConfiguration configuracao, string chave, int padrao) =>
    int.TryParse(configuracao[chave], out var valor) && valor > 0
        ? valor
        : padrao;

// Permite os testes de integração subirem a API com WebApplicationFactory.
public partial class Program;
