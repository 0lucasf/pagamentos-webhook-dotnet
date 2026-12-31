using System.Security.Cryptography;
using System.Text;
using PagamentosWebhook.Api;

var builder = WebApplication.CreateBuilder(args);

// Limite de tamanho do corpo: webhook é payload pequeno.
builder.WebHost.ConfigureKestrel(opcoes =>
    opcoes.Limits.MaxRequestBodySize = 64 * 1024);

var connectionString = builder.Configuration.GetConnectionString("Pagamentos");
if (!string.IsNullOrWhiteSpace(connectionString))
{
    var repositorio = new RepositorioPostgres(connectionString);
    builder.Services.AddSingleton<IRepositorioEventos>(repositorio);
    builder.Services.AddSingleton(repositorio);
}
else
{
    // Sem connection string (testes/desenvolvimento rápido), usa memória.
    // Em uso real, defina ConnectionStrings__Pagamentos.
    builder.Services.AddSingleton<IRepositorioEventos, RepositorioMemoria>();
}

builder.Services.AddSingleton<FilaEventos>();
builder.Services.AddSingleton(sp => new ProcessadorEventos(
    sp.GetRequiredService<IRepositorioEventos>(),
    ConciliarAsync));
builder.Services.AddHostedService<ServicoProcessamento>();

var app = builder.Build();

// Cria a tabela se ainda não existir (equivalente a db/schema.sql).
if (app.Services.GetService<RepositorioPostgres>() is { } postgres)
    await postgres.GarantirSchemaAsync(CancellationToken.None);

app.MapGet("/saude", () => Results.Ok(new { status = "ok" }));

app.MapPost("/webhooks/pagamentos", async (
    HttpRequest requisicao,
    WebhookPagamento payload,
    IRepositorioEventos repositorio,
    FilaEventos fila,
    IConfiguration configuracao,
    CancellationToken ct) =>
{
    if (!SegredoValido(requisicao, configuracao))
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
        OcorridoEm: payload.OcorridoEm!.Value,
        Status: StatusEvento.Recebido,
        Tentativas: 0,
        Erro: null,
        RecebidoEm: DateTimeOffset.UtcNow,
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

    await fila.EnfileirarAsync(evento.EventoId, ct);
    return Results.Accepted(
        $"/webhooks/pagamentos/{evento.EventoId}",
        new { eventoId = evento.EventoId, duplicado = false, status = evento.Status });
});

app.MapGet("/webhooks/pagamentos/{eventoId}", async (
    HttpRequest requisicao,
    string eventoId,
    IRepositorioEventos repositorio,
    IConfiguration configuracao,
    CancellationToken ct) =>
{
    if (!SegredoValido(requisicao, configuracao))
        return Results.Unauthorized();

    var evento = await repositorio.ObterAsync(eventoId, ct);
    return evento is null ? Results.NotFound() : Results.Ok(evento);
});

app.Run();

// Conciliação do evento. Num sistema real, aqui entraria a atualização
// do pedido/pagamento no banco da loja. Neste projeto, a conciliação
// confere a coerência do evento e registra em log.
static async Task ConciliarAsync(EventoPagamento evento, CancellationToken ct)
{
    await Task.Delay(50, ct); // simula o trabalho de conciliação
    if (evento.ValorCentavos <= 0)
        throw new InvalidOperationException("Valor do evento inválido para conciliação.");
}

// Campos do payload que precisam ser iguais num replay do mesmo eventoId.
static List<string> CamposDivergentes(EventoPagamento existente, EventoPagamento novo)
{
    var divergentes = new List<string>();
    if (existente.Tipo != novo.Tipo) divergentes.Add("tipo");
    if (existente.PagamentoId != novo.PagamentoId) divergentes.Add("pagamentoId");
    if (existente.ValorCentavos != novo.ValorCentavos) divergentes.Add("valorCentavos");
    if (existente.Moeda != novo.Moeda) divergentes.Add("moeda");
    if (existente.OcorridoEm != novo.OcorridoEm) divergentes.Add("ocorridoEm");
    return divergentes;
}

// Se WEBHOOK_SECRET estiver definido, exige o header X-Webhook-Secret.
// Comparação em tempo constante para não vazar o segredo por timing.
static bool SegredoValido(HttpRequest requisicao, IConfiguration configuracao)
{
    var esperado = configuracao["WEBHOOK_SECRET"];
    if (string.IsNullOrEmpty(esperado))
        return true;

    var recebido = requisicao.Headers["X-Webhook-Secret"].ToString();
    return CryptographicOperations.FixedTimeEquals(
        Encoding.UTF8.GetBytes(recebido),
        Encoding.UTF8.GetBytes(esperado));
}

// Permite os testes de integração subirem a API com WebApplicationFactory.
public partial class Program;
