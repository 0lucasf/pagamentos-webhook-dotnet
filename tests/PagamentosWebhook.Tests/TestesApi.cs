using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Xunit;

namespace PagamentosWebhook.Tests;

// Sem connection string configurada, a API usa o repositório em memória.
public class TestesApi : IClassFixture<WebApplicationFactory<Program>>
{
    private readonly HttpClient _cliente;

    public TestesApi(WebApplicationFactory<Program> fabrica)
    {
        _cliente = fabrica.CreateClient();
    }

    private static object Payload(string eventoId) => new
    {
        eventoId,
        tipo = "pagamento.aprovado",
        pagamentoId = "pag_789",
        valorCentavos = 25990,
        moeda = "BRL",
        ocorridoEm = "2026-12-30T12:00:00Z",
    };

    [Fact]
    public async Task WebhookValidoEhAceitoEProcessado()
    {
        var resposta = await _cliente.PostAsJsonAsync(
            "/webhooks/pagamentos", Payload("evt_api_1"), TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Accepted, resposta.StatusCode);

        // O processamento é assíncrono: consulta até concluir.
        string? status = null;
        for (var i = 0; i < 50 && status != "processado"; i++)
        {
            await Task.Delay(100, TestContext.Current.CancellationToken);
            var consulta = await _cliente.GetAsync("/webhooks/pagamentos/evt_api_1", TestContext.Current.CancellationToken);
            Assert.Equal(HttpStatusCode.OK, consulta.StatusCode);
            using var json = JsonDocument.Parse(await consulta.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
            status = json.RootElement.GetProperty("status").GetString();
        }

        Assert.Equal("processado", status);
    }

    [Fact]
    public async Task MesmoEventoDuasVezesNaoDuplica()
    {
        var primeira = await _cliente.PostAsJsonAsync(
            "/webhooks/pagamentos", Payload("evt_api_dup"), TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Accepted, primeira.StatusCode);

        var segunda = await _cliente.PostAsJsonAsync(
            "/webhooks/pagamentos", Payload("evt_api_dup"), TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.OK, segunda.StatusCode);

        using var json = JsonDocument.Parse(await segunda.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        Assert.True(json.RootElement.GetProperty("duplicado").GetBoolean());
    }

    [Fact]
    public async Task MesmoEventoComValorDiferenteRetorna409()
    {
        var primeira = await _cliente.PostAsJsonAsync(
            "/webhooks/pagamentos", Payload("evt_api_conflito"), TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Accepted, primeira.StatusCode);

        // Mesmo eventoId, valor divergente: não é replay idempotente,
        // é conflito e precisa ser sinalizado sem sobrescrever o original.
        var divergente = await _cliente.PostAsJsonAsync("/webhooks/pagamentos", new
        {
            eventoId = "evt_api_conflito",
            tipo = "pagamento.aprovado",
            pagamentoId = "pag_789",
            valorCentavos = 99999,
            moeda = "BRL",
            ocorridoEm = "2026-12-30T12:00:00Z",
        }, TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Conflict, divergente.StatusCode);

        using var json = JsonDocument.Parse(
            await divergente.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        Assert.True(json.RootElement.GetProperty("conflito").GetBoolean());
        Assert.Contains(
            "valorCentavos",
            json.RootElement.GetProperty("camposDivergentes")
                .EnumerateArray().Select(c => c.GetString()));

        var consulta = await _cliente.GetAsync(
            "/webhooks/pagamentos/evt_api_conflito", TestContext.Current.CancellationToken);
        using var salvo = JsonDocument.Parse(
            await consulta.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        Assert.Equal(25990, salvo.RootElement.GetProperty("valorCentavos").GetInt64());
    }

    [Fact]
    public async Task PayloadInvalidoRetorna400ComErros()
    {
        var resposta = await _cliente.PostAsJsonAsync("/webhooks/pagamentos", new
        {
            eventoId = "",
            tipo = "outro",
            pagamentoId = "",
            valorCentavos = 0,
            moeda = "USD",
        }, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.BadRequest, resposta.StatusCode);
        using var json = JsonDocument.Parse(await resposta.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        Assert.True(json.RootElement.GetProperty("erros").GetArrayLength() >= 4);
    }

    [Fact]
    public async Task EventoInexistenteRetorna404()
    {
        var resposta = await _cliente.GetAsync("/webhooks/pagamentos/evt_nao_existe", TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.NotFound, resposta.StatusCode);
    }

    [Fact]
    public async Task SaudeRespondeOk()
    {
        var resposta = await _cliente.GetAsync("/saude", TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.OK, resposta.StatusCode);
    }
}

public class TestesApiComSegredo
{
    private static WebApplicationFactory<Program> FabricaComSegredo() =>
        new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
            builder.UseSetting("WEBHOOK_SECRET", "segredo-de-teste"));

    private static object Payload() => new
    {
        eventoId = "evt_segredo_1",
        tipo = "pagamento.aprovado",
        pagamentoId = "pag_1",
        valorCentavos = 1000,
        moeda = "BRL",
        ocorridoEm = "2026-12-30T12:00:00Z",
    };

    [Fact]
    public async Task SemSegredoRetorna401()
    {
        using var fabrica = FabricaComSegredo();
        var cliente = fabrica.CreateClient();

        var resposta = await cliente.PostAsJsonAsync("/webhooks/pagamentos", Payload(), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Unauthorized, resposta.StatusCode);
    }

    [Fact]
    public async Task ConsultaSemSegredoRetorna401()
    {
        using var fabrica = FabricaComSegredo();
        var cliente = fabrica.CreateClient();

        var resposta = await cliente.GetAsync(
            "/webhooks/pagamentos/evt_segredo_1",
            TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Unauthorized, resposta.StatusCode);
    }

    [Fact]
    public async Task ConsultaComSegredoCorretoAceita()
    {
        using var fabrica = FabricaComSegredo();
        var cliente = fabrica.CreateClient();
        cliente.DefaultRequestHeaders.Add("X-Webhook-Secret", "segredo-de-teste");

        // A consulta (GET) segue autenticada pelo header de segredo;
        // o POST exige assinatura HMAC (ver TestesAssinatura). Evento
        // inexistente com segredo certo responde 404, não 401.
        var resposta = await cliente.GetAsync(
            "/webhooks/pagamentos/evt_segredo_1",
            TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.NotFound, resposta.StatusCode);
    }
}
