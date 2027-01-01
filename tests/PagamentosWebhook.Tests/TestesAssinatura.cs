using System.Net;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Xunit;

namespace PagamentosWebhook.Tests;

/// <summary>
/// Autenticação do webhook por assinatura HMAC-SHA256 sobre
/// "{timestamp}.{corpo bruto}" + janela anti-replay, e rate limit.
/// </summary>
public class TestesAssinatura
{
    private const string Segredo = "segredo-de-teste-assinatura";

    private static WebApplicationFactory<Program> Fabrica(
        params (string Chave, string Valor)[] configuracoes) =>
        new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
        {
            builder.UseSetting("WEBHOOK_SECRET", Segredo);
            foreach (var (chave, valor) in configuracoes)
                builder.UseSetting(chave, valor);
        });

    private static string Corpo(string eventoId) =>
        $$"""
        {"eventoId":"{{eventoId}}","tipo":"pagamento.aprovado","pagamentoId":"pag_1","valorCentavos":1000,"moeda":"BRL","ocorridoEm":"2026-12-30T12:00:00Z"}
        """;

    private static string Assinar(string segredo, long timestamp, string corpo)
    {
        var dados = Encoding.UTF8.GetBytes($"{timestamp}.{corpo}");
        var hmac = HMACSHA256.HashData(Encoding.UTF8.GetBytes(segredo), dados);
        return "sha256=" + Convert.ToHexString(hmac).ToLowerInvariant();
    }

    private static HttpRequestMessage PedidoAssinado(
        string corpo, long? timestamp = null, string segredo = Segredo)
    {
        var ts = timestamp ?? DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        var pedido = new HttpRequestMessage(HttpMethod.Post, "/webhooks/pagamentos")
        {
            Content = new StringContent(corpo, Encoding.UTF8, "application/json"),
        };
        pedido.Headers.Add("X-Webhook-Timestamp", ts.ToString());
        pedido.Headers.Add("X-Webhook-Signature", Assinar(segredo, ts, corpo));
        return pedido;
    }

    [Fact]
    public async Task AssinaturaValidaEhAceita()
    {
        using var fabrica = Fabrica();
        var cliente = fabrica.CreateClient();

        var resposta = await cliente.SendAsync(
            PedidoAssinado(Corpo("evt_assinatura_ok")),
            TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Accepted, resposta.StatusCode);
    }

    [Fact]
    public async Task AssinaturaComSegredoErradoEhRecusada()
    {
        using var fabrica = Fabrica();
        var cliente = fabrica.CreateClient();

        var resposta = await cliente.SendAsync(
            PedidoAssinado(Corpo("evt_assinatura_errada"), segredo: "outro-segredo"),
            TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Unauthorized, resposta.StatusCode);
    }

    [Fact]
    public async Task CorpoAlteradoDepoisDeAssinarEhRecusado()
    {
        using var fabrica = Fabrica();
        var cliente = fabrica.CreateClient();

        // Assina o corpo original e troca o valor no envio: a
        // assinatura é sobre o corpo bruto, então não confere mais.
        var pedido = PedidoAssinado(Corpo("evt_corpo_alterado"));
        pedido.Content = new StringContent(
            Corpo("evt_corpo_alterado").Replace("1000", "999999"),
            Encoding.UTF8, "application/json");

        var resposta = await cliente.SendAsync(
            pedido, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Unauthorized, resposta.StatusCode);
    }

    [Fact]
    public async Task SemHeadersDeAssinaturaEhRecusado()
    {
        using var fabrica = Fabrica();
        var cliente = fabrica.CreateClient();

        var resposta = await cliente.PostAsync(
            "/webhooks/pagamentos",
            new StringContent(
                Corpo("evt_sem_assinatura"), Encoding.UTF8, "application/json"),
            TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Unauthorized, resposta.StatusCode);
    }

    [Fact]
    public async Task SegredoEmHeaderNaoSubstituiAssinaturaNoPost()
    {
        using var fabrica = Fabrica();
        var cliente = fabrica.CreateClient();
        cliente.DefaultRequestHeaders.Add("X-Webhook-Secret", Segredo);

        // O header de segredo continua valendo para a consulta (GET),
        // mas o POST exige assinatura: o segredo não trafega mais.
        var resposta = await cliente.PostAsync(
            "/webhooks/pagamentos",
            new StringContent(
                Corpo("evt_so_segredo"), Encoding.UTF8, "application/json"),
            TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Unauthorized, resposta.StatusCode);
    }

    [Fact]
    public async Task TimestampForaDaJanelaEhRecusadoMesmoAssinado()
    {
        using var fabrica = Fabrica();
        var cliente = fabrica.CreateClient();
        var agora = DateTimeOffset.UtcNow.ToUnixTimeSeconds();

        // Replay de requisição capturada: assinatura correta, mas o
        // timestamp assinado já venceu a janela de 5 minutos.
        var velho = await cliente.SendAsync(
            PedidoAssinado(Corpo("evt_replay_velho"), agora - 3600),
            TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Unauthorized, velho.StatusCode);

        // Timestamp do futuro além da tolerância também não passa.
        var futuro = await cliente.SendAsync(
            PedidoAssinado(Corpo("evt_do_futuro"), agora + 3600),
            TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Unauthorized, futuro.StatusCode);
    }

    [Fact]
    public async Task ReplayDentroDaJanelaEhDuplicadoSemReprocessar()
    {
        using var fabrica = Fabrica();
        var cliente = fabrica.CreateClient();
        var corpo = Corpo("evt_replay_janela");
        var ts = DateTimeOffset.UtcNow.ToUnixTimeSeconds();

        var primeira = await cliente.SendAsync(
            PedidoAssinado(corpo, ts), TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Accepted, primeira.StatusCode);

        // Mesmo pedido de novo, dentro da janela: é o reenvio legítimo
        // do provedor. A idempotência do eventoId responde duplicado
        // em vez de processar outra vez.
        var segunda = await cliente.SendAsync(
            PedidoAssinado(corpo, ts), TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.OK, segunda.StatusCode);
        var texto = await segunda.Content.ReadAsStringAsync(
            TestContext.Current.CancellationToken);
        Assert.Contains("\"duplicado\":true", texto);
    }

    [Fact]
    public async Task AcimaDoLimitePorMinutoRetorna429()
    {
        using var fabrica = Fabrica(("WEBHOOK_RATE_LIMIT_POR_MINUTO", "3"));
        var cliente = fabrica.CreateClient();

        for (var i = 0; i < 3; i++)
        {
            var ok = await cliente.SendAsync(
                PedidoAssinado(Corpo($"evt_limite_{i}")),
                TestContext.Current.CancellationToken);
            Assert.Equal(HttpStatusCode.Accepted, ok.StatusCode);
        }

        var excedente = await cliente.SendAsync(
            PedidoAssinado(Corpo("evt_limite_excedente")),
            TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.TooManyRequests, excedente.StatusCode);
        Assert.True(excedente.Headers.Contains("Retry-After"));
    }
}
