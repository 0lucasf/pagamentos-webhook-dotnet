using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using PagamentosWebhook.Api;
using Xunit;

namespace PagamentosWebhook.Tests;

/// <summary>
/// Datas UTC na precisão do PostgreSQL e fail-fast de produção.
/// </summary>
public class TestesDatasEProducao
{
    [Fact]
    public void NormalizarConverteParaUtcETruncaParaMicrossegundo()
    {
        // 12:00 em -03:00 é 15:00 UTC; o 7º dígito da fração (tick de
        // 100 ns) não cabe no TIMESTAMPTZ e é truncado, não arredondado.
        var original = new DateTimeOffset(
            2026, 12, 30, 12, 0, 0, TimeSpan.FromHours(-3))
            .AddTicks(1_234_567);

        var normalizado = DatasUtc.Normalizar(original);

        Assert.Equal(TimeSpan.Zero, normalizado.Offset);
        Assert.Equal(
            new DateTimeOffset(2026, 12, 30, 15, 0, 0, TimeSpan.Zero)
                .AddTicks(1_234_560),
            normalizado);
        // Normalizar de novo não muda nada (idempotente).
        Assert.Equal(normalizado, DatasUtc.Normalizar(normalizado));
    }

    [Fact]
    public void OcorridoEmForaDaJanelaDeSanidadeEhErro()
    {
        var payload = new WebhookPagamento(
            "evt_1", TiposEvento.Aprovado, "pag_1", 1000, "BRL",
            new DateTimeOffset(1990, 1, 1, 0, 0, 0, TimeSpan.Zero));

        var erros = Validacao.Validar(payload);

        Assert.Contains(erros, e => e.Contains("ocorridoEm"));
    }

    [Fact]
    public async Task ReplayDoMesmoInstanteComOutroFusoNaoEhConflito()
    {
        using var fabrica = new WebApplicationFactory<Program>();
        var cliente = fabrica.CreateClient();
        var ct = TestContext.Current.CancellationToken;

        var primeira = await cliente.PostAsJsonAsync("/webhooks/pagamentos", new
        {
            eventoId = "evt_data_fuso",
            tipo = "pagamento.aprovado",
            pagamentoId = "pag_1",
            valorCentavos = 1000,
            moeda = "BRL",
            // Fração com 7 casas: além da precisão do PostgreSQL.
            ocorridoEm = "2026-12-30T15:00:00.1234567Z",
        }, ct);
        Assert.Equal(HttpStatusCode.Accepted, primeira.StatusCode);

        // Mesmo instante, outro fuso (-03:00): é replay idempotente,
        // não conteúdo divergente.
        var replay = await cliente.PostAsJsonAsync("/webhooks/pagamentos", new
        {
            eventoId = "evt_data_fuso",
            tipo = "pagamento.aprovado",
            pagamentoId = "pag_1",
            valorCentavos = 1000,
            moeda = "BRL",
            ocorridoEm = "2026-12-30T12:00:00.1234567-03:00",
        }, ct);
        Assert.Equal(HttpStatusCode.OK, replay.StatusCode);
    }

    [Fact]
    public void ProducaoSemBancoESemSegredoNaoSobe()
    {
        using var fabrica = new WebApplicationFactory<Program>()
            .WithWebHostBuilder(builder => builder.UseEnvironment("Production"));

        var excecao = Assert.ThrowsAny<Exception>(() => fabrica.CreateClient());

        var mensagens = Mensagens(excecao);
        Assert.Contains("ConnectionStrings__Pagamentos", mensagens);
        Assert.Contains("WEBHOOK_SECRET", mensagens);
    }

    [Fact]
    public void ProducaoComSegredoMasSemBancoNaoSobe()
    {
        using var fabrica = new WebApplicationFactory<Program>()
            .WithWebHostBuilder(builder =>
            {
                builder.UseEnvironment("Production");
                builder.UseSetting("WEBHOOK_SECRET", "segredo-bem-comprido-123");
            });

        var excecao = Assert.ThrowsAny<Exception>(() => fabrica.CreateClient());

        Assert.Contains("ConnectionStrings__Pagamentos", Mensagens(excecao));
    }

    [Fact]
    public void ProducaoComSegredoCurtoNaoSobe()
    {
        using var fabrica = new WebApplicationFactory<Program>()
            .WithWebHostBuilder(builder =>
            {
                builder.UseEnvironment("Production");
                builder.UseSetting("WEBHOOK_SECRET", "curto");
                // Connection string presente (não chega a conectar: o
                // fail-fast barra antes, pelo segredo).
                builder.UseSetting(
                    "ConnectionStrings:Pagamentos",
                    "Host=localhost;Database=pagamentos;Username=x;Password=y");
            });

        var excecao = Assert.ThrowsAny<Exception>(() => fabrica.CreateClient());

        Assert.Contains("WEBHOOK_SECRET", Mensagens(excecao));
    }

    private static string Mensagens(Exception excecao)
    {
        var mensagens = new List<string>();
        for (var atual = excecao; atual is not null; atual = atual.InnerException)
            mensagens.Add(atual.Message);
        if (excecao is AggregateException agregada)
            mensagens.AddRange(agregada.InnerExceptions.Select(Mensagens));
        return string.Join(" | ", mensagens);
    }
}
