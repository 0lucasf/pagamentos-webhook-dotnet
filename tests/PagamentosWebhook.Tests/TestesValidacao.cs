using PagamentosWebhook.Api;
using Xunit;

namespace PagamentosWebhook.Tests;

public class TestesValidacao
{
    private static WebhookPagamento PayloadValido() => new(
        EventoId: "evt_123",
        Tipo: TiposEvento.Aprovado,
        PagamentoId: "pag_456",
        ValorCentavos: 19990,
        Moeda: "BRL",
        OcorridoEm: DateTimeOffset.UtcNow);

    [Fact]
    public void PayloadValidoNaoTemErros()
    {
        Assert.Empty(Validacao.Validar(PayloadValido()));
    }

    [Fact]
    public void EventoIdVazioEhErro()
    {
        var erros = Validacao.Validar(PayloadValido() with { EventoId = " " });
        Assert.Contains(erros, e => e.Contains("eventoId"));
    }

    [Fact]
    public void TipoDesconhecidoEhErro()
    {
        var erros = Validacao.Validar(PayloadValido() with { Tipo = "pagamento.criado" });
        Assert.Contains(erros, e => e.Contains("tipo"));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-100)]
    public void ValorNaoPositivoEhErro(long valor)
    {
        var erros = Validacao.Validar(PayloadValido() with { ValorCentavos = valor });
        Assert.Contains(erros, e => e.Contains("valorCentavos"));
    }

    [Fact]
    public void MoedaDiferenteDeBrlEhErro()
    {
        var erros = Validacao.Validar(PayloadValido() with { Moeda = "USD" });
        Assert.Contains(erros, e => e.Contains("moeda"));
    }

    [Fact]
    public void OcorridoEmAusenteEhErro()
    {
        var erros = Validacao.Validar(PayloadValido() with { OcorridoEm = null });
        Assert.Contains(erros, e => e.Contains("ocorridoEm"));
    }
}
