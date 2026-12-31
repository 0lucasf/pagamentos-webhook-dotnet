using PagamentosWebhook.Api;
using Xunit;

namespace PagamentosWebhook.Tests;

public class TestesProcessador
{
    private static EventoPagamento Evento(string id = "evt_1") => new(
        EventoId: id,
        Tipo: TiposEvento.Aprovado,
        PagamentoId: "pag_1",
        ValorCentavos: 5000,
        Moeda: "BRL",
        OcorridoEm: DateTimeOffset.UtcNow,
        Status: StatusEvento.Recebido,
        Tentativas: 0,
        Erro: null,
        RecebidoEm: DateTimeOffset.UtcNow,
        ProcessadoEm: null);

    [Fact]
    public async Task ProcessaEventoComSucesso()
    {
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var processador = new ProcessadorEventos(
            repositorio, (_, _) => Task.CompletedTask);

        var concluido = await processador.ProcessarAsync("evt_1", CancellationToken.None);

        Assert.True(concluido);
        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Processado, salvo!.Status);
        Assert.NotNull(salvo.ProcessadoEm);
    }

    [Fact]
    public async Task EventoJaProcessadoNaoProcessaDeNovo()
    {
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(
            Evento() with { Status = StatusEvento.Processado }, CancellationToken.None);
        var chamadas = 0;
        var processador = new ProcessadorEventos(repositorio, (_, _) =>
        {
            chamadas++;
            return Task.CompletedTask;
        });

        await processador.ProcessarAsync("evt_1", CancellationToken.None);

        Assert.Equal(0, chamadas);
    }

    [Fact]
    public async Task FalhaRegistraTentativaEPedeNovaTentativa()
    {
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var processador = new ProcessadorEventos(
            repositorio,
            (_, _) => throw new InvalidOperationException("banco fora do ar"),
            maximoTentativas: 3);

        var concluido = await processador.ProcessarAsync("evt_1", CancellationToken.None);

        Assert.False(concluido);
        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(1, salvo!.Tentativas);
        Assert.Equal(StatusEvento.Recebido, salvo.Status);
        Assert.Contains("banco fora do ar", salvo.Erro);
    }

    [Fact]
    public async Task FalhaNaUltimaTentativaMarcaComoFalhou()
    {
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(
            Evento() with { Tentativas = 2 }, CancellationToken.None);
        var processador = new ProcessadorEventos(
            repositorio,
            (_, _) => throw new InvalidOperationException("erro permanente"),
            maximoTentativas: 3);

        var concluido = await processador.ProcessarAsync("evt_1", CancellationToken.None);

        Assert.True(concluido);
        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Falhou, salvo!.Status);
        Assert.Equal(3, salvo.Tentativas);
    }

    [Fact]
    public async Task DoisProcessadoresSimultaneosConciliamUmaVezSo()
    {
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var chamadas = 0;
        async Task Conciliar(EventoPagamento _, CancellationToken ct)
        {
            Interlocked.Increment(ref chamadas);
            await Task.Delay(100, ct); // janela para o segundo processador entrar
        }
        var primeiro = new ProcessadorEventos(repositorio, Conciliar);
        var segundo = new ProcessadorEventos(repositorio, Conciliar);

        await Task.WhenAll(
            primeiro.ProcessarAsync("evt_1", CancellationToken.None),
            segundo.ProcessarAsync("evt_1", CancellationToken.None));

        Assert.Equal(1, chamadas);
        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Processado, salvo!.Status);
    }

    [Fact]
    public async Task EventoInterrompidoComLocacaoExpiradaVoltaParaFila()
    {
        // Simula queda no meio do processamento: o evento ficou em
        // "processando" e a locação da instância que caiu expirou,
        // então outra instância pode reivindicá-lo.
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(
            Evento() with
            {
                Status = StatusEvento.Processando,
                ReivindicadoPor = "instancia-que-caiu",
                ReivindicadoAte = DateTimeOffset.UtcNow.AddSeconds(-1),
            }, CancellationToken.None);

        var chamadas = 0;
        var processador = new ProcessadorEventos(repositorio, (_, _) =>
        {
            chamadas++;
            return Task.CompletedTask;
        });
        Assert.True(await processador.ProcessarAsync("evt_1", CancellationToken.None));
        Assert.Equal(1, chamadas);
        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Processado, salvo!.Status);
    }

    [Fact]
    public async Task EventoComLocacaoValidaDeOutraInstanciaNaoEhRoubado()
    {
        // O defeito antigo: uma instância recém-subida reabria TODOS os
        // eventos em "processando", inclusive os de outra instância
        // viva, duplicando a conciliação. Com locação válida, a outra
        // instância não toca no evento.
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(
            Evento() with
            {
                Status = StatusEvento.Processando,
                ReivindicadoPor = "outra-instancia-viva",
                ReivindicadoAte = DateTimeOffset.UtcNow.AddMinutes(5),
            }, CancellationToken.None);

        var chamadas = 0;
        var recemSubida = new ProcessadorEventos(repositorio, (_, _) =>
        {
            chamadas++;
            return Task.CompletedTask;
        });
        Assert.True(await recemSubida.ProcessarAsync("evt_1", CancellationToken.None));

        Assert.Equal(0, chamadas);
        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Processando, salvo!.Status);
        Assert.Equal("outra-instancia-viva", salvo.ReivindicadoPor);
        Assert.Empty(await repositorio.ListarDevidosAsync(10, CancellationToken.None));
    }

    [Fact]
    public async Task InsercaoDuplicadaEhRecusada()
    {
        var repositorio = new RepositorioMemoria();

        var primeira = await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var segunda = await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);

        Assert.True(primeira);
        Assert.False(segunda);
    }
}
