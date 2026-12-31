using Microsoft.Extensions.Logging.Abstractions;
using PagamentosWebhook.Api;
using Xunit;

namespace PagamentosWebhook.Tests;

/// <summary>
/// Concorrência entre instâncias, interrupção, reinicialização,
/// recuperação e falhas de comunicação. O repositório em memória
/// espelha as transições atômicas do PostgreSQL; o caminho com banco
/// real está em TestesPostgres.
/// </summary>
public class TestesRecuperacao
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
    public async Task OitoInstanciasSimultaneasConciliamUmaVezSo()
    {
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var chamadas = 0;
        async Task Conciliar(EventoPagamento evento, CancellationToken ct)
        {
            Interlocked.Increment(ref chamadas);
            await Task.Delay(150, ct);
            await repositorio.RegistrarEfeitoConciliacaoAsync(evento, ct);
        }

        var instancias = Enumerable.Range(0, 8)
            .Select(_ => new ProcessadorEventos(repositorio, Conciliar))
            .ToList();
        await Task.WhenAll(instancias.Select(
            p => p.ProcessarAsync("evt_1", CancellationToken.None)));

        Assert.Equal(1, chamadas);
        Assert.Equal(1,
            await repositorio.ContarEfeitosConciliacaoAsync("evt_1", CancellationToken.None));
        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Processado, salvo!.Status);
    }

    [Fact]
    public async Task HeartbeatMantemLocacaoDuranteConciliacaoLonga()
    {
        // Locação curta (300 ms) e conciliação longa (900 ms): sem
        // renovação, a locação expiraria no meio e outra instância
        // assumiria em paralelo.
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var chamadas = 0;
        var lento = new ProcessadorEventos(
            repositorio,
            async (_, ct) =>
            {
                Interlocked.Increment(ref chamadas);
                await Task.Delay(900, ct);
            },
            duracaoLocacao: TimeSpan.FromMilliseconds(300));
        var outra = new ProcessadorEventos(
            repositorio,
            (_, _) =>
            {
                Interlocked.Increment(ref chamadas);
                return Task.CompletedTask;
            },
            duracaoLocacao: TimeSpan.FromMilliseconds(300));

        var processamento = lento.ProcessarAsync("evt_1", CancellationToken.None);
        await Task.Delay(500, TestContext.Current.CancellationToken);
        // No meio da conciliação, já além da locação inicial: a outra
        // instância não consegue reivindicar.
        Assert.True(await outra.ProcessarAsync("evt_1", CancellationToken.None));
        Assert.True(await processamento);

        Assert.Equal(1, chamadas);
        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Processado, salvo!.Status);
    }

    [Fact]
    public async Task DonoAntigoNaoSobrescreveResultadoDaNovaInstancia()
    {
        // Fencing: a instância A reivindicou e travou; a locação
        // expirou, B assumiu e concluiu. Quando A acorda, não pode
        // marcar processado nem registrar falha por cima de B.
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var reivindicado = await repositorio.TentarReivindicarAsync(
            "evt_1", "instancia-a", TimeSpan.FromMilliseconds(100),
            CancellationToken.None);
        Assert.NotNull(reivindicado);
        await Task.Delay(200, TestContext.Current.CancellationToken);

        var instanciaB = new ProcessadorEventos(
            repositorio, (_, _) => Task.CompletedTask);
        Assert.True(await instanciaB.ProcessarAsync("evt_1", CancellationToken.None));

        Assert.False(await repositorio.MarcarProcessadoAsync(
            "evt_1", "instancia-a", CancellationToken.None));
        Assert.False(await repositorio.RegistrarFalhaAsync(
            "evt_1", "instancia-a", "acordei tarde", definitiva: true,
            TimeSpan.Zero, CancellationToken.None));
        Assert.False(await repositorio.RenovarReivindicacaoAsync(
            "evt_1", "instancia-a", TimeSpan.FromMinutes(1),
            CancellationToken.None));

        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Processado, salvo!.Status);
        Assert.Equal(0, salvo.Tentativas);
    }

    [Fact]
    public async Task InterrupcaoLiberaEventoParaOutraInstancia()
    {
        // Desligamento gracioso no meio da conciliação: o evento volta
        // para "recebido" na hora, sem esperar a locação expirar.
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var comecou = new TaskCompletionSource();
        var interrompido = new ProcessadorEventos(
            repositorio,
            async (_, ct) =>
            {
                comecou.SetResult();
                await Task.Delay(Timeout.Infinite, ct);
            });

        using var desligamento = new CancellationTokenSource();
        var processamento = interrompido.ProcessarAsync("evt_1", desligamento.Token);
        await comecou.Task;
        desligamento.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => processamento);

        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Recebido, salvo!.Status);
        Assert.Null(salvo.ReivindicadoPor);

        var chamadas = 0;
        var novaInstancia = new ProcessadorEventos(repositorio, (_, _) =>
        {
            chamadas++;
            return Task.CompletedTask;
        });
        Assert.True(await novaInstancia.ProcessarAsync("evt_1", CancellationToken.None));
        Assert.Equal(1, chamadas);
    }

    [Fact]
    public async Task QuedaSemLiberarRecuperaAposLocacaoExpirar()
    {
        // Queda dura (kill -9): ninguém libera a locação. Antes de
        // expirar, outra instância não toca; depois, assume.
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        Assert.NotNull(await repositorio.TentarReivindicarAsync(
            "evt_1", "instancia-morta", TimeSpan.FromMilliseconds(300),
            CancellationToken.None));

        var chamadas = 0;
        var sobrevivente = new ProcessadorEventos(repositorio, (_, _) =>
        {
            chamadas++;
            return Task.CompletedTask;
        });
        Assert.True(await sobrevivente.ProcessarAsync("evt_1", CancellationToken.None));
        Assert.Equal(0, chamadas);

        await Task.Delay(450, TestContext.Current.CancellationToken);
        Assert.True(await sobrevivente.ProcessarAsync("evt_1", CancellationToken.None));
        Assert.Equal(1, chamadas);
    }

    [Fact]
    public async Task FalhaAoMarcarProcessadoReprocessaSemDuplicarEfeito()
    {
        // Falha de comunicação depois do efeito: a conciliação gravou
        // o efeito, mas marcar processado falhou (banco fora do ar).
        // A locação expira, o evento é reprocessado e o ledger impede
        // o segundo efeito.
        var interno = new RepositorioMemoria();
        var instavel = new RepositorioInstavel(interno)
        {
            FalharMarcarProcessadoUmaVez = true,
        };
        await interno.TentarInserirAsync(Evento(), CancellationToken.None);
        var chamadas = 0;
        async Task Conciliar(EventoPagamento evento, CancellationToken ct)
        {
            Interlocked.Increment(ref chamadas);
            await interno.RegistrarEfeitoConciliacaoAsync(evento, ct);
        }
        var locacao = TimeSpan.FromMilliseconds(250);

        var primeira = new ProcessadorEventos(
            instavel, Conciliar, duracaoLocacao: locacao);
        await Assert.ThrowsAsync<IOException>(
            () => primeira.ProcessarAsync("evt_1", CancellationToken.None));
        Assert.Equal(1,
            await interno.ContarEfeitosConciliacaoAsync("evt_1", CancellationToken.None));

        // Locação ainda válida: ninguém reprocessa ainda.
        var segunda = new ProcessadorEventos(
            instavel, Conciliar, duracaoLocacao: locacao);
        Assert.True(await segunda.ProcessarAsync("evt_1", CancellationToken.None));
        Assert.Equal(1, chamadas);

        await Task.Delay(400, TestContext.Current.CancellationToken);
        Assert.True(await segunda.ProcessarAsync("evt_1", CancellationToken.None));

        Assert.Equal(2, chamadas); // conciliou de novo...
        Assert.Equal(1, await interno.ContarEfeitosConciliacaoAsync(
            "evt_1", CancellationToken.None)); // ...mas o efeito é um só
        var salvo = await interno.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Processado, salvo!.Status);
    }

    [Fact]
    public async Task BackoffFicaGravadoENaoReprocessaAntesDaHora()
    {
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var chamadas = 0;
        var processador = new ProcessadorEventos(
            repositorio,
            (_, _) =>
            {
                chamadas++;
                throw new InvalidOperationException("provedor fora do ar");
            },
            maximoTentativas: 3,
            esperaBase: TimeSpan.FromMilliseconds(600));

        Assert.False(await processador.ProcessarAsync("evt_1", CancellationToken.None));
        var salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Recebido, salvo!.Status);
        Assert.NotNull(salvo.ProximaTentativaEm);
        Assert.True(salvo.ProximaTentativaEm > DateTimeOffset.UtcNow);

        // Nem a varredura nem uma chamada direta reprocessam antes.
        Assert.Empty(await repositorio.ListarDevidosAsync(10, CancellationToken.None));
        Assert.True(await processador.ProcessarAsync("evt_1", CancellationToken.None));
        Assert.Equal(1, chamadas);

        await Task.Delay(800, TestContext.Current.CancellationToken);
        Assert.Contains("evt_1",
            await repositorio.ListarDevidosAsync(10, CancellationToken.None));
        Assert.False(await processador.ProcessarAsync("evt_1", CancellationToken.None));
        Assert.Equal(2, chamadas);
    }

    [Fact]
    public async Task EventoGravadoSemEnfileirarEhRecuperadoPelaVarredura()
    {
        // Reinicialização: o evento foi gravado mas o processo caiu
        // antes de enfileirar/processar. Na subida, a varredura do
        // inbox durável encontra e processa — sem depender de replay
        // do provedor.
        var repositorio = new RepositorioMemoria();
        await repositorio.TentarInserirAsync(Evento(), CancellationToken.None);

        var fila = new FilaEventos();
        var processador = new ProcessadorEventos(
            repositorio,
            (evento, ct) => repositorio.RegistrarEfeitoConciliacaoAsync(evento, ct));
        var servico = new ServicoProcessamento(
            fila, processador, repositorio,
            NullLogger<ServicoProcessamento>.Instance,
            intervaloVarredura: TimeSpan.FromMilliseconds(50));

        await servico.StartAsync(TestContext.Current.CancellationToken);
        try
        {
            var limite = DateTimeOffset.UtcNow.AddSeconds(10);
            EventoPagamento? salvo;
            do
            {
                await Task.Delay(50, TestContext.Current.CancellationToken);
                salvo = await repositorio.ObterAsync("evt_1", CancellationToken.None);
            } while (salvo!.Status != StatusEvento.Processado &&
                     DateTimeOffset.UtcNow < limite);

            Assert.Equal(StatusEvento.Processado, salvo.Status);
            Assert.Equal(1, await repositorio.ContarEfeitosConciliacaoAsync(
                "evt_1", CancellationToken.None));
        }
        finally
        {
            await servico.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task VarreduraSobreviveABancoForaDoAr()
    {
        // Falha de comunicação na varredura não derruba o serviço:
        // registra, espera o próximo ciclo e recupera.
        var interno = new RepositorioMemoria();
        await interno.TentarInserirAsync(Evento(), CancellationToken.None);
        var instavel = new RepositorioInstavel(interno) { FalhasListarDevidos = 3 };

        var fila = new FilaEventos();
        var processador = new ProcessadorEventos(
            instavel, (_, _) => Task.CompletedTask);
        var servico = new ServicoProcessamento(
            fila, processador, instavel,
            NullLogger<ServicoProcessamento>.Instance,
            intervaloVarredura: TimeSpan.FromMilliseconds(50));

        await servico.StartAsync(TestContext.Current.CancellationToken);
        try
        {
            var limite = DateTimeOffset.UtcNow.AddSeconds(10);
            EventoPagamento? salvo;
            do
            {
                await Task.Delay(50, TestContext.Current.CancellationToken);
                salvo = await interno.ObterAsync("evt_1", CancellationToken.None);
            } while (salvo!.Status != StatusEvento.Processado &&
                     DateTimeOffset.UtcNow < limite);

            Assert.Equal(StatusEvento.Processado, salvo.Status);
        }
        finally
        {
            await servico.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EfeitoDeConciliacaoEhIdempotente()
    {
        var repositorio = new RepositorioMemoria();
        var evento = Evento();
        Assert.True(await repositorio.RegistrarEfeitoConciliacaoAsync(
            evento, CancellationToken.None));
        Assert.False(await repositorio.RegistrarEfeitoConciliacaoAsync(
            evento, CancellationToken.None));
        Assert.Equal(1, await repositorio.ContarEfeitosConciliacaoAsync(
            "evt_1", CancellationToken.None));
    }

    [Fact]
    public void FilaNaoEnfileiraMesmoEventoDuasVezes()
    {
        var fila = new FilaEventos();
        Assert.True(fila.TentarEnfileirar("evt_1"));
        Assert.False(fila.TentarEnfileirar("evt_1"));
        fila.Concluir("evt_1");
        Assert.True(fila.TentarEnfileirar("evt_1"));
    }

    /// <summary>Repositório que falha de propósito, para simular comunicação.</summary>
    private sealed class RepositorioInstavel(IRepositorioEventos interno)
        : IRepositorioEventos
    {
        public bool FalharMarcarProcessadoUmaVez { get; set; }
        public int FalhasListarDevidos { get; set; }

        public Task<bool> TentarInserirAsync(EventoPagamento evento, CancellationToken ct) =>
            interno.TentarInserirAsync(evento, ct);

        public Task<EventoPagamento?> ObterAsync(string eventoId, CancellationToken ct) =>
            interno.ObterAsync(eventoId, ct);

        public Task<IReadOnlyList<string>> ListarDevidosAsync(int limite, CancellationToken ct)
        {
            if (FalhasListarDevidos > 0)
            {
                FalhasListarDevidos--;
                throw new IOException("banco fora do ar (simulado)");
            }
            return interno.ListarDevidosAsync(limite, ct);
        }

        public Task<EventoPagamento?> TentarReivindicarAsync(
            string eventoId, string dono, TimeSpan locacao, CancellationToken ct) =>
            interno.TentarReivindicarAsync(eventoId, dono, locacao, ct);

        public Task<bool> RenovarReivindicacaoAsync(
            string eventoId, string dono, TimeSpan locacao, CancellationToken ct) =>
            interno.RenovarReivindicacaoAsync(eventoId, dono, locacao, ct);

        public Task<bool> LiberarReivindicacaoAsync(
            string eventoId, string dono, CancellationToken ct) =>
            interno.LiberarReivindicacaoAsync(eventoId, dono, ct);

        public Task<bool> MarcarProcessadoAsync(
            string eventoId, string dono, CancellationToken ct)
        {
            if (FalharMarcarProcessadoUmaVez)
            {
                FalharMarcarProcessadoUmaVez = false;
                throw new IOException("banco fora do ar (simulado)");
            }
            return interno.MarcarProcessadoAsync(eventoId, dono, ct);
        }

        public Task<bool> RegistrarFalhaAsync(
            string eventoId, string dono, string erro, bool definitiva,
            TimeSpan espera, CancellationToken ct) =>
            interno.RegistrarFalhaAsync(eventoId, dono, erro, definitiva, espera, ct);

        public Task<bool> RegistrarEfeitoConciliacaoAsync(
            EventoPagamento evento, CancellationToken ct) =>
            interno.RegistrarEfeitoConciliacaoAsync(evento, ct);

        public Task<int> ContarEfeitosConciliacaoAsync(string eventoId, CancellationToken ct) =>
            interno.ContarEfeitosConciliacaoAsync(eventoId, ct);
    }
}
