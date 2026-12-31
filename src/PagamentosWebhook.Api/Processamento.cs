using System.Collections.Concurrent;
using System.Threading.Channels;

namespace PagamentosWebhook.Api;

/// <summary>
/// Fila em memória dos eventos aguardando processamento neste
/// processo. É só um acelerador: a fonte da verdade é a tabela de
/// eventos (inbox durável), varrida periodicamente pelo serviço de
/// processamento. Se este processo cair, nada se perde — outra
/// instância (ou este, ao voltar) encontra os eventos devidos no
/// banco. O conjunto de presentes evita enfileirar o mesmo evento
/// duas vezes neste processo.
/// </summary>
public sealed class FilaEventos
{
    private readonly Channel<string> _canal = Channel.CreateUnbounded<string>();
    private readonly ConcurrentDictionary<string, byte> _presentes = new();

    /// <returns>false se o evento já está na fila ou em processamento aqui.</returns>
    public bool TentarEnfileirar(string eventoId)
    {
        if (!_presentes.TryAdd(eventoId, 0))
            return false;
        if (_canal.Writer.TryWrite(eventoId))
            return true;
        _presentes.TryRemove(eventoId, out _);
        return false;
    }

    /// <summary>Libera o evento para poder ser enfileirado de novo (ex.: nova tentativa).</summary>
    public void Concluir(string eventoId) => _presentes.TryRemove(eventoId, out _);

    public IAsyncEnumerable<string> LerAsync(CancellationToken ct) =>
        _canal.Reader.ReadAllAsync(ct);
}

/// <summary>
/// Regra de processamento de um evento: reivindica com locação
/// (lease), renova a locação enquanto concilia (heartbeat), conclui
/// ou registra a falha com backoff durável. Cada instância do
/// processador tem uma identidade de dono própria.
///
/// Contrato da conciliação: ela pode ser chamada mais de uma vez para
/// o mesmo evento (queda entre o efeito e a marcação de processado,
/// locação expirada etc.), então o efeito precisa ser idempotente
/// usando o eventoId como chave de idempotência — é o que o ledger
/// de efeitos faz neste projeto. Locação + fencing impedem duas
/// instâncias de concluírem o mesmo evento, mas nenhum lease, sozinho,
/// torna um efeito externo exactly-once.
/// </summary>
public sealed class ProcessadorEventos(
    IRepositorioEventos repositorio,
    Func<EventoPagamento, CancellationToken, Task> conciliar,
    int maximoTentativas = 3,
    TimeSpan? duracaoLocacao = null,
    TimeSpan? esperaBase = null,
    TimeSpan? esperaMaxima = null)
{
    private readonly TimeSpan _locacao = duracaoLocacao ?? TimeSpan.FromSeconds(30);
    private readonly TimeSpan _esperaBase = esperaBase ?? TimeSpan.FromSeconds(2);
    private readonly TimeSpan _esperaMaxima = esperaMaxima ?? TimeSpan.FromSeconds(60);

    /// <summary>Identidade desta instância como dona de locações.</summary>
    public string Dono { get; } =
        $"{Environment.MachineName}:{Environment.ProcessId}:{Guid.NewGuid():N}";

    /// <returns>
    /// true se concluiu, falhou de vez ou não era trabalho desta
    /// instância (outra é a dona, ainda não venceu, já processado);
    /// false se falhou e cabe nova tentativa depois do backoff.
    /// </returns>
    public async Task<bool> ProcessarAsync(string eventoId, CancellationToken ct)
    {
        // Reivindicação atômica com locação: só uma instância vence.
        // Uma instância recém-subida não rouba evento com locação
        // válida de outra; só assume após a expiração (queda/trava).
        var evento = await repositorio.TentarReivindicarAsync(
            eventoId, Dono, _locacao, ct);
        if (evento is null)
            return true;

        using var possePerdida = new CancellationTokenSource();
        using var vinculado = CancellationTokenSource.CreateLinkedTokenSource(
            ct, possePerdida.Token);
        using var pararRenovacao = new CancellationTokenSource();
        var renovacao = RenovarPeriodicamenteAsync(
            eventoId, possePerdida, pararRenovacao.Token);
        try
        {
            await conciliar(evento, vinculado.Token);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Desligamento no meio do caminho: devolve o evento para
            // outra instância assumir já, sem esperar a locação
            // expirar. Se o processo morrer antes disso, a expiração
            // da locação faz a recuperação do mesmo jeito.
            pararRenovacao.Cancel();
            await TentarLiberarAsync(eventoId);
            throw;
        }
        catch (OperationCanceledException) when (possePerdida.IsCancellationRequested)
        {
            // A locação foi perdida (renovação recusada): outra
            // instância assumiu e é a responsável pelo evento agora.
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var definitiva = evento.Tentativas + 1 >= maximoTentativas;
            var registrou = await repositorio.RegistrarFalhaAsync(
                eventoId, Dono, ex.Message, definitiva,
                CalcularEspera(evento.Tentativas), ct);
            // Se nem registrar conseguiu (perdeu a posse), quem
            // assumiu cuida do evento; não é falha desta instância.
            return !registrou || definitiva;
        }
        finally
        {
            pararRenovacao.Cancel();
            await renovacao;
        }

        // Fencing: se a posse foi perdida durante a conciliação, esta
        // marcação altera 0 linhas e não sobrescreve a outra
        // instância. Se o banco estiver fora do ar aqui, a exceção
        // sobe, a locação expira e o evento é reprocessado — o efeito
        // idempotente impede duplicar a conciliação.
        await repositorio.MarcarProcessadoAsync(eventoId, Dono, ct);
        return true;
    }

    // Backoff exponencial gravado no banco (proxima_tentativa_em):
    // sobrevive a reinício e vale para todas as instâncias.
    private TimeSpan CalcularEspera(int tentativasJaFeitas)
    {
        var espera = _esperaBase * Math.Pow(2, tentativasJaFeitas);
        return espera > _esperaMaxima ? _esperaMaxima : espera;
    }

    private async Task RenovarPeriodicamenteAsync(
        string eventoId, CancellationTokenSource possePerdida, CancellationToken parar)
    {
        var intervalo = _locacao / 3;
        if (intervalo <= TimeSpan.Zero)
            intervalo = TimeSpan.FromMilliseconds(10);
        while (!parar.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(intervalo, parar);
                var renovou = await repositorio.RenovarReivindicacaoAsync(
                    eventoId, Dono, _locacao, parar);
                if (!renovou)
                {
                    // Outra instância assumiu: cancela a conciliação
                    // para não repetir o efeito em paralelo.
                    possePerdida.Cancel();
                    return;
                }
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Exception)
            {
                // Falha de comunicação transitória: tenta de novo no
                // próximo ciclo. Se persistir, a locação expira, outra
                // instância assume e o fencing protege o resultado.
            }
        }
    }

    private async Task TentarLiberarAsync(string eventoId)
    {
        try
        {
            using var limite = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await repositorio.LiberarReivindicacaoAsync(eventoId, Dono, limite.Token);
        }
        catch (Exception)
        {
            // Melhor esforço: sem liberar, a locação expira sozinha e
            // o evento volta a ficar devido.
        }
    }
}

/// <summary>
/// Consome a fila em segundo plano e varre o banco periodicamente
/// atrás de eventos devidos. A varredura é a recuperação durável:
/// cobre reinício, evento gravado mas não enfileirado (queda entre
/// gravar e enfileirar), nova tentativa vencida e locação expirada
/// de outra instância — sem nunca roubar evento com locação válida.
/// </summary>
public sealed class ServicoProcessamento(
    FilaEventos fila,
    ProcessadorEventos processador,
    IRepositorioEventos repositorio,
    ILogger<ServicoProcessamento> logger,
    TimeSpan? intervaloVarredura = null) : BackgroundService
{
    private readonly TimeSpan _intervaloVarredura =
        intervaloVarredura ?? TimeSpan.FromSeconds(2);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var varredura = VarrerPeriodicamenteAsync(stoppingToken);
        try
        {
            await foreach (var eventoId in fila.LerAsync(stoppingToken))
            {
                try
                {
                    // Falha com nova tentativa não reenfileira aqui: o
                    // backoff está gravado no banco e a varredura traz
                    // o evento de volta quando vencer.
                    await processador.ProcessarAsync(eventoId, stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    // Ex.: banco fora do ar ao reivindicar/marcar. O
                    // evento continua devido no banco e a varredura o
                    // traz de volta; nada fica preso só nesta fila.
                    logger.LogError(ex,
                        "Erro ao processar evento {EventoId}; ele volta pela varredura.",
                        eventoId);
                }
                finally
                {
                    fila.Concluir(eventoId);
                }
            }
        }
        finally
        {
            await varredura;
        }
    }

    private async Task VarrerPeriodicamenteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var devidos = await repositorio.ListarDevidosAsync(100, stoppingToken);
                foreach (var eventoId in devidos)
                    fila.TentarEnfileirar(eventoId);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Exception ex)
            {
                // Banco indisponível não derruba o serviço: registra e
                // tenta de novo no próximo ciclo.
                logger.LogError(ex, "Falha ao varrer eventos devidos.");
            }

            try
            {
                await Task.Delay(_intervaloVarredura, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }
}
