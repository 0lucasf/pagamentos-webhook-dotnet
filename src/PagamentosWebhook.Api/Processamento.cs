using System.Threading.Channels;

namespace PagamentosWebhook.Api;

/// <summary>Fila em memória dos eventos aguardando processamento.</summary>
public sealed class FilaEventos
{
    private readonly Channel<string> _canal = Channel.CreateUnbounded<string>();

    public ValueTask EnfileirarAsync(string eventoId, CancellationToken ct) =>
        _canal.Writer.WriteAsync(eventoId, ct);

    public IAsyncEnumerable<string> LerAsync(CancellationToken ct) =>
        _canal.Reader.ReadAllAsync(ct);
}

/// <summary>
/// Regra de processamento de um evento: marca como processando,
/// executa a conciliação e marca como processado. Em caso de erro,
/// registra a tentativa e sinaliza se ainda cabe nova tentativa.
/// </summary>
public sealed class ProcessadorEventos(
    IRepositorioEventos repositorio,
    Func<EventoPagamento, CancellationToken, Task> conciliar,
    int maximoTentativas = 3)
{
    /// <returns>true se concluiu ou falhou de vez; false se deve tentar de novo.</returns>
    public async Task<bool> ProcessarAsync(string eventoId, CancellationToken ct)
    {
        var evento = await repositorio.ObterAsync(eventoId, ct);
        if (evento is null || evento.Status == StatusEvento.Processado)
            return true; // nada a fazer: já concluído ou removido

        // Reivindicação atômica: com dois processadores simultâneos, só
        // um concilia; o outro desiste sem repetir o efeito financeiro.
        if (!await repositorio.TentarReivindicarAsync(eventoId, ct))
            return true;
        try
        {
            await conciliar(evento, ct);
            await repositorio.MarcarProcessadoAsync(eventoId, ct);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var definitiva = evento.Tentativas + 1 >= maximoTentativas;
            await repositorio.RegistrarFalhaAsync(eventoId, ex.Message, definitiva, ct);
            return definitiva;
        }
    }
}

/// <summary>
/// Consome a fila em segundo plano. Na subida, reenfileira os eventos
/// que ficaram pendentes no banco (recebido/processando), para um
/// reinício da API não perder webhook já aceito.
/// </summary>
public sealed class ServicoProcessamento(
    FilaEventos fila,
    ProcessadorEventos processador,
    IRepositorioEventos repositorio,
    ILogger<ServicoProcessamento> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            // Evento preso em "processando" é queda no meio do caminho:
            // reabre para "recebido" para poder ser reivindicado de novo.
            await repositorio.ReabrirInterrompidosAsync(stoppingToken);
            var pendentes = await repositorio.ListarPendentesAsync(stoppingToken);
            foreach (var eventoId in pendentes)
                await fila.EnfileirarAsync(eventoId, stoppingToken);
            if (pendentes.Count > 0)
                logger.LogInformation(
                    "Reenfileirados {Quantidade} eventos pendentes.", pendentes.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogError(ex, "Falha ao reenfileirar eventos pendentes.");
        }

        await foreach (var eventoId in fila.LerAsync(stoppingToken))
        {
            try
            {
                var concluido = await processador.ProcessarAsync(eventoId, stoppingToken);
                if (!concluido)
                {
                    // Nova tentativa com uma pausa curta, sem travar a fila.
                    await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
                    await fila.EnfileirarAsync(eventoId, stoppingToken);
                }
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Erro inesperado ao processar evento {EventoId}.", eventoId);
            }
        }
    }
}
