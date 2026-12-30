using System.Collections.Concurrent;
using Npgsql;

namespace PagamentosWebhook.Api;

public interface IRepositorioEventos
{
    /// <summary>
    /// Insere o evento se o eventoId ainda não existir.
    /// Retorna true quando inseriu; false quando já existia (duplicado).
    /// </summary>
    Task<bool> TentarInserirAsync(EventoPagamento evento, CancellationToken ct);

    Task<EventoPagamento?> ObterAsync(string eventoId, CancellationToken ct);

    /// <summary>Eventos ainda não concluídos, para reenfileirar após reinício.</summary>
    Task<IReadOnlyList<string>> ListarPendentesAsync(CancellationToken ct);

    Task MarcarProcessandoAsync(string eventoId, CancellationToken ct);
    Task MarcarProcessadoAsync(string eventoId, CancellationToken ct);
    Task RegistrarFalhaAsync(string eventoId, string erro, bool definitiva, CancellationToken ct);
}

/// <summary>Persistência em PostgreSQL, com SQL parametrizado.</summary>
public sealed class RepositorioPostgres(string connectionString) : IRepositorioEventos
{
    private const string Colunas =
        "evento_id, tipo, pagamento_id, valor_centavos, moeda, ocorrido_em, " +
        "status, tentativas, erro, recebido_em, processado_em";

    public async Task GarantirSchemaAsync(CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            """
            CREATE TABLE IF NOT EXISTS eventos_pagamento (
                evento_id       TEXT PRIMARY KEY,
                tipo            TEXT NOT NULL,
                pagamento_id    TEXT NOT NULL,
                valor_centavos  BIGINT NOT NULL CHECK (valor_centavos > 0),
                moeda           TEXT NOT NULL,
                ocorrido_em     TIMESTAMPTZ NOT NULL,
                status          TEXT NOT NULL,
                tentativas      INT NOT NULL DEFAULT 0,
                erro            TEXT NULL,
                recebido_em     TIMESTAMPTZ NOT NULL,
                processado_em   TIMESTAMPTZ NULL
            );
            CREATE INDEX IF NOT EXISTS ix_eventos_status
                ON eventos_pagamento (status);
            """, conexao);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<bool> TentarInserirAsync(EventoPagamento evento, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            $"""
            INSERT INTO eventos_pagamento ({Colunas})
            VALUES (@evento_id, @tipo, @pagamento_id, @valor_centavos, @moeda,
                    @ocorrido_em, @status, @tentativas, @erro, @recebido_em, @processado_em)
            ON CONFLICT (evento_id) DO NOTHING
            """, conexao);
        cmd.Parameters.AddWithValue("evento_id", evento.EventoId);
        cmd.Parameters.AddWithValue("tipo", evento.Tipo);
        cmd.Parameters.AddWithValue("pagamento_id", evento.PagamentoId);
        cmd.Parameters.AddWithValue("valor_centavos", evento.ValorCentavos);
        cmd.Parameters.AddWithValue("moeda", evento.Moeda);
        cmd.Parameters.AddWithValue("ocorrido_em", evento.OcorridoEm);
        cmd.Parameters.AddWithValue("status", evento.Status);
        cmd.Parameters.AddWithValue("tentativas", evento.Tentativas);
        cmd.Parameters.AddWithValue("erro", (object?)evento.Erro ?? DBNull.Value);
        cmd.Parameters.AddWithValue("recebido_em", evento.RecebidoEm);
        cmd.Parameters.AddWithValue("processado_em", (object?)evento.ProcessadoEm ?? DBNull.Value);

        // ON CONFLICT DO NOTHING: 1 linha = inseriu, 0 = duplicado.
        // A chave primária é quem garante a idempotência, mesmo com
        // duas requisições simultâneas com o mesmo eventoId.
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    public async Task<EventoPagamento?> ObterAsync(string eventoId, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            $"SELECT {Colunas} FROM eventos_pagamento WHERE evento_id = @evento_id",
            conexao);
        cmd.Parameters.AddWithValue("evento_id", eventoId);

        await using var leitor = await cmd.ExecuteReaderAsync(ct);
        return await leitor.ReadAsync(ct) ? LerEvento(leitor) : null;
    }

    public async Task<IReadOnlyList<string>> ListarPendentesAsync(CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT evento_id FROM eventos_pagamento
            WHERE status IN (@recebido, @processando)
            ORDER BY recebido_em
            """, conexao);
        cmd.Parameters.AddWithValue("recebido", StatusEvento.Recebido);
        cmd.Parameters.AddWithValue("processando", StatusEvento.Processando);

        var pendentes = new List<string>();
        await using var leitor = await cmd.ExecuteReaderAsync(ct);
        while (await leitor.ReadAsync(ct))
            pendentes.Add(leitor.GetString(0));
        return pendentes;
    }

    public Task MarcarProcessandoAsync(string eventoId, CancellationToken ct) =>
        AtualizarAsync(
            "UPDATE eventos_pagamento SET status = @status WHERE evento_id = @evento_id",
            eventoId, StatusEvento.Processando, ct);

    public async Task MarcarProcessadoAsync(string eventoId, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE eventos_pagamento
            SET status = @status, processado_em = @agora, erro = NULL
            WHERE evento_id = @evento_id
            """, conexao);
        cmd.Parameters.AddWithValue("status", StatusEvento.Processado);
        cmd.Parameters.AddWithValue("agora", DateTimeOffset.UtcNow);
        cmd.Parameters.AddWithValue("evento_id", eventoId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task RegistrarFalhaAsync(
        string eventoId, string erro, bool definitiva, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE eventos_pagamento
            SET tentativas = tentativas + 1,
                erro = @erro,
                status = @status
            WHERE evento_id = @evento_id
            """, conexao);
        cmd.Parameters.AddWithValue("erro", erro);
        cmd.Parameters.AddWithValue("status",
            definitiva ? StatusEvento.Falhou : StatusEvento.Recebido);
        cmd.Parameters.AddWithValue("evento_id", eventoId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task AtualizarAsync(
        string sql, string eventoId, string status, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conexao);
        cmd.Parameters.AddWithValue("status", status);
        cmd.Parameters.AddWithValue("evento_id", eventoId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static EventoPagamento LerEvento(NpgsqlDataReader leitor) => new(
        EventoId: leitor.GetString(0),
        Tipo: leitor.GetString(1),
        PagamentoId: leitor.GetString(2),
        ValorCentavos: leitor.GetInt64(3),
        Moeda: leitor.GetString(4),
        OcorridoEm: leitor.GetFieldValue<DateTimeOffset>(5),
        Status: leitor.GetString(6),
        Tentativas: leitor.GetInt32(7),
        Erro: leitor.IsDBNull(8) ? null : leitor.GetString(8),
        RecebidoEm: leitor.GetFieldValue<DateTimeOffset>(9),
        ProcessadoEm: leitor.IsDBNull(10)
            ? null
            : leitor.GetFieldValue<DateTimeOffset>(10));
}

/// <summary>
/// Implementação em memória, usada nos testes automatizados.
/// Não substitui o PostgreSQL em uso real: some ao reiniciar o processo.
/// </summary>
public sealed class RepositorioMemoria : IRepositorioEventos
{
    private readonly ConcurrentDictionary<string, EventoPagamento> _eventos = new();

    public Task<bool> TentarInserirAsync(EventoPagamento evento, CancellationToken ct) =>
        Task.FromResult(_eventos.TryAdd(evento.EventoId, evento));

    public Task<EventoPagamento?> ObterAsync(string eventoId, CancellationToken ct) =>
        Task.FromResult(_eventos.GetValueOrDefault(eventoId));

    public Task<IReadOnlyList<string>> ListarPendentesAsync(CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<string>>(_eventos.Values
            .Where(e => e.Status is StatusEvento.Recebido or StatusEvento.Processando)
            .OrderBy(e => e.RecebidoEm)
            .Select(e => e.EventoId)
            .ToList());

    public Task MarcarProcessandoAsync(string eventoId, CancellationToken ct)
    {
        Atualizar(eventoId, e => e with { Status = StatusEvento.Processando });
        return Task.CompletedTask;
    }

    public Task MarcarProcessadoAsync(string eventoId, CancellationToken ct)
    {
        Atualizar(eventoId, e => e with
        {
            Status = StatusEvento.Processado,
            ProcessadoEm = DateTimeOffset.UtcNow,
            Erro = null,
        });
        return Task.CompletedTask;
    }

    public Task RegistrarFalhaAsync(
        string eventoId, string erro, bool definitiva, CancellationToken ct)
    {
        Atualizar(eventoId, e => e with
        {
            Tentativas = e.Tentativas + 1,
            Erro = erro,
            Status = definitiva ? StatusEvento.Falhou : StatusEvento.Recebido,
        });
        return Task.CompletedTask;
    }

    private void Atualizar(string eventoId, Func<EventoPagamento, EventoPagamento> mudanca)
    {
        if (_eventos.TryGetValue(eventoId, out var atual))
            _eventos[eventoId] = mudanca(atual);
    }
}
