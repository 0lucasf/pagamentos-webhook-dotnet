using Npgsql;
using NpgsqlTypes;

namespace PagamentosWebhook.Api;

/// <summary>
/// Persistência dos eventos. A tabela de eventos é também a fila
/// durável (padrão inbox): o evento só é aceito depois de gravado, e
/// qualquer instância encontra o trabalho pendente varrendo a tabela —
/// não existe estado essencial só na memória de um processo.
///
/// A posse de um evento em processamento é uma locação (lease) com
/// dono e expiração. Só o dono pode concluir/falhar o evento
/// (fencing): se a locação expirar e outra instância assumir, a
/// instância antiga não sobrescreve o resultado da nova.
/// </summary>
public interface IRepositorioEventos
{
    /// <summary>
    /// Insere o evento se o eventoId ainda não existir.
    /// Retorna true quando inseriu; false quando já existia (duplicado).
    /// </summary>
    Task<bool> TentarInserirAsync(EventoPagamento evento, CancellationToken ct);

    Task<EventoPagamento?> ObterAsync(string eventoId, CancellationToken ct);

    /// <summary>
    /// Eventos devidos agora: recebidos cuja próxima tentativa já
    /// venceu, ou em processamento com locação expirada (instância
    /// caiu ou travou). Evento com locação válida de outra instância
    /// nunca entra aqui.
    /// </summary>
    Task<IReadOnlyList<string>> ListarDevidosAsync(int limite, CancellationToken ct);

    /// <summary>
    /// Reivindica o evento para <paramref name="dono"/> por
    /// <paramref name="locacao"/>, numa única transição atômica.
    /// Retorna o evento reivindicado, ou null se outra instância é a
    /// dona, se a próxima tentativa ainda não venceu ou se o evento já
    /// foi concluído.
    /// </summary>
    Task<EventoPagamento?> TentarReivindicarAsync(
        string eventoId, string dono, TimeSpan locacao, CancellationToken ct);

    /// <summary>Estende a locação do dono atual. False se a posse já foi perdida.</summary>
    Task<bool> RenovarReivindicacaoAsync(
        string eventoId, string dono, TimeSpan locacao, CancellationToken ct);

    /// <summary>
    /// Devolve o evento para "recebido" (desligamento gracioso no meio
    /// do processamento), para outra instância assumir sem esperar a
    /// locação expirar. Só o dono consegue.
    /// </summary>
    Task<bool> LiberarReivindicacaoAsync(string eventoId, string dono, CancellationToken ct);

    /// <summary>Marca processado. Só o dono da locação consegue (fencing).</summary>
    Task<bool> MarcarProcessadoAsync(string eventoId, string dono, CancellationToken ct);

    /// <summary>
    /// Registra a falha e agenda a próxima tentativa para daqui a
    /// <paramref name="espera"/> (backoff durável, gravado no banco).
    /// Só o dono da locação consegue (fencing).
    /// </summary>
    Task<bool> RegistrarFalhaAsync(
        string eventoId, string dono, string erro, bool definitiva,
        TimeSpan espera, CancellationToken ct);

    /// <summary>
    /// Registra o efeito da conciliação de forma idempotente: a chave
    /// é o eventoId, então repetir a conciliação do mesmo evento (por
    /// exemplo após uma queda entre o efeito e a marcação de
    /// processado) não cria um segundo efeito. Retorna true quando o
    /// efeito foi registrado agora; false quando já existia.
    /// </summary>
    Task<bool> RegistrarEfeitoConciliacaoAsync(EventoPagamento evento, CancellationToken ct);

    /// <summary>Quantos efeitos de conciliação existem para o evento (0 ou 1).</summary>
    Task<int> ContarEfeitosConciliacaoAsync(string eventoId, CancellationToken ct);
}

/// <summary>
/// Persistência em PostgreSQL, com SQL parametrizado. Os prazos de
/// locação e de próxima tentativa usam o relógio do banco (now()),
/// para instâncias com relógios dessincronizados não brigarem pela
/// posse do mesmo evento.
/// </summary>
public sealed class RepositorioPostgres : IRepositorioEventos
{
    private const string Colunas =
        "evento_id, tipo, pagamento_id, valor_centavos, moeda, ocorrido_em, " +
        "status, tentativas, erro, recebido_em, processado_em, " +
        "reivindicado_por, reivindicado_ate, proxima_tentativa_em";

    // Condição de "devido": recebido e sem espera pendente, ou
    // processando com locação expirada/ausente (linha anterior à
    // locação existir é tratada como interrompida).
    private const string CondicaoDevido =
        "((status = 'recebido' AND (proxima_tentativa_em IS NULL " +
        "    OR proxima_tentativa_em <= now())) " +
        " OR (status = 'processando' AND (reivindicado_ate IS NULL " +
        "    OR reivindicado_ate < now())))";

    private readonly string _connectionString;
    private readonly string? _schema;

    /// <param name="schema">
    /// Schema opcional (usado pelos testes para isolar cada execução
    /// num banco compartilhado). Só letras minúsculas, dígitos e _.
    /// </param>
    public RepositorioPostgres(string connectionString, string? schema = null)
    {
        if (schema is not null &&
            (schema.Length == 0 || schema.Any(c => c is not (>= 'a' and <= 'z' or >= '0' and <= '9' or '_'))))
            throw new ArgumentException("Nome de schema inválido.", nameof(schema));

        _schema = schema;
        _connectionString = schema is null
            ? connectionString
            : new NpgsqlConnectionStringBuilder(connectionString)
            {
                SearchPath = schema,
            }.ConnectionString;
    }

    public async Task GarantirSchemaAsync(CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(_connectionString);
        await conexao.OpenAsync(ct);
        var criarSchema = _schema is null
            ? ""
            : $"""CREATE SCHEMA IF NOT EXISTS "{_schema}";""";
        await using var cmd = new NpgsqlCommand(
            $$"""
            {{criarSchema}}
            CREATE TABLE IF NOT EXISTS eventos_pagamento (
                evento_id            TEXT PRIMARY KEY,
                tipo                 TEXT NOT NULL,
                pagamento_id         TEXT NOT NULL,
                valor_centavos       BIGINT NOT NULL CHECK (valor_centavos > 0),
                moeda                TEXT NOT NULL,
                ocorrido_em          TIMESTAMPTZ NOT NULL,
                status               TEXT NOT NULL,
                tentativas           INT NOT NULL DEFAULT 0,
                erro                 TEXT NULL,
                recebido_em          TIMESTAMPTZ NOT NULL,
                processado_em        TIMESTAMPTZ NULL,
                reivindicado_por     TEXT NULL,
                reivindicado_ate     TIMESTAMPTZ NULL,
                proxima_tentativa_em TIMESTAMPTZ NULL
            );
            -- Migração de bancos criados antes da locação/backoff.
            ALTER TABLE eventos_pagamento
                ADD COLUMN IF NOT EXISTS reivindicado_por TEXT NULL,
                ADD COLUMN IF NOT EXISTS reivindicado_ate TIMESTAMPTZ NULL,
                ADD COLUMN IF NOT EXISTS proxima_tentativa_em TIMESTAMPTZ NULL;
            CREATE INDEX IF NOT EXISTS ix_eventos_devidos
                ON eventos_pagamento (status, proxima_tentativa_em);
            CREATE INDEX IF NOT EXISTS ix_eventos_locacao
                ON eventos_pagamento (status, reivindicado_ate);
            -- Ledger do efeito da conciliação (simulada neste projeto):
            -- uma linha por evento, chaveada pelo eventoId.
            CREATE TABLE IF NOT EXISTS efeitos_conciliacao (
                evento_id      TEXT PRIMARY KEY,
                pagamento_id   TEXT NOT NULL,
                tipo           TEXT NOT NULL,
                valor_centavos BIGINT NOT NULL,
                moeda          TEXT NOT NULL,
                registrado_em  TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            """, conexao);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<bool> TentarInserirAsync(EventoPagamento evento, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(_connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            $"""
            INSERT INTO eventos_pagamento ({Colunas})
            VALUES (@evento_id, @tipo, @pagamento_id, @valor_centavos, @moeda,
                    @ocorrido_em, @status, @tentativas, @erro, @recebido_em,
                    @processado_em, @reivindicado_por, @reivindicado_ate,
                    @proxima_tentativa_em)
            ON CONFLICT (evento_id) DO NOTHING
            """, conexao);
        cmd.Parameters.AddWithValue("evento_id", evento.EventoId);
        cmd.Parameters.AddWithValue("tipo", evento.Tipo);
        cmd.Parameters.AddWithValue("pagamento_id", evento.PagamentoId);
        cmd.Parameters.AddWithValue("valor_centavos", evento.ValorCentavos);
        cmd.Parameters.AddWithValue("moeda", evento.Moeda);
        // Normalizado antes de gravar: o valor em memória passa a ser
        // exatamente o que o TIMESTAMPTZ consegue guardar (UTC,
        // microssegundo), e o replay compara igual.
        AdicionarData(cmd, "ocorrido_em", DatasUtc.Normalizar(evento.OcorridoEm));
        cmd.Parameters.AddWithValue("status", evento.Status);
        cmd.Parameters.AddWithValue("tentativas", evento.Tentativas);
        cmd.Parameters.AddWithValue("erro", (object?)evento.Erro ?? DBNull.Value);
        AdicionarData(cmd, "recebido_em", DatasUtc.Normalizar(evento.RecebidoEm));
        AdicionarData(cmd, "processado_em", DatasUtc.Normalizar(evento.ProcessadoEm));
        cmd.Parameters.AddWithValue("reivindicado_por",
            (object?)evento.ReivindicadoPor ?? DBNull.Value);
        AdicionarData(cmd, "reivindicado_ate", DatasUtc.Normalizar(evento.ReivindicadoAte));
        AdicionarData(cmd, "proxima_tentativa_em",
            DatasUtc.Normalizar(evento.ProximaTentativaEm));

        // ON CONFLICT DO NOTHING: 1 linha = inseriu, 0 = duplicado.
        // A chave primária é quem garante a idempotência, mesmo com
        // duas requisições simultâneas com o mesmo eventoId.
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    public async Task<EventoPagamento?> ObterAsync(string eventoId, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(_connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            $"SELECT {Colunas} FROM eventos_pagamento WHERE evento_id = @evento_id",
            conexao);
        cmd.Parameters.AddWithValue("evento_id", eventoId);

        await using var leitor = await cmd.ExecuteReaderAsync(ct);
        return await leitor.ReadAsync(ct) ? LerEvento(leitor) : null;
    }

    public async Task<IReadOnlyList<string>> ListarDevidosAsync(
        int limite, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(_connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT evento_id FROM eventos_pagamento
            WHERE {CondicaoDevido}
            ORDER BY recebido_em
            LIMIT @limite
            """, conexao);
        cmd.Parameters.AddWithValue("limite", limite);

        var devidos = new List<string>();
        await using var leitor = await cmd.ExecuteReaderAsync(ct);
        while (await leitor.ReadAsync(ct))
            devidos.Add(leitor.GetString(0));
        return devidos;
    }

    public async Task<EventoPagamento?> TentarReivindicarAsync(
        string eventoId, string dono, TimeSpan locacao, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(_connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            $"""
            UPDATE eventos_pagamento
            SET status = 'processando',
                reivindicado_por = @dono,
                reivindicado_ate = now() + @locacao,
                proxima_tentativa_em = NULL
            WHERE evento_id = @evento_id AND {CondicaoDevido}
            RETURNING {Colunas}
            """, conexao);
        cmd.Parameters.AddWithValue("dono", dono);
        cmd.Parameters.AddWithValue("locacao", locacao);
        cmd.Parameters.AddWithValue("evento_id", eventoId);

        // UPDATE condicional em uma única instrução: mesmo com várias
        // instâncias simultâneas, só uma altera a linha e recebe o
        // evento; as demais não recebem linha nenhuma. Uma instância
        // que acabou de subir NÃO reabre evento com locação válida de
        // outra — só assume depois que a locação expira.
        await using var leitor = await cmd.ExecuteReaderAsync(ct);
        return await leitor.ReadAsync(ct) ? LerEvento(leitor) : null;
    }

    public Task<bool> RenovarReivindicacaoAsync(
        string eventoId, string dono, TimeSpan locacao, CancellationToken ct) =>
        AtualizarComoDonoAsync(
            """
            UPDATE eventos_pagamento
            SET reivindicado_ate = now() + @locacao
            WHERE evento_id = @evento_id AND status = 'processando'
              AND reivindicado_por = @dono
            """,
            eventoId, dono, ct,
            cmd => cmd.Parameters.AddWithValue("locacao", locacao));

    public Task<bool> LiberarReivindicacaoAsync(
        string eventoId, string dono, CancellationToken ct) =>
        AtualizarComoDonoAsync(
            """
            UPDATE eventos_pagamento
            SET status = 'recebido', reivindicado_por = NULL,
                reivindicado_ate = NULL, proxima_tentativa_em = NULL
            WHERE evento_id = @evento_id AND status = 'processando'
              AND reivindicado_por = @dono
            """,
            eventoId, dono, ct);

    public Task<bool> MarcarProcessadoAsync(
        string eventoId, string dono, CancellationToken ct) =>
        AtualizarComoDonoAsync(
            """
            UPDATE eventos_pagamento
            SET status = 'processado', processado_em = now(), erro = NULL,
                reivindicado_por = NULL, reivindicado_ate = NULL,
                proxima_tentativa_em = NULL
            WHERE evento_id = @evento_id AND status = 'processando'
              AND reivindicado_por = @dono
            """,
            eventoId, dono, ct);

    public Task<bool> RegistrarFalhaAsync(
        string eventoId, string dono, string erro, bool definitiva,
        TimeSpan espera, CancellationToken ct) =>
        AtualizarComoDonoAsync(
            """
            UPDATE eventos_pagamento
            SET tentativas = tentativas + 1,
                erro = @erro,
                status = @status,
                reivindicado_por = NULL,
                reivindicado_ate = NULL,
                proxima_tentativa_em = CASE WHEN @definitiva
                    THEN NULL ELSE now() + @espera END
            WHERE evento_id = @evento_id AND status = 'processando'
              AND reivindicado_por = @dono
            """,
            eventoId, dono, ct,
            cmd =>
            {
                cmd.Parameters.AddWithValue("erro", erro);
                cmd.Parameters.AddWithValue("status",
                    definitiva ? StatusEvento.Falhou : StatusEvento.Recebido);
                cmd.Parameters.AddWithValue("definitiva", definitiva);
                cmd.Parameters.AddWithValue("espera", espera);
            });

    public async Task<bool> RegistrarEfeitoConciliacaoAsync(
        EventoPagamento evento, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(_connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO efeitos_conciliacao
                (evento_id, pagamento_id, tipo, valor_centavos, moeda)
            VALUES (@evento_id, @pagamento_id, @tipo, @valor_centavos, @moeda)
            ON CONFLICT (evento_id) DO NOTHING
            """, conexao);
        cmd.Parameters.AddWithValue("evento_id", evento.EventoId);
        cmd.Parameters.AddWithValue("pagamento_id", evento.PagamentoId);
        cmd.Parameters.AddWithValue("tipo", evento.Tipo);
        cmd.Parameters.AddWithValue("valor_centavos", evento.ValorCentavos);
        cmd.Parameters.AddWithValue("moeda", evento.Moeda);
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    public async Task<int> ContarEfeitosConciliacaoAsync(
        string eventoId, CancellationToken ct)
    {
        await using var conexao = new NpgsqlConnection(_connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM efeitos_conciliacao WHERE evento_id = @evento_id",
            conexao);
        cmd.Parameters.AddWithValue("evento_id", eventoId);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct));
    }

    // Fencing: toda transição de saída do "processando" exige ser o
    // dono da locação. Quem perdeu a posse altera 0 linhas.
    private async Task<bool> AtualizarComoDonoAsync(
        string sql, string eventoId, string dono, CancellationToken ct,
        Action<NpgsqlCommand>? parametros = null)
    {
        await using var conexao = new NpgsqlConnection(_connectionString);
        await conexao.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conexao);
        cmd.Parameters.AddWithValue("evento_id", eventoId);
        cmd.Parameters.AddWithValue("dono", dono);
        parametros?.Invoke(cmd);
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    private static void AdicionarData(
        NpgsqlCommand cmd, string nome, DateTimeOffset? valor)
    {
        var parametro = cmd.Parameters.Add(nome, NpgsqlDbType.TimestampTz);
        parametro.Value = (object?)valor ?? DBNull.Value;
    }

    private static EventoPagamento LerEvento(NpgsqlDataReader leitor) => new(
        EventoId: leitor.GetString(0),
        Tipo: leitor.GetString(1),
        PagamentoId: leitor.GetString(2),
        ValorCentavos: leitor.GetInt64(3),
        Moeda: leitor.GetString(4),
        OcorridoEm: DatasUtc.Normalizar(leitor.GetFieldValue<DateTimeOffset>(5)),
        Status: leitor.GetString(6),
        Tentativas: leitor.GetInt32(7),
        Erro: leitor.IsDBNull(8) ? null : leitor.GetString(8),
        RecebidoEm: DatasUtc.Normalizar(leitor.GetFieldValue<DateTimeOffset>(9)),
        ProcessadoEm: leitor.IsDBNull(10)
            ? null
            : DatasUtc.Normalizar(leitor.GetFieldValue<DateTimeOffset>(10)),
        ReivindicadoPor: leitor.IsDBNull(11) ? null : leitor.GetString(11),
        ReivindicadoAte: leitor.IsDBNull(12)
            ? null
            : DatasUtc.Normalizar(leitor.GetFieldValue<DateTimeOffset>(12)),
        ProximaTentativaEm: leitor.IsDBNull(13)
            ? null
            : DatasUtc.Normalizar(leitor.GetFieldValue<DateTimeOffset>(13)));
}

/// <summary>
/// Implementação em memória, usada nos testes automatizados e no
/// desenvolvimento rápido. Não substitui o PostgreSQL em uso real:
/// some ao reiniciar o processo (por isso produção exige o banco).
/// Um cadeado serializa as transições, espelhando a atomicidade dos
/// UPDATEs condicionais do PostgreSQL.
/// </summary>
public sealed class RepositorioMemoria : IRepositorioEventos
{
    private readonly object _cadeado = new();
    private readonly Dictionary<string, EventoPagamento> _eventos = new();
    private readonly HashSet<string> _efeitos = new();

    public Task<bool> TentarInserirAsync(EventoPagamento evento, CancellationToken ct)
    {
        lock (_cadeado)
        {
            // Mesma normalização do PostgreSQL, para o comportamento
            // (inclusive a comparação de replay) ser idêntico.
            var normalizado = evento with
            {
                OcorridoEm = DatasUtc.Normalizar(evento.OcorridoEm),
                RecebidoEm = DatasUtc.Normalizar(evento.RecebidoEm),
                ProcessadoEm = DatasUtc.Normalizar(evento.ProcessadoEm),
                ReivindicadoAte = DatasUtc.Normalizar(evento.ReivindicadoAte),
                ProximaTentativaEm = DatasUtc.Normalizar(evento.ProximaTentativaEm),
            };
            return Task.FromResult(_eventos.TryAdd(evento.EventoId, normalizado));
        }
    }

    public Task<EventoPagamento?> ObterAsync(string eventoId, CancellationToken ct)
    {
        lock (_cadeado)
            return Task.FromResult(_eventos.GetValueOrDefault(eventoId));
    }

    public Task<IReadOnlyList<string>> ListarDevidosAsync(int limite, CancellationToken ct)
    {
        lock (_cadeado)
        {
            var agora = DatasUtc.Agora();
            return Task.FromResult<IReadOnlyList<string>>(_eventos.Values
                .Where(e => Devido(e, agora))
                .OrderBy(e => e.RecebidoEm)
                .Take(limite)
                .Select(e => e.EventoId)
                .ToList());
        }
    }

    public Task<EventoPagamento?> TentarReivindicarAsync(
        string eventoId, string dono, TimeSpan locacao, CancellationToken ct)
    {
        lock (_cadeado)
        {
            var agora = DatasUtc.Agora();
            if (!_eventos.TryGetValue(eventoId, out var atual) || !Devido(atual, agora))
                return Task.FromResult<EventoPagamento?>(null);

            var reivindicado = atual with
            {
                Status = StatusEvento.Processando,
                ReivindicadoPor = dono,
                ReivindicadoAte = DatasUtc.Normalizar(agora + locacao),
                ProximaTentativaEm = null,
            };
            _eventos[eventoId] = reivindicado;
            return Task.FromResult<EventoPagamento?>(reivindicado);
        }
    }

    public Task<bool> RenovarReivindicacaoAsync(
        string eventoId, string dono, TimeSpan locacao, CancellationToken ct) =>
        AtualizarComoDono(eventoId, dono, atual => atual with
        {
            ReivindicadoAte = DatasUtc.Normalizar(DatasUtc.Agora() + locacao),
        });

    public Task<bool> LiberarReivindicacaoAsync(
        string eventoId, string dono, CancellationToken ct) =>
        AtualizarComoDono(eventoId, dono, atual => atual with
        {
            Status = StatusEvento.Recebido,
            ReivindicadoPor = null,
            ReivindicadoAte = null,
            ProximaTentativaEm = null,
        });

    public Task<bool> MarcarProcessadoAsync(
        string eventoId, string dono, CancellationToken ct) =>
        AtualizarComoDono(eventoId, dono, atual => atual with
        {
            Status = StatusEvento.Processado,
            ProcessadoEm = DatasUtc.Agora(),
            Erro = null,
            ReivindicadoPor = null,
            ReivindicadoAte = null,
            ProximaTentativaEm = null,
        });

    public Task<bool> RegistrarFalhaAsync(
        string eventoId, string dono, string erro, bool definitiva,
        TimeSpan espera, CancellationToken ct) =>
        AtualizarComoDono(eventoId, dono, atual => atual with
        {
            Tentativas = atual.Tentativas + 1,
            Erro = erro,
            Status = definitiva ? StatusEvento.Falhou : StatusEvento.Recebido,
            ReivindicadoPor = null,
            ReivindicadoAte = null,
            ProximaTentativaEm = definitiva
                ? null
                : DatasUtc.Normalizar(DatasUtc.Agora() + espera),
        });

    public Task<bool> RegistrarEfeitoConciliacaoAsync(
        EventoPagamento evento, CancellationToken ct)
    {
        lock (_cadeado)
            return Task.FromResult(_efeitos.Add(evento.EventoId));
    }

    public Task<int> ContarEfeitosConciliacaoAsync(string eventoId, CancellationToken ct)
    {
        lock (_cadeado)
            return Task.FromResult(_efeitos.Contains(eventoId) ? 1 : 0);
    }

    private static bool Devido(EventoPagamento evento, DateTimeOffset agora) =>
        evento.Status switch
        {
            StatusEvento.Recebido =>
                evento.ProximaTentativaEm is null || evento.ProximaTentativaEm <= agora,
            StatusEvento.Processando =>
                evento.ReivindicadoAte is null || evento.ReivindicadoAte < agora,
            _ => false,
        };

    private Task<bool> AtualizarComoDono(
        string eventoId, string dono, Func<EventoPagamento, EventoPagamento> mudanca)
    {
        lock (_cadeado)
        {
            if (!_eventos.TryGetValue(eventoId, out var atual) ||
                atual.Status != StatusEvento.Processando ||
                atual.ReivindicadoPor != dono)
                return Task.FromResult(false);

            _eventos[eventoId] = mudanca(atual);
            return Task.FromResult(true);
        }
    }
}
