using Npgsql;
using PagamentosWebhook.Api;
using Xunit;

namespace PagamentosWebhook.Tests;

/// <summary>
/// Testes contra PostgreSQL real (Npgsql), incluindo precisão de
/// data do TIMESTAMPTZ e reivindicação concorrente entre instâncias.
/// Rodam quando TEST_POSTGRES_CONNECTION está definida (a CI define,
/// com um serviço PostgreSQL 16); sem ela, são pulados — nunca
/// fingem ter rodado. Cada teste usa um schema próprio e o apaga no
/// fim, então podem rodar em paralelo no mesmo banco.
/// </summary>
public class TestesPostgres : IAsyncLifetime
{
    private static readonly string? ConnectionString =
        Environment.GetEnvironmentVariable("TEST_POSTGRES_CONNECTION");

    private readonly string _schema =
        "teste_" + Guid.NewGuid().ToString("N")[..16];
    private RepositorioPostgres _repositorio = null!;

    public async ValueTask InitializeAsync()
    {
        if (ConnectionString is null)
            return;
        _repositorio = new RepositorioPostgres(ConnectionString, _schema);
        await _repositorio.GarantirSchemaAsync(CancellationToken.None);
    }

    public async ValueTask DisposeAsync()
    {
        if (ConnectionString is null)
            return;
        await using var conexao = new NpgsqlConnection(ConnectionString);
        await conexao.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"DROP SCHEMA IF EXISTS \"{_schema}\" CASCADE", conexao);
        await cmd.ExecuteNonQueryAsync();
    }

    private static void ExigirBanco()
    {
        if (ConnectionString is null)
            Assert.Skip(
                "TEST_POSTGRES_CONNECTION não definida; teste de " +
                "PostgreSQL real pulado (a CI define).");
    }

    private static EventoPagamento Evento(string id = "evt_pg_1") => new(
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
    public async Task DataSobreviveAoBancoNaPrecisaoDeMicrossegundo()
    {
        ExigirBanco();
        // 12:00 -03:00 com fração de 7 casas: o TIMESTAMPTZ guarda
        // 15:00 UTC com 6 casas. O valor lido tem que ser exatamente
        // o normalizado, para o replay não virar 409 falso.
        var ocorrido = new DateTimeOffset(
            2026, 12, 30, 12, 0, 0, TimeSpan.FromHours(-3)).AddTicks(1_234_567);
        await _repositorio.TentarInserirAsync(
            Evento() with { OcorridoEm = ocorrido }, CancellationToken.None);

        var salvo = await _repositorio.ObterAsync("evt_pg_1", CancellationToken.None);

        Assert.Equal(DatasUtc.Normalizar(ocorrido), salvo!.OcorridoEm);
        Assert.Equal(TimeSpan.Zero, salvo.OcorridoEm.Offset);
        // Duplicado continua recusado pela chave primária.
        Assert.False(await _repositorio.TentarInserirAsync(
            Evento() with { OcorridoEm = ocorrido }, CancellationToken.None));
    }

    [Fact]
    public async Task ReivindicacaoConcorrenteTemUmSoVencedor()
    {
        ExigirBanco();
        await _repositorio.TentarInserirAsync(Evento(), CancellationToken.None);

        // Oito "instâncias" (conexões distintas) reivindicando juntas.
        var tentativas = Enumerable.Range(0, 8).Select(i =>
        {
            var instancia = new RepositorioPostgres(ConnectionString!, _schema);
            return instancia.TentarReivindicarAsync(
                "evt_pg_1", $"instancia-{i}", TimeSpan.FromMinutes(1),
                CancellationToken.None);
        });
        var resultados = await Task.WhenAll(tentativas);

        Assert.Single(resultados, r => r is not null);
    }

    [Fact]
    public async Task LocacaoValidaNaoEhRoubadaEExpiradaEhAssumidaComFencing()
    {
        ExigirBanco();
        await _repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        Assert.NotNull(await _repositorio.TentarReivindicarAsync(
            "evt_pg_1", "instancia-a", TimeSpan.FromMilliseconds(300),
            CancellationToken.None));

        // Instância recém-subida não rouba locação válida.
        Assert.Null(await _repositorio.TentarReivindicarAsync(
            "evt_pg_1", "instancia-b", TimeSpan.FromMinutes(1),
            CancellationToken.None));
        Assert.Empty(await _repositorio.ListarDevidosAsync(10, CancellationToken.None));

        await Task.Delay(500, TestContext.Current.CancellationToken);
        Assert.Contains("evt_pg_1",
            await _repositorio.ListarDevidosAsync(10, CancellationToken.None));
        Assert.NotNull(await _repositorio.TentarReivindicarAsync(
            "evt_pg_1", "instancia-b", TimeSpan.FromMinutes(1),
            CancellationToken.None));

        // Fencing: A não conclui nem falha o evento de B.
        Assert.False(await _repositorio.MarcarProcessadoAsync(
            "evt_pg_1", "instancia-a", CancellationToken.None));
        Assert.True(await _repositorio.MarcarProcessadoAsync(
            "evt_pg_1", "instancia-b", CancellationToken.None));
        var salvo = await _repositorio.ObterAsync("evt_pg_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Processado, salvo!.Status);
        Assert.NotNull(salvo.ProcessadoEm);
    }

    [Fact]
    public async Task BackoffGravadoTiraEventoDaListaDeDevidos()
    {
        ExigirBanco();
        await _repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        Assert.NotNull(await _repositorio.TentarReivindicarAsync(
            "evt_pg_1", "instancia-a", TimeSpan.FromMinutes(1),
            CancellationToken.None));

        Assert.True(await _repositorio.RegistrarFalhaAsync(
            "evt_pg_1", "instancia-a", "provedor fora do ar",
            definitiva: false, TimeSpan.FromMinutes(10),
            CancellationToken.None));

        var salvo = await _repositorio.ObterAsync("evt_pg_1", CancellationToken.None);
        Assert.Equal(StatusEvento.Recebido, salvo!.Status);
        Assert.Equal(1, salvo.Tentativas);
        Assert.NotNull(salvo.ProximaTentativaEm);
        Assert.Empty(await _repositorio.ListarDevidosAsync(10, CancellationToken.None));
        Assert.Null(await _repositorio.TentarReivindicarAsync(
            "evt_pg_1", "instancia-b", TimeSpan.FromMinutes(1),
            CancellationToken.None));
    }

    [Fact]
    public async Task EfeitoDeConciliacaoEhIdempotenteNoBanco()
    {
        ExigirBanco();
        var evento = Evento();
        Assert.True(await _repositorio.RegistrarEfeitoConciliacaoAsync(
            evento, CancellationToken.None));
        Assert.False(await _repositorio.RegistrarEfeitoConciliacaoAsync(
            evento, CancellationToken.None));
        Assert.Equal(1, await _repositorio.ContarEfeitosConciliacaoAsync(
            "evt_pg_1", CancellationToken.None));
    }

    [Fact]
    public async Task DoisProcessadoresComBancoConciliamUmaVezSo()
    {
        ExigirBanco();
        await _repositorio.TentarInserirAsync(Evento(), CancellationToken.None);
        var chamadas = 0;
        async Task Conciliar(EventoPagamento evento, CancellationToken ct)
        {
            Interlocked.Increment(ref chamadas);
            await Task.Delay(150, ct);
            await _repositorio.RegistrarEfeitoConciliacaoAsync(evento, ct);
        }
        var primeiro = new ProcessadorEventos(_repositorio, Conciliar);
        var segundo = new ProcessadorEventos(
            new RepositorioPostgres(ConnectionString!, _schema), Conciliar);

        await Task.WhenAll(
            primeiro.ProcessarAsync("evt_pg_1", CancellationToken.None),
            segundo.ProcessarAsync("evt_pg_1", CancellationToken.None));

        Assert.Equal(1, chamadas);
        Assert.Equal(1, await _repositorio.ContarEfeitosConciliacaoAsync(
            "evt_pg_1", CancellationToken.None));
    }

    [Fact]
    public async Task MigraTabelaAntigaSemColunasDeLocacao()
    {
        ExigirBanco();
        // Recria o schema como era antes da locação, com um evento
        // preso em "processando" (interrompido), e garante que a
        // subida migra e o evento volta a ser reivindicável.
        var schemaAntigo = "teste_antigo_" + Guid.NewGuid().ToString("N")[..12];
        try
        {
            await using (var conexao = new NpgsqlConnection(ConnectionString))
            {
                await conexao.OpenAsync(TestContext.Current.CancellationToken);
                await using var cmd = new NpgsqlCommand(
                    $"""
                    CREATE SCHEMA "{schemaAntigo}";
                    CREATE TABLE "{schemaAntigo}".eventos_pagamento (
                        evento_id TEXT PRIMARY KEY,
                        tipo TEXT NOT NULL,
                        pagamento_id TEXT NOT NULL,
                        valor_centavos BIGINT NOT NULL,
                        moeda TEXT NOT NULL,
                        ocorrido_em TIMESTAMPTZ NOT NULL,
                        status TEXT NOT NULL,
                        tentativas INT NOT NULL DEFAULT 0,
                        erro TEXT NULL,
                        recebido_em TIMESTAMPTZ NOT NULL,
                        processado_em TIMESTAMPTZ NULL
                    );
                    INSERT INTO "{schemaAntigo}".eventos_pagamento VALUES
                        ('evt_legado', 'pagamento.aprovado', 'pag_1', 5000,
                         'BRL', now(), 'processando', 0, NULL, now(), NULL);
                    """, conexao);
                await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }

            var migrado = new RepositorioPostgres(ConnectionString!, schemaAntigo);
            await migrado.GarantirSchemaAsync(CancellationToken.None);

            var reivindicado = await migrado.TentarReivindicarAsync(
                "evt_legado", "instancia-nova", TimeSpan.FromMinutes(1),
                CancellationToken.None);
            Assert.NotNull(reivindicado);
            Assert.Equal("instancia-nova", reivindicado!.ReivindicadoPor);
        }
        finally
        {
            await using var conexao = new NpgsqlConnection(ConnectionString);
            await conexao.OpenAsync(CancellationToken.None);
            await using var cmd = new NpgsqlCommand(
                $"DROP SCHEMA IF EXISTS \"{schemaAntigo}\" CASCADE", conexao);
            await cmd.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }
}
