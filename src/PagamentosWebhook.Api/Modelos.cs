namespace PagamentosWebhook.Api;

/// <summary>Payload recebido no webhook de pagamento.</summary>
public sealed record WebhookPagamento(
    string? EventoId,
    string? Tipo,
    string? PagamentoId,
    long ValorCentavos,
    string? Moeda,
    DateTimeOffset? OcorridoEm);

/// <summary>
/// Evento persistido, com o estado do processamento. Os campos de
/// reivindicação (locação/lease) dizem qual instância está processando
/// e até quando essa posse vale; expirada a locação, outra instância
/// pode assumir o evento sem duplicar o efeito.
/// </summary>
public sealed record EventoPagamento(
    string EventoId,
    string Tipo,
    string PagamentoId,
    long ValorCentavos,
    string Moeda,
    DateTimeOffset OcorridoEm,
    string Status,
    int Tentativas,
    string? Erro,
    DateTimeOffset RecebidoEm,
    DateTimeOffset? ProcessadoEm,
    string? ReivindicadoPor = null,
    DateTimeOffset? ReivindicadoAte = null,
    DateTimeOffset? ProximaTentativaEm = null);

public static class StatusEvento
{
    public const string Recebido = "recebido";
    public const string Processando = "processando";
    public const string Processado = "processado";
    public const string Falhou = "falhou";
}

public static class TiposEvento
{
    public const string Aprovado = "pagamento.aprovado";
    public const string Recusado = "pagamento.recusado";
    public const string Estornado = "pagamento.estornado";

    public static readonly string[] Todos = [Aprovado, Recusado, Estornado];
}

/// <summary>
/// Normalização de datas. O PostgreSQL guarda TIMESTAMPTZ com precisão
/// de microssegundo (6 casas), enquanto o .NET trabalha com ticks de
/// 100 ns (7 casas). Sem normalizar, um replay idêntico com fração de
/// segundo além do microssegundo compararia diferente do valor gravado
/// (o banco arredonda) e viraria um 409 falso. Normalizar na entrada
/// (UTC + truncar para microssegundo) faz o valor em memória ser
/// exatamente o valor que o banco consegue guardar.
/// </summary>
public static class DatasUtc
{
    public static DateTimeOffset Normalizar(DateTimeOffset valor)
    {
        var utc = valor.ToUniversalTime();
        // 10 ticks = 1 microssegundo: descarta o dígito que o banco
        // não consegue guardar, em vez de deixar o banco arredondar.
        var ticks = utc.Ticks - utc.Ticks % 10;
        return new DateTimeOffset(ticks, TimeSpan.Zero);
    }

    public static DateTimeOffset? Normalizar(DateTimeOffset? valor) =>
        valor is null ? null : Normalizar(valor.Value);

    public static DateTimeOffset Agora() => Normalizar(DateTimeOffset.UtcNow);
}
