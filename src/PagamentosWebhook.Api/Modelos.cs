namespace PagamentosWebhook.Api;

/// <summary>Payload recebido no webhook de pagamento.</summary>
public sealed record WebhookPagamento(
    string? EventoId,
    string? Tipo,
    string? PagamentoId,
    long ValorCentavos,
    string? Moeda,
    DateTimeOffset? OcorridoEm);

/// <summary>Evento persistido, com o estado do processamento.</summary>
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
    DateTimeOffset? ProcessadoEm);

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
