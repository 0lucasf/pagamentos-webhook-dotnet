namespace PagamentosWebhook.Api;

public static class Validacao
{
    private const int TamanhoMaximoId = 100;
    private const long ValorMaximoCentavos = 100_000_000_00; // R$ 100 milhões

    /// <summary>Retorna a lista de erros do payload; vazia quando está válido.</summary>
    public static IReadOnlyList<string> Validar(WebhookPagamento payload)
    {
        var erros = new List<string>();

        if (string.IsNullOrWhiteSpace(payload.EventoId))
            erros.Add("eventoId é obrigatório.");
        else if (payload.EventoId.Length > TamanhoMaximoId)
            erros.Add($"eventoId deve ter no máximo {TamanhoMaximoId} caracteres.");

        if (string.IsNullOrWhiteSpace(payload.Tipo))
            erros.Add("tipo é obrigatório.");
        else if (!TiposEvento.Todos.Contains(payload.Tipo))
            erros.Add($"tipo deve ser um de: {string.Join(", ", TiposEvento.Todos)}.");

        if (string.IsNullOrWhiteSpace(payload.PagamentoId))
            erros.Add("pagamentoId é obrigatório.");
        else if (payload.PagamentoId.Length > TamanhoMaximoId)
            erros.Add($"pagamentoId deve ter no máximo {TamanhoMaximoId} caracteres.");

        if (payload.ValorCentavos <= 0)
            erros.Add("valorCentavos deve ser maior que zero.");
        else if (payload.ValorCentavos > ValorMaximoCentavos)
            erros.Add("valorCentavos acima do limite aceito.");

        if (string.IsNullOrWhiteSpace(payload.Moeda))
            erros.Add("moeda é obrigatória.");
        else if (!string.Equals(payload.Moeda, "BRL", StringComparison.OrdinalIgnoreCase))
            erros.Add("moeda deve ser BRL.");

        if (payload.OcorridoEm is null)
            erros.Add("ocorridoEm é obrigatório.");

        return erros;
    }
}
