using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace PagamentosWebhook.Api;

/// <summary>
/// Autenticação do webhook por assinatura HMAC-SHA256, no padrão que
/// provedores reais usam (Stripe e afins):
///
/// - Header <c>X-Webhook-Timestamp</c>: instante do envio, em segundos
///   Unix.
/// - Header <c>X-Webhook-Signature</c>: <c>sha256=&lt;hex&gt;</c>, o
///   HMAC-SHA256 (chave = WEBHOOK_SECRET) sobre
///   <c>"{timestamp}.{corpo bruto}"</c>.
///
/// Assinar o corpo bruto (não o JSON re-serializado) garante que
/// qualquer alteração no payload — valor, eventoId, o que for —
/// invalida a assinatura. O timestamp assinado limita o replay: uma
/// requisição capturada só pode ser reenviada dentro da janela de
/// tolerância; fora dela, é recusada. Dentro da janela, o reenvio do
/// mesmo evento é tratado pela idempotência do eventoId (responde
/// duplicado, não processa de novo) — que é o comportamento que um
/// provedor espera ao repetir um webhook sem resposta.
///
/// A comparação da assinatura é em tempo constante para não vazar
/// quantos bytes estavam certos por timing.
/// </summary>
public static class AssinaturaWebhook
{
    public static bool Valida(
        string segredo,
        string? timestamp,
        string? assinatura,
        ReadOnlySpan<byte> corpoBruto,
        DateTimeOffset agora,
        TimeSpan tolerancia)
    {
        if (string.IsNullOrWhiteSpace(timestamp) ||
            string.IsNullOrWhiteSpace(assinatura))
            return false;

        if (!long.TryParse(
                timestamp, NumberStyles.None, CultureInfo.InvariantCulture,
                out var segundosUnix))
            return false;

        DateTimeOffset enviadoEm;
        try
        {
            enviadoEm = DateTimeOffset.FromUnixTimeSeconds(segundosUnix);
        }
        catch (ArgumentOutOfRangeException)
        {
            return false;
        }

        // Anti-replay: fora da janela (velho demais ou do futuro além
        // da tolerância de relógio), recusa mesmo com assinatura certa.
        if ((agora - enviadoEm).Duration() > tolerancia)
            return false;

        const string prefixo = "sha256=";
        if (!assinatura.StartsWith(prefixo, StringComparison.OrdinalIgnoreCase))
            return false;

        byte[] assinaturaRecebida;
        try
        {
            assinaturaRecebida = Convert.FromHexString(assinatura[prefixo.Length..]);
        }
        catch (FormatException)
        {
            return false;
        }

        var prefixoAssinado = Encoding.UTF8.GetBytes(timestamp + ".");
        var dados = new byte[prefixoAssinado.Length + corpoBruto.Length];
        prefixoAssinado.CopyTo(dados, 0);
        corpoBruto.CopyTo(dados.AsSpan(prefixoAssinado.Length));

        var esperada = HMACSHA256.HashData(
            Encoding.UTF8.GetBytes(segredo), dados);

        return CryptographicOperations.FixedTimeEquals(
            assinaturaRecebida, esperada);
    }
}
