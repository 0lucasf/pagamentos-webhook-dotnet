-- Schema dos eventos de webhook de pagamento.
-- A API cria/migra estas tabelas na subida se não existirem;
-- este arquivo existe para quem prefere aplicar manualmente.
-- Aplicar de novo é seguro (IF NOT EXISTS em tudo).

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
    -- Locação (lease) da instância que está processando e até quando
    -- a posse vale; expirada, outra instância pode assumir.
    reivindicado_por     TEXT NULL,
    reivindicado_ate     TIMESTAMPTZ NULL,
    -- Backoff durável: quando a próxima tentativa fica devida.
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

-- Ledger do efeito da conciliação (simulada neste projeto): uma
-- linha por evento, chaveada pelo eventoId, para a repetição da
-- conciliação não duplicar o efeito.
CREATE TABLE IF NOT EXISTS efeitos_conciliacao (
    evento_id      TEXT PRIMARY KEY,
    pagamento_id   TEXT NOT NULL,
    tipo           TEXT NOT NULL,
    valor_centavos BIGINT NOT NULL,
    moeda          TEXT NOT NULL,
    registrado_em  TIMESTAMPTZ NOT NULL DEFAULT now()
);
