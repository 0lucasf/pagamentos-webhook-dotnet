-- Schema dos eventos de webhook de pagamento.
-- A API cria esta tabela na subida se ela não existir;
-- este arquivo existe para quem prefere aplicar manualmente.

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
