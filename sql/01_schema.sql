-- ERP fictício da Frota 360. Executado uma única vez, na criação do banco.
CREATE SCHEMA erp;

CREATE TABLE erp.cliente (
    cliente_id    integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    razao_social  text NOT NULL,
    segmento      text NOT NULL,
    cidade        text NOT NULL,
    uf            char(2) NOT NULL,
    email_contato text NOT NULL,
    criado_em     timestamptz NOT NULL DEFAULT now(),
    atualizado_em timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.equipamento (
    equipamento_id  integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    numero_serie    text NOT NULL UNIQUE,
    modelo          text NOT NULL,
    tipo_energia    text NOT NULL CHECK (tipo_energia IN ('ELETRICA', 'GLP', 'DIESEL')),
    capacidade_kg   integer NOT NULL CHECK (capacidade_kg > 0),
    ano_fabricacao  integer NOT NULL,
    valor_aquisicao numeric(12,2) NOT NULL,
    status          text NOT NULL DEFAULT 'DISPONIVEL' CHECK (status IN ('DISPONIVEL', 'LOCADO', 'MANUTENCAO')),
    criado_em       timestamptz NOT NULL DEFAULT now(),
    atualizado_em   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.contrato (
    contrato_id    integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cliente_id     integer NOT NULL REFERENCES erp.cliente,
    equipamento_id integer NOT NULL REFERENCES erp.equipamento,
    valor_mensal   numeric(12,2) NOT NULL CHECK (valor_mensal > 0),
    sla_horas      integer NOT NULL,
    data_inicio    date NOT NULL,
    data_fim       date,
    status         text NOT NULL DEFAULT 'ATIVO' CHECK (status IN ('ATIVO', 'ENCERRADO')),
    criado_em      timestamptz NOT NULL DEFAULT now(),
    atualizado_em  timestamptz NOT NULL DEFAULT now()
);

-- Uma máquina só pode ter um contrato ativo por vez.
CREATE UNIQUE INDEX uq_contrato_ativo ON erp.contrato (equipamento_id) WHERE status = 'ATIVO';

-- Valor de cada contrato ao longo do tempo. O reajuste vale a partir de vigente_desde,
-- que pode ser diferente do momento em que o CDC capturou a mudança.
CREATE TABLE erp.contrato_valor (
    contrato_id   integer NOT NULL REFERENCES erp.contrato,
    vigente_desde date NOT NULL,
    valor_mensal  numeric(12,2) NOT NULL CHECK (valor_mensal > 0),
    criado_em     timestamptz NOT NULL DEFAULT now(),
    atualizado_em timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (contrato_id, vigente_desde)
);

CREATE TABLE erp.peca (
    peca_id        integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    descricao      text NOT NULL,
    custo_unitario numeric(12,2) NOT NULL,
    criado_em      timestamptz NOT NULL DEFAULT now(),
    atualizado_em  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.ordem_servico (
    os_id          integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    equipamento_id integer NOT NULL REFERENCES erp.equipamento,
    tipo           text NOT NULL CHECK (tipo IN ('CORRETIVA', 'PREVENTIVA')),
    descricao      text NOT NULL,
    status         text NOT NULL DEFAULT 'ABERTA' CHECK (status IN ('ABERTA', 'CONCLUIDA')),
    aberta_em      timestamptz NOT NULL DEFAULT now(),
    concluida_em   timestamptz,
    custo_mao_obra numeric(12,2),
    criado_em      timestamptz NOT NULL DEFAULT now(),
    atualizado_em  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.os_peca (
    os_id          integer NOT NULL REFERENCES erp.ordem_servico,
    peca_id        integer NOT NULL REFERENCES erp.peca,
    quantidade     integer NOT NULL CHECK (quantidade > 0),
    custo_unitario numeric(12,2) NOT NULL,
    criado_em      timestamptz NOT NULL DEFAULT now(),
    atualizado_em  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (os_id, peca_id)
);
