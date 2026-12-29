-- Mantém atualizado_em correto em qualquer UPDATE.
CREATE FUNCTION erp.set_atualizado_em() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.atualizado_em := now();
    RETURN NEW;
END $$;

-- REPLICA IDENTITY FULL grava a linha antiga inteira no WAL em UPDATE e DELETE.
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['cliente', 'equipamento', 'contrato', 'contrato_valor', 'peca', 'ordem_servico', 'os_peca'] LOOP
        EXECUTE format('CREATE TRIGGER trg_atualizado_em BEFORE UPDATE ON erp.%I FOR EACH ROW EXECUTE FUNCTION erp.set_atualizado_em()', t);
        EXECUTE format('ALTER TABLE erp.%I REPLICA IDENTITY FULL', t);
    END LOOP;
END $$;

-- Lista de tabelas que o Debezium vai acompanhar na etapa 2.
CREATE PUBLICATION frota360_pub FOR TABLES IN SCHEMA erp;
