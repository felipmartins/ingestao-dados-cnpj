"""Cria o modelo relacional e temporal para os dados abertos do CNPJ."""

from collections.abc import Sequence

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        r"""
        CREATE EXTENSION IF NOT EXISTS pgcrypto;
        CREATE EXTENSION IF NOT EXISTS pg_trgm;

        CREATE SCHEMA IF NOT EXISTS ref;
        CREATE SCHEMA IF NOT EXISTS cnpj;
        CREATE SCHEMA IF NOT EXISTS staging;
        CREATE SCHEMA IF NOT EXISTS analytics;

        CREATE TABLE ops.data_releases (
            id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            competencia date NOT NULL UNIQUE
                CHECK (competencia = date_trunc('month', competencia)::date),
            source_url text NOT NULL,
            status varchar(20) NOT NULL DEFAULT 'discovered'
                CHECK (status IN ('discovered', 'downloading', 'loading', 'completed', 'failed')),
            discovered_at timestamptz NOT NULL DEFAULT now(),
            started_at timestamptz,
            completed_at timestamptz,
            statistics jsonb NOT NULL DEFAULT '{}'::jsonb,
            error_message text
        );

        CREATE TABLE ops.source_files (
            id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            release_id uuid NOT NULL REFERENCES ops.data_releases(id) ON DELETE CASCADE,
            dataset varchar(30) NOT NULL CHECK (dataset IN (
                'empresas', 'estabelecimentos', 'simples', 'socios', 'cnaes',
                'paises', 'municipios', 'qualificacoes', 'naturezas', 'motivos'
            )),
            filename varchar(255) NOT NULL,
            source_url text,
            byte_size bigint CHECK (byte_size IS NULL OR byte_size >= 0),
            sha256 char(64),
            reused_from_file_id uuid REFERENCES ops.source_files(id),
            status varchar(20) NOT NULL DEFAULT 'pending'
                CHECK (status IN (
                    'pending', 'downloaded', 'loading', 'completed', 'failed', 'reused'
                )),
            rows_read bigint NOT NULL DEFAULT 0,
            rows_accepted bigint NOT NULL DEFAULT 0,
            rows_rejected bigint NOT NULL DEFAULT 0,
            downloaded_at timestamptz,
            loaded_at timestamptz,
            error_message text,
            UNIQUE (release_id, filename)
        );
        CREATE INDEX ix_source_files_sha256 ON ops.source_files (sha256) WHERE sha256 IS NOT NULL;

        CREATE TABLE ops.load_errors (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            source_file_id uuid NOT NULL REFERENCES ops.source_files(id) ON DELETE CASCADE,
            source_line bigint,
            error_code varchar(50) NOT NULL,
            error_message text NOT NULL,
            raw_record text,
            created_at timestamptz NOT NULL DEFAULT now()
        );
        CREATE INDEX ix_load_errors_source_file ON ops.load_errors (source_file_id);

        CREATE TABLE ref.paises (
            codigo varchar(3) PRIMARY KEY,
            descricao text NOT NULL,
            source_file_id uuid REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now()
        );
        CREATE TABLE ref.municipios (
            codigo varchar(4) PRIMARY KEY,
            descricao text NOT NULL,
            source_file_id uuid REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now()
        );
        CREATE TABLE ref.qualificacoes_socios (
            codigo varchar(2) PRIMARY KEY,
            descricao text NOT NULL,
            source_file_id uuid REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now()
        );
        CREATE TABLE ref.naturezas_juridicas (
            codigo varchar(4) PRIMARY KEY,
            descricao text NOT NULL,
            source_file_id uuid REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now()
        );
        CREATE TABLE ref.cnaes (
            codigo varchar(7) PRIMARY KEY,
            descricao text NOT NULL,
            source_file_id uuid REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now()
        );
        CREATE TABLE ref.motivos_situacao (
            codigo varchar(2) PRIMARY KEY,
            descricao text NOT NULL,
            source_file_id uuid REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now()
        );

        CREATE TABLE cnpj.empresas (
            cnpj_basico varchar(8) PRIMARY KEY CHECK (cnpj_basico ~ '^[0-9A-Z]{8}$'),
            razao_social text NOT NULL,
            natureza_juridica_codigo varchar(4),
            qualificacao_responsavel_codigo varchar(2),
            capital_social numeric(20,2),
            porte_empresa varchar(2)
                CHECK (porte_empresa IS NULL OR porte_empresa IN ('00','01','03','05')),
            ente_federativo_responsavel text,
            row_hash char(64) NOT NULL,
            primeira_observacao date NOT NULL,
            ultima_observacao date NOT NULL,
            source_file_id uuid NOT NULL REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CHECK (ultima_observacao >= primeira_observacao)
        );
        CREATE INDEX ix_empresas_natureza ON cnpj.empresas (natureza_juridica_codigo);
        CREATE INDEX ix_empresas_porte ON cnpj.empresas (porte_empresa);
        CREATE INDEX ix_empresas_razao_trgm
            ON cnpj.empresas USING gin (lower(razao_social) gin_trgm_ops);

        CREATE TABLE cnpj.empresas_historico (
            versao_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            cnpj_basico varchar(8) NOT NULL,
            razao_social text NOT NULL,
            natureza_juridica_codigo varchar(4),
            qualificacao_responsavel_codigo varchar(2),
            capital_social numeric(20,2),
            porte_empresa varchar(2),
            ente_federativo_responsavel text,
            row_hash char(64) NOT NULL,
            primeira_observacao date NOT NULL,
            ultima_observacao date NOT NULL,
            encerrado_na_observacao date NOT NULL,
            source_file_id uuid NOT NULL REFERENCES ops.source_files(id),
            archived_at timestamptz NOT NULL DEFAULT now(),
            CHECK (ultima_observacao >= primeira_observacao),
            CHECK (encerrado_na_observacao > ultima_observacao),
            UNIQUE (cnpj_basico, primeira_observacao)
        );
        CREATE INDEX ix_empresas_historico_periodo
            ON cnpj.empresas_historico
                (cnpj_basico, primeira_observacao, ultima_observacao);

        CREATE TABLE cnpj.estabelecimentos (
            cnpj varchar(14) PRIMARY KEY CHECK (cnpj ~ '^[0-9A-Z]{12}[0-9]{2}$'),
            cnpj_basico varchar(8) NOT NULL CHECK (cnpj_basico ~ '^[0-9A-Z]{8}$'),
            cnpj_ordem varchar(4) NOT NULL CHECK (cnpj_ordem ~ '^[0-9A-Z]{4}$'),
            cnpj_dv varchar(2) NOT NULL CHECK (cnpj_dv ~ '^[0-9]{2}$'),
            identificador_matriz_filial smallint CHECK (identificador_matriz_filial IN (1, 2)),
            nome_fantasia text,
            situacao_cadastral varchar(2),
            data_situacao_cadastral date,
            motivo_situacao_cadastral_codigo varchar(2),
            nome_cidade_exterior text,
            pais_codigo varchar(3),
            data_inicio_atividade date,
            cnae_fiscal_principal_codigo varchar(7),
            tipo_logradouro text,
            logradouro text,
            numero text,
            complemento text,
            bairro text,
            cep varchar(8),
            uf varchar(2),
            municipio_codigo varchar(4),
            ddd_1 varchar(4),
            telefone_1 varchar(9),
            ddd_2 varchar(4),
            telefone_2 varchar(9),
            ddd_fax varchar(4),
            fax varchar(9),
            correio_eletronico text,
            situacao_especial text,
            data_situacao_especial date,
            row_hash char(64) NOT NULL,
            primeira_observacao date NOT NULL,
            ultima_observacao date NOT NULL,
            source_file_id uuid NOT NULL REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CHECK (cnpj = cnpj_basico || cnpj_ordem || cnpj_dv),
            CHECK (ultima_observacao >= primeira_observacao)
        );
        CREATE INDEX ix_estabelecimentos_empresa ON cnpj.estabelecimentos (cnpj_basico);
        CREATE INDEX ix_estabelecimentos_localidade ON cnpj.estabelecimentos (uf, municipio_codigo);
        CREATE INDEX ix_estabelecimentos_situacao ON cnpj.estabelecimentos (situacao_cadastral);
        CREATE INDEX ix_estabelecimentos_cnae
            ON cnpj.estabelecimentos (cnae_fiscal_principal_codigo);
        CREATE INDEX ix_estabelecimentos_fantasia_trgm
            ON cnpj.estabelecimentos USING gin (lower(nome_fantasia) gin_trgm_ops);

        CREATE TABLE cnpj.estabelecimentos_historico
            (LIKE cnpj.estabelecimentos INCLUDING DEFAULTS);
        ALTER TABLE cnpj.estabelecimentos_historico
            ADD COLUMN versao_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            ADD COLUMN encerrado_na_observacao date NOT NULL;
        ALTER TABLE cnpj.estabelecimentos_historico DROP COLUMN updated_at;
        ALTER TABLE cnpj.estabelecimentos_historico
            ADD CONSTRAINT uq_estabelecimento_historico UNIQUE (cnpj, primeira_observacao),
            ADD CONSTRAINT ck_estabelecimento_historico_observacao
                CHECK (ultima_observacao >= primeira_observacao),
            ADD CONSTRAINT ck_estabelecimento_historico_encerramento
                CHECK (encerrado_na_observacao > ultima_observacao);
        CREATE INDEX ix_estabelecimentos_historico_periodo
            ON cnpj.estabelecimentos_historico
                (cnpj, primeira_observacao, ultima_observacao);

        CREATE TABLE cnpj.simples (
            cnpj_basico varchar(8) PRIMARY KEY CHECK (cnpj_basico ~ '^[0-9A-Z]{8}$'),
            opcao_simples boolean,
            data_opcao_simples date,
            data_exclusao_simples date,
            opcao_mei boolean,
            data_opcao_mei date,
            data_exclusao_mei date,
            row_hash char(64) NOT NULL,
            primeira_observacao date NOT NULL,
            ultima_observacao date NOT NULL,
            source_file_id uuid NOT NULL REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CHECK (ultima_observacao >= primeira_observacao)
        );
        CREATE TABLE cnpj.simples_historico
            (LIKE cnpj.simples INCLUDING DEFAULTS);
        ALTER TABLE cnpj.simples_historico
            ADD COLUMN versao_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            ADD COLUMN encerrado_na_observacao date NOT NULL;
        ALTER TABLE cnpj.simples_historico DROP COLUMN updated_at;
        ALTER TABLE cnpj.simples_historico
            ADD CONSTRAINT uq_simples_historico UNIQUE (cnpj_basico, primeira_observacao),
            ADD CONSTRAINT ck_simples_historico_observacao
                CHECK (ultima_observacao >= primeira_observacao),
            ADD CONSTRAINT ck_simples_historico_encerramento
                CHECK (encerrado_na_observacao > ultima_observacao);

        CREATE TABLE cnpj.socios (
            socio_hash char(64) PRIMARY KEY,
            cnpj_basico varchar(8) NOT NULL CHECK (cnpj_basico ~ '^[0-9A-Z]{8}$'),
            identificador_socio smallint CHECK (identificador_socio IN (1, 2, 3)),
            nome_socio text NOT NULL,
            cpf_cnpj_socio varchar(14),
            qualificacao_socio_codigo varchar(2),
            data_entrada_sociedade date,
            pais_codigo varchar(3),
            cpf_representante_legal varchar(11),
            nome_representante_legal text,
            qualificacao_representante_codigo varchar(2),
            faixa_etaria smallint CHECK (faixa_etaria BETWEEN 0 AND 9),
            primeira_observacao date NOT NULL,
            ultima_observacao date NOT NULL,
            source_file_id uuid NOT NULL REFERENCES ops.source_files(id),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CHECK (ultima_observacao >= primeira_observacao)
        );
        CREATE INDEX ix_socios_empresa ON cnpj.socios (cnpj_basico);
        CREATE INDEX ix_socios_documento ON cnpj.socios (cpf_cnpj_socio);
        CREATE INDEX ix_socios_nome_trgm ON cnpj.socios USING gin (lower(nome_socio) gin_trgm_ops);

        CREATE TABLE cnpj.socios_historico
            (LIKE cnpj.socios INCLUDING DEFAULTS);
        ALTER TABLE cnpj.socios_historico
            ADD COLUMN versao_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            ADD COLUMN encerrado_na_observacao date NOT NULL;
        ALTER TABLE cnpj.socios_historico DROP COLUMN updated_at;
        ALTER TABLE cnpj.socios_historico
            ADD CONSTRAINT uq_socio_historico UNIQUE (socio_hash, primeira_observacao),
            ADD CONSTRAINT ck_socio_historico_observacao
                CHECK (ultima_observacao >= primeira_observacao),
            ADD CONSTRAINT ck_socio_historico_encerramento
                CHECK (encerrado_na_observacao > ultima_observacao);
        CREATE INDEX ix_socios_historico_empresa
            ON cnpj.socios_historico
                (cnpj_basico, primeira_observacao, ultima_observacao);

        CREATE TABLE cnpj.estabelecimentos_cnaes_secundarios (
            cnpj varchar(14) NOT NULL CHECK (cnpj ~ '^[0-9A-Z]{12}[0-9]{2}$'),
            cnae_codigo varchar(7) NOT NULL,
            primeira_observacao date NOT NULL,
            ultima_observacao date NOT NULL,
            source_file_id uuid NOT NULL REFERENCES ops.source_files(id),
            PRIMARY KEY (cnpj, cnae_codigo),
            CHECK (ultima_observacao >= primeira_observacao)
        );
        CREATE INDEX ix_cnaes_secundarios_cnae
            ON cnpj.estabelecimentos_cnaes_secundarios (cnae_codigo);
        CREATE TABLE cnpj.estabelecimentos_cnaes_secundarios_historico (
            versao_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            cnpj varchar(14) NOT NULL,
            cnae_codigo varchar(7) NOT NULL,
            primeira_observacao date NOT NULL,
            ultima_observacao date NOT NULL,
            encerrado_na_observacao date NOT NULL,
            source_file_id uuid NOT NULL REFERENCES ops.source_files(id),
            UNIQUE (cnpj, cnae_codigo, primeira_observacao),
            CHECK (ultima_observacao >= primeira_observacao),
            CHECK (encerrado_na_observacao > ultima_observacao)
        );

        CREATE UNLOGGED TABLE staging.empresas (
            load_id uuid NOT NULL, source_line bigint NOT NULL,
            cnpj_basico text, razao_social text, natureza_juridica text,
            qualificacao_responsavel text, capital_social text, porte_empresa text,
            ente_federativo_responsavel text
        );
        CREATE UNLOGGED TABLE staging.estabelecimentos (
            load_id uuid NOT NULL, source_line bigint NOT NULL,
            cnpj_basico text, cnpj_ordem text, cnpj_dv text,
            identificador_matriz_filial text, nome_fantasia text, situacao_cadastral text,
            data_situacao_cadastral text, motivo_situacao_cadastral text,
            nome_cidade_exterior text, pais text, data_inicio_atividade text,
            cnae_fiscal_principal text, cnaes_fiscais_secundarios text,
            tipo_logradouro text, logradouro text, numero text, complemento text,
            bairro text, cep text, uf text, municipio text, ddd_1 text, telefone_1 text,
            ddd_2 text, telefone_2 text, ddd_fax text, fax text, correio_eletronico text,
            situacao_especial text, data_situacao_especial text
        );
        CREATE UNLOGGED TABLE staging.simples (
            load_id uuid NOT NULL, source_line bigint NOT NULL,
            cnpj_basico text, opcao_simples text, data_opcao_simples text,
            data_exclusao_simples text, opcao_mei text, data_opcao_mei text,
            data_exclusao_mei text
        );
        CREATE UNLOGGED TABLE staging.socios (
            load_id uuid NOT NULL, source_line bigint NOT NULL,
            cnpj_basico text, identificador_socio text, nome_socio text,
            cpf_cnpj_socio text, qualificacao_socio text, data_entrada_sociedade text,
            pais text, representante_legal text, nome_representante text,
            qualificacao_representante_legal text, faixa_etaria text
        );
        CREATE UNLOGGED TABLE staging.dominios (
            load_id uuid NOT NULL, source_line bigint NOT NULL,
            dataset varchar(30) NOT NULL, codigo text, descricao text
        );
        CREATE INDEX ix_staging_empresas_load ON staging.empresas (load_id);
        CREATE INDEX ix_staging_estabelecimentos_load ON staging.estabelecimentos (load_id);
        CREATE INDEX ix_staging_simples_load ON staging.simples (load_id);
        CREATE INDEX ix_staging_socios_load ON staging.socios (load_id);
        CREATE INDEX ix_staging_dominios_load ON staging.dominios (load_id);

        CREATE VIEW analytics.empresas_atuais AS
        SELECT e.cnpj_basico, e.razao_social,
               e.natureza_juridica_codigo, nj.descricao AS natureza_juridica,
               e.qualificacao_responsavel_codigo, qs.descricao AS qualificacao_responsavel,
               e.capital_social, e.porte_empresa, e.ente_federativo_responsavel,
               e.primeira_observacao, e.ultima_observacao
          FROM cnpj.empresas e
          LEFT JOIN ref.naturezas_juridicas nj ON nj.codigo = e.natureza_juridica_codigo
          LEFT JOIN ref.qualificacoes_socios qs ON qs.codigo = e.qualificacao_responsavel_codigo;

        CREATE VIEW analytics.estabelecimentos_atuais AS
        SELECT est.cnpj, est.cnpj_basico, emp.razao_social, est.identificador_matriz_filial,
               est.nome_fantasia, est.situacao_cadastral, est.data_situacao_cadastral,
               est.motivo_situacao_cadastral_codigo, ms.descricao AS motivo_situacao_cadastral,
               est.data_inicio_atividade, est.cnae_fiscal_principal_codigo,
               cn.descricao AS cnae_fiscal_principal, est.tipo_logradouro, est.logradouro,
               est.numero, est.complemento, est.bairro, est.cep, est.uf,
               est.municipio_codigo, mun.descricao AS municipio, est.pais_codigo,
               pa.descricao AS pais, est.ddd_1, est.telefone_1, est.ddd_2, est.telefone_2,
               est.correio_eletronico, est.situacao_especial, est.data_situacao_especial,
               est.primeira_observacao, est.ultima_observacao
          FROM cnpj.estabelecimentos est
          LEFT JOIN cnpj.empresas emp ON emp.cnpj_basico = est.cnpj_basico
          LEFT JOIN ref.motivos_situacao ms ON ms.codigo = est.motivo_situacao_cadastral_codigo
          LEFT JOIN ref.cnaes cn ON cn.codigo = est.cnae_fiscal_principal_codigo
          LEFT JOIN ref.municipios mun ON mun.codigo = est.municipio_codigo
          LEFT JOIN ref.paises pa ON pa.codigo = est.pais_codigo;

        CREATE VIEW analytics.socios_atuais AS
        SELECT s.cnpj_basico, e.razao_social, s.identificador_socio, s.nome_socio,
               s.cpf_cnpj_socio, s.qualificacao_socio_codigo,
               qs.descricao AS qualificacao_socio, s.data_entrada_sociedade,
               s.pais_codigo, p.descricao AS pais, s.nome_representante_legal,
               s.qualificacao_representante_codigo, qr.descricao AS qualificacao_representante,
               s.faixa_etaria, s.primeira_observacao, s.ultima_observacao
          FROM cnpj.socios s
          LEFT JOIN cnpj.empresas e ON e.cnpj_basico = s.cnpj_basico
          LEFT JOIN ref.qualificacoes_socios qs ON qs.codigo = s.qualificacao_socio_codigo
          LEFT JOIN ref.qualificacoes_socios qr ON qr.codigo = s.qualificacao_representante_codigo
          LEFT JOIN ref.paises p ON p.codigo = s.pais_codigo;

        CREATE VIEW analytics.simples_atual AS
        SELECT s.*, e.razao_social
          FROM cnpj.simples s
          LEFT JOIN cnpj.empresas e ON e.cnpj_basico = s.cnpj_basico;

        CREATE VIEW analytics.cnaes_secundarios_atuais AS
        SELECT ec.cnpj, ec.cnae_codigo, c.descricao AS cnae,
               ec.primeira_observacao, ec.ultima_observacao
          FROM cnpj.estabelecimentos_cnaes_secundarios ec
          LEFT JOIN ref.cnaes c ON c.codigo = ec.cnae_codigo;
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP SCHEMA IF EXISTS analytics CASCADE;
        DROP SCHEMA IF EXISTS staging CASCADE;
        DROP SCHEMA IF EXISTS cnpj CASCADE;
        DROP SCHEMA IF EXISTS ref CASCADE;
        DROP TABLE IF EXISTS ops.load_errors;
        DROP TABLE IF EXISTS ops.source_files;
        DROP TABLE IF EXISTS ops.data_releases;
        """
    )
