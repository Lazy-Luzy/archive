-- ============================================================
-- Микросервис «Архиватор заявлений» — модель данных (PostgreSQL 15+)
-- Принципы: метаданные отдельно от бинарного тела, идемпотентность,
-- гибкие политики TTL на пару (источник, тип заявления), аудит всех операций.
-- ============================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- ---------- 1. Справочники ---------------------------------------------

CREATE TABLE source_service (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code        VARCHAR(64)  NOT NULL UNIQUE,      -- 'credits-service'
    name        VARCHAR(128) NOT NULL,             -- «Кредитный микросервис»
    is_active   BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE application_type (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code              VARCHAR(64)  NOT NULL UNIQUE,  -- 'loan_application'
    name              VARCHAR(128) NOT NULL,
    default_ttl_months INT,                              -- NULL = хранить бессрочно
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- ---------- 2. Политика хранения (TTL) --------------------------------
-- Одна строка = правило для пары (source_service_id, application_type_id).
-- ttl_months NULL  => бессрочно (заявления, «живущие» в архиве всегда).

CREATE TABLE archive_policy (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_service_id  UUID        NOT NULL REFERENCES source_service(id),
    application_type_id UUID       NOT NULL REFERENCES application_type(id),
    ttl_months         INT         NULL CHECK (ttl_months IS NULL OR ttl_months >= 0),
    is_active          BOOLEAN     NOT NULL DEFAULT TRUE,
    updated_by         VARCHAR(128) NOT NULL,           -- кто менял (для аудита)
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_service_id, application_type_id)
);

-- ---------- 3. Заархивированное заявление ------------------------------
-- Тело заявления хранится в S3/MinIO; здесь — метаданные и ссылка.

CREATE TABLE archived_application (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_service_id    UUID        NOT NULL REFERENCES source_service(id),
    application_type_id  UUID        NOT NULL REFERENCES application_type(id),
    source_application_id VARCHAR(128) NOT NULL,          -- 'uuid-123' в системе-источнике
    idempotency_key      VARCHAR(255) NOT NULL,

    status               VARCHAR(16) NOT NULL DEFAULT 'STORED'
        CHECK (status IN ('STORED','RESTORED','PURGED','PURGE_FAILED')),

    storage_bucket       VARCHAR(64)  NOT NULL,           -- напр. 'app-archive-prod'
    storage_key          VARCHAR(512) NOT NULL,           -- s3://bucket/2026/11/uuid.gz.enc
    payload_size         BIGINT       NOT NULL,
    content_sha256       CHAR(64)     NOT NULL,           -- контроль целостности
    content_type         VARCHAR(64)  NOT NULL DEFAULT 'application/json',

    received_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    expires_at           TIMESTAMPTZ  NULL,               -- рассчитывается из политики
    restored_at          TIMESTAMPTZ  NULL,               -- факт последнего восстановления
    created_at           TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ  NOT NULL DEFAULT now(),

    -- Идемпотентность: повторная отправка с тем же ключом не создаёт дубль
    UNIQUE (source_service_id, idempotency_key)
);

CREATE INDEX ix_arch_expiry ON archived_application (expires_at)
    WHERE status = 'STORED';                       -- частичный индекс для пакетной очистки
CREATE INDEX ix_arch_lookup ON archived_application
    (source_service_id, application_type_id, source_application_id);

-- ---------- 4. Журнал аудита -------------------------------------------
-- Кто, когда и что заархивировал / восстановил / удалил.

CREATE TABLE archive_log (
    id                     BIGSERIAL PRIMARY KEY,
    archived_application_id UUID       REFERENCES archived_application(id),
    operation              VARCHAR(24) NOT NULL
        CHECK (operation IN ('ARCHIVE_ACCEPTED','ARCHIVE_STORED','RESTORED',
                             'PURGE_REQUESTED','PURGED','PURGE_FAILED','POLICY_CHANGED')),
    actor                  VARCHAR(128) NOT NULL,          -- сервис-источник или админ
    created_at             TIMESTAMPTZ  NOT NULL DEFAULT now(),
    details                JSONB       NULL                -- контекст (job_id, ошибка и т.п.)
);

CREATE INDEX ix_log_app  ON archive_log (archived_application_id);
CREATE INDEX ix_log_time ON archive_log (created_at);

-- ---------- 5. Задания (batch/плановая обработка) ------------------------

CREATE TABLE archive_job (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_type     VARCHAR(24) NOT NULL
        CHECK (job_type IN ('PURGE_EXPIRED','INTEGRITY_CHECK')),
    status       VARCHAR(16) NOT NULL DEFAULT 'RUNNING'
        CHECK (status IN ('RUNNING','COMPLETED','FAILED')),
    params       JSONB       NULL,                      -- {batch_size: 10000, ...}
    items_total  INT         NOT NULL DEFAULT 0,
    items_done   INT         NOT NULL DEFAULT 0,
    created_by   VARCHAR(128) NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ NULL
);

CREATE TABLE archive_job_item (
    id                      BIGSERIAL PRIMARY KEY,
    job_id                  UUID        NOT NULL REFERENCES archive_job(id),
    archived_application_id UUID        NOT NULL REFERENCES archived_application(id),
    status                  VARCHAR(16) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING','PROCESSING','DONE','FAILED')),
    attempts                INT         NOT NULL DEFAULT 0,
    last_error              TEXT        NULL,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX ix_job_item ON archive_job_item (job_id, status);
