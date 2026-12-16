-- Архиватор заявлений: схема и демо-данные
CREATE TABLE source_service (
    id   SERIAL PRIMARY KEY,
    code VARCHAR(64) UNIQUE NOT NULL,
    name VARCHAR(128) NOT NULL
);

CREATE TABLE application_type (
    id   SERIAL PRIMARY KEY,
    code VARCHAR(64) UNIQUE NOT NULL,
    name VARCHAR(128) NOT NULL
);

CREATE TABLE archive_policy (
    id                  SERIAL PRIMARY KEY,
    source_service_id   INT NOT NULL REFERENCES source_service(id),
    application_type_id INT NOT NULL REFERENCES application_type(id),
    ttl_months          INT NOT NULL CHECK (ttl_months > 0),
    UNIQUE (source_service_id, application_type_id)
);

CREATE TABLE archived_application (
    id                  SERIAL PRIMARY KEY,
    source_service_id   INT NOT NULL REFERENCES source_service(id),
    application_type_id INT NOT NULL REFERENCES application_type(id),
    application_id      VARCHAR(128) NOT NULL,
    idempotency_key     VARCHAR(255) NOT NULL,
    status              VARCHAR(16) NOT NULL DEFAULT 'RECEIVED'
                        CHECK (status IN ('RECEIVED', 'STORED', 'DELETED')),
    payload             JSONB NOT NULL,
    expires_at          TIMESTAMPTZ NOT NULL,
    storage_path        TEXT,
    checksum            VARCHAR(64),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_service_id, idempotency_key)
);

-- частичный индекс: джоба очистки ищет только «живые» записи
CREATE INDEX idx_archived_expiry
    ON archived_application (expires_at)
    WHERE status = 'STORED';

CREATE TABLE archive_log (
    id                       BIGSERIAL PRIMARY KEY,
    archived_application_id  INT NOT NULL REFERENCES archived_application(id),
    action                   VARCHAR(64) NOT NULL,
    actor                    VARCHAR(64) NOT NULL,
    details                  JSONB,
    created_at               TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- демо-данные
INSERT INTO source_service (code, name) VALUES
    ('credits-service',  'Микросервис «Кредиты»'),
    ('deposits-service', 'Микросервис «Депозиты»');

INSERT INTO application_type (code, name) VALUES
    ('loan_application',    'Заявление на кредит'),
    ('deposit_application', 'Заявление на депозит');

INSERT INTO archive_policy (source_service_id, application_type_id, ttl_months) VALUES
    (1, 1, 36),
    (1, 2, 12),
    (2, 1, 24),
    (2, 2, 60);
