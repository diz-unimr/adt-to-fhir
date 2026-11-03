-- Schema für die CDM-Loader-Tests. MUSS dem Produktiv-Schema entsprechen
-- (Quelle: SCHEMA_SQL in import_excel_to_postgres.py).
-- Bewusst ohne Fremdschlüssel/Indizes

CREATE TABLE IF NOT EXISTS patient (
                                       pid              VARCHAR(20)   NOT NULL,
    neue_pid         VARCHAR(20),
    name             VARCHAR(100),
    name_prefix      VARCHAR(30),
    name_suffix      VARCHAR(30),
    geburtsname      VARCHAR(100),
    vorname          VARCHAR(100),
    titel            VARCHAR(50),
    geschlecht       CHAR(1),
    gebdat           DATE,
    familienstand    VARCHAR(30),
    strasse          VARCHAR(100),
    haus_nr          VARCHAR(10),
    plz              VARCHAR(10),
    ort              VARCHAR(100),
    todeszeitpunkt   TIMESTAMP,
    verstorben       CHAR(1)       NOT NULL DEFAULT 'N',
    CONSTRAINT pk_patient PRIMARY KEY (pid),
    CONSTRAINT ck_patient_verstorben CHECK (verstorben IN ('J', 'N'))
    );

CREATE TABLE IF NOT EXISTS fall (
                                    fallnr           VARCHAR(20)   NOT NULL,
    pid              VARCHAR(20)   NOT NULL,
    aufndat          TIMESTAMP,
    entldat          TIMESTAMP,
    aufnahmegrund    VARCHAR(10),
    neugeborenes     CHAR(1),
    fehlgeburt       CHAR(1),
    entbindungsart   VARCHAR(50),
    totgeburt        CHAR(1),
    groesse          NUMERIC(5,1),
    gewicht          NUMERIC(6,1),
    verstorben_am    TIMESTAMP,
    schwangertag     INTEGER,
    vitalstatus      VARCHAR(100),
    kopfumfang       NUMERIC(4,1),
    versnr           VARCHAR(20),
    aufnameanlass    VARCHAR(10),
    entlassart       VARCHAR(10),
    pat_status       VARCHAR(5),
    fallnr_mutter    VARCHAR(20),
    CONSTRAINT pk_fall PRIMARY KEY (fallnr),
    CONSTRAINT ck_fall_neugeborenes CHECK (neugeborenes IN ('J', 'N')),
    CONSTRAINT ck_fall_fehlgeburt   CHECK (fehlgeburt   IN ('J', 'N')),
    CONSTRAINT ck_fall_entldat      CHECK (entldat IS NULL OR aufndat IS NULL OR entldat >= aufndat)
    );

CREATE TABLE IF NOT EXISTS fall_besuche (
                                            fallnr           VARCHAR(20)   NOT NULL,
    bewegungs_id     VARCHAR(20)   NOT NULL,
    tag              TIMESTAMP     NOT NULL,
    pat_status       VARCHAR(5),
    oebenekurz       VARCHAR(30),
    fachabt          VARCHAR(10),
    arztkurz         VARCHAR(20),
    fachabteilung    VARCHAR(10),
    CONSTRAINT pk_fall_besuche PRIMARY KEY (fallnr, bewegungs_id)
    );

CREATE TABLE IF NOT EXISTS fall_bewegung (
                                             fallnr           VARCHAR(20)   NOT NULL,
    bewegungs_id     VARCHAR(20)   NOT NULL,
    beginn           TIMESTAMP     NOT NULL,
    ende             TIMESTAMP,
    pat_status       VARCHAR(5),
    fachabt          VARCHAR(10),
    station          VARCHAR(30),
    raum             VARCHAR(30),
    bett             VARCHAR(10),
    einweiser        VARCHAR(20),
    intensiv         BOOLEAN       NOT NULL DEFAULT FALSE,
    CONSTRAINT pk_fall_bewegung PRIMARY KEY (fallnr, bewegungs_id),
    CONSTRAINT ck_fall_bewegung_zeit CHECK (ende IS NULL OR ende >= beginn)
    );