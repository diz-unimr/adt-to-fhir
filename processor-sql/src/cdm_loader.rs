//! Lädt die PostgreSQL-Tabellen `patient`, `fall`, `fall_besuche` und
//! `fall_bewegung` und füllt damit die CDM-Structs
//! [`PatientCdm`], [`EncounterCdm`] (inkl. [`LocationCdm`]) und [`ObservationCdm`].
//!
//! * Alle Funktionen `stream_*` liefern einen **Stream** (Zeile für Zeile, kein
//!   Vollladen in den RAM - wichtig bei mehreren Millionen Zeilen). Jedes Element
//!   ist ein `Result`, ein fehlerhafter Datensatz stoppt den Stream also nicht;
//!   der Aufrufer entscheidet, ob er loggt, überspringt oder abbricht.
//! * Die Funktionen `load_*` sammeln den Stream in einem `Vec` und brechen beim
//!   ersten Fehler ab (praktisch für kleine Datenmengen und Tests).
//! * Fehlende Werte (NULL / leer) werden zu `None`. Nur Pflichtfelder der Structs
//!   (z.B. `admission_datetime`) führen zu [`LoadError::MissingRequired`].
//! * Alle `ProcessingOperation` sind `UpdateAsCreate`.
//! * Diagnosen im Encounter werden (noch) nicht gelesen: `diagnosis = None`.
//!
//!
//! Beispiel:
//! ```ignore
//! let pool = sqlx::PgPool::connect("postgres://postgres@localhost/klinik").await?;
//! let cfg = LoaderConfig::default();               // Zeitzone Europe/Berlin
//! let mut patients = stream_patients(&pool, cfg);
//! while let Some(item) = patients.next().await {
//!     match item {
//!         Ok(p)  => process(p),
//!         Err(e) => eprintln!("übersprungen: {e}"),
//!     }
//! }
//! ```

use crate::loading_errors::LoadError;
use adt_config::config::LoaderConfig;
use chrono::NaiveDate;
use fhir_core::canonical_model::canonical_encounter::EncounterCdm;
use fhir_core::canonical_model::canonical_location::{LocationCdm, LocationCdmType};
use fhir_core::canonical_model::canonical_meta::{
    MappingOpEncounter, MappingOpPatient, ProcessingOperation,
};
use fhir_core::canonical_model::canonical_obervation::ObservationCdm;
use fhir_core::canonical_model::canonical_patient::{
    AddressCdm, CdmDates, GenderCdm, Insurance, InsuranceType, MaritalStatusCdm, PatientCdm,
    PersonName,
};
use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use sqlx::{FromRow, PgPool};
use time::{OffsetDateTime, PrimitiveDateTime};
use time_tz::{OffsetResult, PrimitiveDateTimeExt, TimeZone};
// Pfad ggf. an dein Projekt anpassen.

// ======================================================================
// Kleine Hilfsfunktionen
// ======================================================================

/// Trimmt; leerer Text wird zu `None`.
fn non_empty(s: Option<String>) -> Option<String> {
    s.map(|v| v.trim().to_owned()).filter(|v| !v.is_empty())
}

/// `len` Zeichen ab Zeichenposition `from`; leer -> `None`.
fn char_slice(s: &str, from: usize, len: usize) -> Option<String> {
    let part: String = s.chars().skip(from).take(len).collect();
    (!part.is_empty()).then_some(part)
}

/// Fehlende Pflichtwerte als Fehler melden.
fn require<T>(
    v: Option<T>,
    table: &'static str,
    key: &str,
    column: &'static str,
) -> Result<T, LoadError> {
    v.ok_or_else(|| LoadError::MissingRequired {
        table,
        key: key.to_owned(),
        column,
    })
}

/// Zeitzonenlosen DB-Zeitstempel in `OffsetDateTime` der konfigurierten Zeitzone wandeln.
/// Mehrdeutige Zeit (Ende der Sommerzeit, die Stunde kommt doppelt): die frühere wird genommen.
fn to_offset(
    cfg: LoaderConfig,
    table: &'static str,
    key: &str,
    column: &'static str,
    value: PrimitiveDateTime,
) -> Result<OffsetDateTime, LoadError> {
    match value.assume_timezone(cfg.timezone) {
        OffsetResult::Some(dt) => Ok(dt),
        OffsetResult::Ambiguous(first, _second) => Ok(first),
        OffsetResult::None => Err(LoadError::NonexistentLocalTime {
            table,
            key: key.to_owned(),
            column,
            value,
            timezone: cfg.timezone.name().to_owned(),
        }),
    }
}

fn opt_to_offset(
    cfg: LoaderConfig,
    table: &'static str,
    key: &str,
    column: &'static str,
    value: Option<PrimitiveDateTime>,
) -> Result<Option<OffsetDateTime>, LoadError> {
    value
        .map(|v| to_offset(cfg, table, key, column, v))
        .transpose()
}

/// J/N-Felder -> bool. Leer -> `None`, unbekannter Wert -> Fehler.
fn parse_yes_no(
    value: Option<String>,
    table: &'static str,
    key: &str,
    column: &'static str,
) -> Result<Option<bool>, LoadError> {
    let Some(v) = non_empty(value) else {
        return Ok(None);
    };
    match v.to_uppercase().as_str() {
        "J" | "JA" | "Y" | "YES" | "1" | "TRUE" | "X" => Ok(Some(true)),
        "N" | "NEIN" | "NO" | "0" | "FALSE" => Ok(Some(false)),
        _ => Err(LoadError::InvalidValue {
            table,
            key: key.to_owned(),
            column,
            value: v,
            reason: "erwartet J oder N",
        }),
    }
}

// ======================================================================
// Code-Mapping (Geschlecht, Familienstand, Versicherung, Vitalstatus)
// ======================================================================

/// HL7-Codes (M/F/O/U) sowie deutsche Codes/Wörter (W, D, männlich, weiblich, divers ...).
fn map_gender(code: &str) -> Option<GenderCdm> {
    if let Some(g) = GenderCdm::from_hl7(code.trim()) {
        return Some(g);
    }
    match code.trim().to_lowercase().as_str() {
        "m" | "männlich" | "maennlich" => Some(GenderCdm::Male),
        "w" | "weiblich" => Some(GenderCdm::Female),
        "d" | "divers" => Some(GenderCdm::Diverse),
        "unbekannt" | "x" => Some(GenderCdm::Unknown),
        _ => None,
    }
}

/// Deutsche Klartexte (z.B. "verheiratet") und HL7-PID-16-Codes. Alles andere -> `Unknown`.
fn map_marital_status(text: &str) -> MaritalStatusCdm {
    match text.trim().to_lowercase().as_str() {
        "verheiratet" | "verh" => MaritalStatusCdm::Married,
        "ledig" => MaritalStatusCdm::NeverMarried,
        "unverheiratet" => MaritalStatusCdm::Unmarried,
        "geschieden" => MaritalStatusCdm::Divorced,
        "verwitwet" | "witwe" | "witwer" => MaritalStatusCdm::Widowed,
        "getrennt" | "getrennt lebend" => MaritalStatusCdm::LegallySeparated,
        "eheähnlich" | "eheaehnlich" | "nichteheliche lebensgemeinschaft" => {
            MaritalStatusCdm::CommonLaw
        }
        "lebenspartnerschaft" | "eingetragene lebenspartnerschaft" | "lebenspartner" => {
            MaritalStatusCdm::DomesticPartner
        }
        "aufgehoben" | "annulliert" | "ehe aufgehoben" => MaritalStatusCdm::Annulled,
        other if other.chars().count() == 1 => MaritalStatusCdm::from_hl7(other),
        _ => MaritalStatusCdm::Unknown,
    }
}

/// Krankenversichertennummer (1 Großbuchstabe + 9 Ziffern) -> GKV/PKV, sonst `Other`.
fn classify_insurance(number: &str) -> InsuranceType {
    let mut chars = number.chars();
    let is_kvnr = number.len() == 10
        && chars.next().is_some_and(|c| c.is_ascii_uppercase())
        && chars.all(|c| c.is_ascii_digit());
    if is_kvnr {
        InsuranceType::GkvPkv
    } else {
        InsuranceType::Other
    }
}

/// Lebend/verstorben aus `verstorben_am` und dem Freitext `vitalstatus`
/// (z.B. "Gesundes Neugeborenes" -> lebend). Ohne Information -> `None`.
fn derive_is_alive(died_at: Option<PrimitiveDateTime>, vitalstatus: Option<&str>) -> Option<bool> {
    if died_at.is_some() {
        return Some(false);
    }
    let text = vitalstatus?.trim();
    if text.is_empty() {
        return None;
    }
    let is_dead = text
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .any(|w| w == "tot" || w == "tod" || w.starts_with("verstorb") || w.starts_with("totgeb"));
    Some(!is_dead)
}

fn to_usize(
    v: Option<i64>,
    table: &'static str,
    key: &str,
    column: &'static str,
) -> Result<Option<usize>, LoadError> {
    v.map(|n| {
        usize::try_from(n).map_err(|_| LoadError::InvalidValue {
            table,
            key: key.to_owned(),
            column,
            value: n.to_string(),
            reason: "darf nicht negativ sein",
        })
    })
    .transpose()
}

// ======================================================================
// PATIENT
// ======================================================================

const PATIENT_SQL: &str = r#"
SELECT p.pid, p.neue_pid, p.name, p.name_prefix, p.name_suffix, p.geburtsname,
       p.vorname, p.titel, p.geschlecht, p.gebdat, p.familienstand,
       p.strasse, p.haus_nr, p.plz, p.ort, p.todeszeitpunkt, p.verstorben,
       -- Fallnummer der Mutter (bei Neugeborenen) aus dem ältesten Fall mit Mutter-Verweis
       (SELECT f.fallnr_mutter FROM fall f
         WHERE f.pid = p.pid AND f.fallnr_mutter IS NOT NULL
         ORDER BY f.aufndat NULLS LAST, f.fallnr LIMIT 1)               AS mother_case_number_birth,
       -- alle verschiedenen Versichertennummern aus den Fällen des Patienten
       (SELECT array_agg(DISTINCT f.versnr ORDER BY f.versnr)::text[]
          FROM fall f WHERE f.pid = p.pid AND f.versnr IS NOT NULL)      AS insurance_numbers
FROM patient p
"#;

#[derive(Debug, FromRow)]
struct PatientRow {
    pid: String,
    neue_pid: Option<String>,
    name: Option<String>,
    name_prefix: Option<String>,
    name_suffix: Option<String>,
    geburtsname: Option<String>,
    vorname: Option<String>,
    titel: Option<String>,
    geschlecht: Option<String>,
    gebdat: Option<NaiveDate>,
    familienstand: Option<String>,
    strasse: Option<String>,
    haus_nr: Option<String>,
    plz: Option<String>,
    ort: Option<String>,
    todeszeitpunkt: Option<PrimitiveDateTime>,
    verstorben: Option<String>,
    mother_case_number_birth: Option<String>,
    insurance_numbers: Option<Vec<String>>,
}

impl PatientRow {
    fn into_cdm(self, cfg: LoaderConfig) -> Result<PatientCdm, LoadError> {
        const T: &str = "patient";
        let key = self.pid.clone();

        // Geschlecht: leer -> None, unbekannter Code -> Fehler
        let gender = match non_empty(self.geschlecht) {
            None => None,
            Some(code) => Some(map_gender(&code).ok_or_else(|| LoadError::InvalidValue {
                table: T,
                key: key.clone(),
                column: "geschlecht",
                value: code,
                reason: "unbekannter Geschlechts-Code",
            })?),
        };

        let marital_status = non_empty(self.familienstand).map(|s| map_marital_status(&s));
        let is_deceased_indicator = parse_yes_no(self.verstorben, T, &key, "verstorben")?;
        let time_of_death = opt_to_offset(cfg, T, &key, "todeszeitpunkt", self.todeszeitpunkt)?
            .map(CdmDates::Datetime);

        // Namen: amtlicher Name + (falls abweichend) Geburtsname
        let family = non_empty(self.name);
        let maiden = non_empty(self.geburtsname);
        let given: Vec<Option<String>> = non_empty(self.vorname)
            .map(|v| v.split_whitespace().map(|p| Some(p.to_owned())).collect())
            .unwrap_or_default();
        let mut names: Vec<Option<PersonName>> = Vec::new();
        if family.is_some() || !given.is_empty() {
            names.push(Some(PersonName {
                family: family.clone(),
                is_maiden: Some(false),
                given_name: given.clone(),
                name_prefix: non_empty(self.titel), // Titel, z.B. "Dipl.Ing."
                name_extension: non_empty(self.name_suffix), // Namenszusatz, z.B. "Prinz"
                name_affix: non_empty(self.name_prefix), // Vorsatzwort, z.B. "zu"
            }));
        }
        if let Some(m) = maiden {
            let same_as_family = family
                .as_deref()
                .is_some_and(|f| f.eq_ignore_ascii_case(&m));
            if !same_as_family {
                names.push(Some(PersonName {
                    family: Some(m),
                    is_maiden: Some(true),
                    given_name: given,
                    name_prefix: None,
                    name_extension: None,
                    name_affix: None,
                }));
            }
        }

        // Adresse: "Straße Hausnummer" als eine Zeile
        let street = {
            let parts: Vec<String> = [non_empty(self.strasse), non_empty(self.haus_nr)]
                .into_iter()
                .flatten()
                .collect();
            (!parts.is_empty()).then(|| parts.join(" "))
        };
        let city = non_empty(self.ort);
        let zip_code = non_empty(self.plz);
        let address = if street.is_some() || city.is_some() || zip_code.is_some() {
            vec![Some(AddressCdm {
                street_and_number: street.into_iter().map(Some).collect(),
                city,
                zip_code,
                country: None,
            })]
        } else {
            Vec::new()
        };

        // Versicherung: Versichertennummern aus den Fällen
        let insurance: Vec<Option<Insurance>> = self
            .insurance_numbers
            .unwrap_or_default()
            .into_iter()
            .filter_map(|n| non_empty(Some(n)))
            .map(|n| {
                Some(Insurance {
                    insurance_type: Some(classify_insurance(&n)),
                    insurance_number: n,
                    assigner_id: String::new(), // in der Quelle nicht vorhanden
                    valid_from: None,
                    valid_to: None,
                })
            })
            .collect();

        Ok(PatientCdm {
            meta: MappingOpPatient {
                id: self.pid.clone(),
                operation: ProcessingOperation::UpdateAsCreate,
            },
            pid: self.pid,
            encounter_number: None, // nur für das Observation-Mapping gedacht
            gender,
            date_of_birth: self.gebdat.map(CdmDates::Date),
            marital_status,
            nationality: None,
            is_multiple_birth: None,
            names,
            multiple_birth_order: None,
            mother_case_number_birth: non_empty(self.mother_case_number_birth),
            is_deceased_indicator,
            occupation: None,
            time_of_death,
            replaced_by_pid: non_empty(self.neue_pid),
            address,
            insurance,
        })
    }
}

/// Alle Patienten als Stream.
pub fn stream_patients(
    pool: &PgPool,
    cfg: LoaderConfig,
) -> BoxStream<'_, Result<PatientCdm, LoadError>> {
    sqlx::query_as::<_, PatientRow>(PATIENT_SQL)
        .fetch(pool)
        .map(move |row| match row {
            Ok(r) => r.into_cdm(cfg),
            Err(source) => Err(LoadError::Database {
                table: "patient",
                source,
            }),
        })
        .boxed()
}

/// Alle Patienten in einen `Vec` (Abbruch beim ersten Fehler).
pub async fn load_patients(pool: &PgPool, cfg: LoaderConfig) -> Result<Vec<PatientCdm>, LoadError> {
    stream_patients(pool, cfg).try_collect().await
}

// ======================================================================
// ENCOUNTER  (stationär: fall + fall_bewegung, ambulant: fall + fall_besuche)
// ======================================================================

/// Spalten aus `fall`, die für jeden Encounter gebraucht werden
/// (per LEFT JOIN geladen, daher alle optional -> fehlender Fall wird als Fehler gemeldet).
#[derive(Debug, FromRow)]
struct FallPart {
    fall_fallnr: Option<String>,
    fall_pid: Option<String>,
    fall_aufndat: Option<PrimitiveDateTime>,
    fall_entldat: Option<PrimitiveDateTime>,
    fall_aufnahmegrund: Option<String>,
    fall_entlassart: Option<String>,
    fall_pat_status: Option<String>,
    fall_fallnr_mutter: Option<String>,
}

/// Quellunabhängige Sicht auf eine Bewegung bzw. einen Besuch.
struct MovementData {
    table: &'static str,
    fallnr: String,
    movement_id: String,
    start: PrimitiveDateTime,
    end: Option<PrimitiveDateTime>,
    pat_status: Option<String>,
    department_short_name: Option<String>,
    clinical_department_code: Option<String>,
    ward: Option<String>,
    room: Option<String>,
    bed: Option<String>,
    is_icu: bool,
    /// Ambulant (Besuch): Bewegung gilt per Konvention immer als abgeschlossen.
    always_finished: bool,
}

/// Eindeutige Quell-ID des Encounters: `<fallnr>_<bewegungs_id>`.
fn encounter_source_id(fallnr: &str, movement_id: &str) -> String {
    format!("{fallnr}_{movement_id}")
}

fn build_encounter(
    cfg: LoaderConfig,
    fall: FallPart,
    m: MovementData,
) -> Result<EncounterCdm, LoadError> {
    let t = m.table;
    let key = format!("{}/{}", m.fallnr, m.movement_id);

    // Fall muss existieren
    let Some(visit_number) = non_empty(fall.fall_fallnr) else {
        return Err(LoadError::MissingParent {
            table: t,
            key,
            parent_table: "fall",
        });
    };
    let pid = require(non_empty(fall.fall_pid), "fall", &visit_number, "pid")?;
    let admission = require(fall.fall_aufndat, "fall", &visit_number, "aufndat")?;
    let admission_datetime = to_offset(cfg, "fall", &visit_number, "aufndat", admission)?;
    let discharge_date = opt_to_offset(cfg, "fall", &visit_number, "entldat", fall.fall_entldat)?;

    let bed_status = require(
        non_empty(m.pat_status).or_else(|| non_empty(fall.fall_pat_status)),
        t,
        &key,
        "pat_status",
    )?;
    let movement_start = to_offset(cfg, t, &key, "beginn/tag", m.start)?;
    let movement_end = opt_to_offset(cfg, t, &key, "ende", m.end)?;

    // §301: Aufnahmegrund "0101" -> Stellen 1-2 und 3-4; Entlassungsgrund "19" -> Stellen 1-2 und 3
    let reason = non_empty(fall.fall_aufnahmegrund);
    let discharge = non_empty(fall.fall_entlassart);

    // Orte: Station -> Raum -> Bett
    let department = non_empty(m.department_short_name);
    let finished = m.always_finished || m.end.is_some();
    let mut locations = Vec::new();
    for (name, typ) in [
        (non_empty(m.ward), LocationCdmType::Ward),
        (non_empty(m.room), LocationCdmType::Room),
        (non_empty(m.bed), LocationCdmType::Bed),
    ] {
        if let Some(name) = name {
            locations.push(LocationCdm {
                name,
                manging_organization: department.clone(),
                is_icu: m.is_icu,
                typ,
                is_movement_finished: finished,
            });
        }
    }
    let ward_short_name = locations
        .iter()
        .find(|l| l.typ == LocationCdmType::Ward)
        .map(|l| l.name.clone());

    Ok(EncounterCdm {
        meta: MappingOpEncounter {
            id: encounter_source_id(&visit_number, &m.movement_id),
            operation_lv1: ProcessingOperation::UpdateAsCreate,
            operation_lv2: ProcessingOperation::UpdateAsCreate,
            operation_lv3: ProcessingOperation::UpdateAsCreate,
        },
        pid,
        visit_number,
        bed_status,
        admission_datetime,
        admission_reason_1_2: reason.as_deref().and_then(|r| char_slice(r, 0, 2)),
        admission_reason_3_4: reason.as_deref().and_then(|r| char_slice(r, 2, 2)),
        movement_id: m.movement_id,
        movement_start,
        movement_end,
        discharge_date,
        discharge_reason_12: discharge.as_deref().and_then(|r| char_slice(r, 0, 2)),
        discharge_reason_3: discharge.as_deref().and_then(|r| char_slice(r, 2, 1)),
        diagnosis: None, // Diagnosen werden vorerst nicht gelesen
        mothers_enc_number: non_empty(fall.fall_fallnr_mutter),
        ward_short_name,
        department_long_name: None,
        department_short_name: department,
        clinical_department_code: non_empty(m.clinical_department_code),
        is_icu_location: m.is_icu,
        is_registration: false,
        locations: (!locations.is_empty()).then_some(locations),
    })
}

// ---- stationär: fall_bewegung ---------------------------------------

const INPATIENT_SQL: &str = r#"
SELECT b.fallnr, b.bewegungs_id, b.beginn, b.ende, b.pat_status,
       b.fachabt, b.station, b.raum, b.bett, b.intensiv,
       f.fallnr        AS fall_fallnr,
       f.pid           AS fall_pid,
       f.aufndat       AS fall_aufndat,
       f.entldat       AS fall_entldat,
       f.aufnahmegrund AS fall_aufnahmegrund,
       f.entlassart    AS fall_entlassart,
       f.pat_status    AS fall_pat_status,
       f.fallnr_mutter AS fall_fallnr_mutter
FROM fall_bewegung b
LEFT JOIN fall f ON f.fallnr = b.fallnr
"#;

#[derive(Debug, FromRow)]
struct InpatientRow {
    fallnr: String,
    bewegungs_id: String,
    beginn: PrimitiveDateTime,
    ende: Option<PrimitiveDateTime>,
    pat_status: Option<String>,
    fachabt: Option<String>,
    station: Option<String>,
    raum: Option<String>,
    bett: Option<String>,
    intensiv: bool,
    #[sqlx(flatten)]
    fall: FallPart,
}

impl InpatientRow {
    fn into_cdm(self, cfg: LoaderConfig) -> Result<EncounterCdm, LoadError> {
        build_encounter(
            cfg,
            self.fall,
            MovementData {
                table: "fall_bewegung",
                fallnr: self.fallnr,
                movement_id: self.bewegungs_id,
                start: self.beginn,
                end: self.ende,
                pat_status: self.pat_status,
                department_short_name: self.fachabt,
                clinical_department_code: None,
                ward: self.station,
                room: self.raum,
                bed: self.bett,
                is_icu: self.intensiv,
                always_finished: false,
            },
        )
    }
}

/// Encounter je Eintrag in `fall_bewegung` (stationäre Bewegungen).
pub fn stream_inpatient_encounters(
    pool: &PgPool,
    cfg: LoaderConfig,
) -> BoxStream<'_, Result<EncounterCdm, LoadError>> {
    sqlx::query_as::<_, InpatientRow>(INPATIENT_SQL)
        .fetch(pool)
        .map(move |row| match row {
            Ok(r) => r.into_cdm(cfg),
            Err(source) => Err(LoadError::Database {
                table: "fall_bewegung",
                source,
            }),
        })
        .boxed()
}

// ---- ambulant: fall_besuche -----------------------------------------

const OUTPATIENT_SQL: &str = r#"
SELECT v.fallnr, v.bewegungs_id, v.tag, v.pat_status, v.oebenekurz,
       v.fachabt, v.fachabteilung,
       f.fallnr        AS fall_fallnr,
       f.pid           AS fall_pid,
       f.aufndat       AS fall_aufndat,
       f.entldat       AS fall_entldat,
       f.aufnahmegrund AS fall_aufnahmegrund,
       f.entlassart    AS fall_entlassart,
       f.pat_status    AS fall_pat_status,
       f.fallnr_mutter AS fall_fallnr_mutter
FROM fall_besuche v
LEFT JOIN fall f ON f.fallnr = v.fallnr
"#;

#[derive(Debug, FromRow)]
struct OutpatientRow {
    fallnr: String,
    bewegungs_id: String,
    tag: PrimitiveDateTime,
    pat_status: Option<String>,
    oebenekurz: Option<String>,
    fachabt: Option<String>,
    fachabteilung: Option<String>,
    #[sqlx(flatten)]
    fall: FallPart,
}

impl OutpatientRow {
    fn into_cdm(self, cfg: LoaderConfig) -> Result<EncounterCdm, LoadError> {
        build_encounter(
            cfg,
            self.fall,
            MovementData {
                table: "fall_besuche",
                fallnr: self.fallnr,
                movement_id: self.bewegungs_id,
                start: self.tag,
                end: None,
                pat_status: self.pat_status,
                department_short_name: self.fachabt,
                clinical_department_code: self.fachabteilung,
                ward: self.oebenekurz, // Organisationseinheit des Besuchs
                room: None,
                bed: None,
                is_icu: false,
                always_finished: true, // ambulant: per Konvention abgeschlossen
            },
        )
    }
}

/// Encounter je Eintrag in `fall_besuche` (ambulante Besuche).
pub fn stream_outpatient_encounters<'a>(
    pool: &'a PgPool,
    cfg: LoaderConfig,
) -> BoxStream<'a, Result<EncounterCdm, LoadError>> {
    sqlx::query_as::<_, OutpatientRow>(OUTPATIENT_SQL)
        .fetch(pool)
        .map(move |row| match row {
            Ok(r) => r.into_cdm(cfg),
            Err(source) => Err(LoadError::Database {
                table: "fall_besuche",
                source,
            }),
        })
        .boxed()
}

/// Alle Encounters: erst die Bewegungen, dann die Besuche.
pub fn stream_encounters<'a>(
    pool: &'a PgPool,
    cfg: LoaderConfig,
) -> BoxStream<'a, Result<EncounterCdm, LoadError>> {
    stream_inpatient_encounters(pool, cfg)
        .chain(stream_outpatient_encounters(pool, cfg))
        .boxed()
}

/// Alle Encounters in einen `Vec` (Abbruch beim ersten Fehler).
pub async fn load_encounters(
    pool: &PgPool,
    cfg: LoaderConfig,
) -> Result<Vec<EncounterCdm>, LoadError> {
    stream_encounters(pool, cfg).try_collect().await
}

// ======================================================================
// OBSERVATION  (Größe, Gewicht, Kopfumfang, Vitalstatus aus `fall`)
// ======================================================================

const OBSERVATION_SQL: &str = r#"
SELECT f.fallnr, f.pid, f.aufndat, f.verstorben_am, f.vitalstatus,
       round(f.groesse)::int8    AS groesse,     -- cm
       round(f.gewicht)::int8    AS gewicht,     -- g
       round(f.kopfumfang)::int8 AS kopfumfang   -- cm
FROM fall f
WHERE f.groesse IS NOT NULL OR f.gewicht IS NOT NULL OR f.kopfumfang IS NOT NULL
   OR f.vitalstatus IS NOT NULL OR f.verstorben_am IS NOT NULL
"#;

#[derive(Debug, FromRow)]
struct ObservationRow {
    fallnr: String,
    pid: String,
    aufndat: Option<PrimitiveDateTime>,
    verstorben_am: Option<PrimitiveDateTime>,
    vitalstatus: Option<String>,
    groesse: Option<i64>,
    gewicht: Option<i64>,
    kopfumfang: Option<i64>,
}

impl ObservationRow {
    /// `Ok(None)`, wenn die Zeile nach dem Mapping keinen einzigen Messwert enthält.
    fn into_cdm(self, cfg: LoaderConfig) -> Result<Option<ObservationCdm>, LoadError> {
        const T: &str = "fall";
        let key = self.fallnr.clone();

        let is_alive = derive_is_alive(self.verstorben_am, self.vitalstatus.as_deref());
        let length = to_usize(self.groesse, T, &key, "groesse")?;
        let weight = to_usize(self.gewicht, T, &key, "gewicht")?;
        let head_circumference = to_usize(self.kopfumfang, T, &key, "kopfumfang")?;

        if is_alive.is_none()
            && length.is_none()
            && weight.is_none()
            && head_circumference.is_none()
        {
            return Ok(None);
        }

        // Messzeitpunkt: Aufnahmezeitpunkt des Falls (bei Neugeborenen = Geburt)
        let effective = to_offset(
            cfg,
            T,
            &key,
            "aufndat",
            require(self.aufndat, T, &key, "aufndat")?,
        )?;

        Ok(Some(ObservationCdm {
            pid: self.pid,
            encounter_number: self.fallnr,
            effective_date: effective,
            is_alive,
            head_circumference,
            weight,
            length,
        }))
    }
}

/// Observations (eine je Fall mit Messwerten bzw. Vitalstatus).
pub fn stream_observations(
    pool: &PgPool,
    cfg: LoaderConfig,
) -> BoxStream<'_, Result<ObservationCdm, LoadError>> {
    sqlx::query_as::<_, ObservationRow>(OBSERVATION_SQL)
        .fetch(pool)
        .filter_map(move |row| async move {
            match row {
                Ok(r) => r.into_cdm(cfg).transpose(),
                Err(source) => Some(Err(LoadError::Database {
                    table: "fall",
                    source,
                })),
            }
        })
        .boxed()
}

/// Alle Observations in einen `Vec` (Abbruch beim ersten Fehler).
pub async fn load_observations(
    pool: &PgPool,
    cfg: LoaderConfig,
) -> Result<Vec<ObservationCdm>, LoadError> {
    stream_observations(pool, cfg).try_collect().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use fhir_core::canonical_model::canonical_patient::{InsuranceType, MaritalStatusCdm};

    use time::macros::datetime;

    #[test]
    fn gender_codes() {
        assert_eq!(map_gender("M"), Some(GenderCdm::Male));
        assert_eq!(map_gender("w"), Some(GenderCdm::Female));
        assert_eq!(map_gender("F"), Some(GenderCdm::Female));
        assert_eq!(map_gender("D"), Some(GenderCdm::Diverse));
        assert_eq!(map_gender("???"), None);
    }

    #[test]
    fn marital_status_german_and_hl7() {
        assert_eq!(map_marital_status("verheiratet"), MaritalStatusCdm::Married);
        assert_eq!(
            map_marital_status(" Geschieden "),
            MaritalStatusCdm::Divorced
        );
        assert_eq!(map_marital_status("S"), MaritalStatusCdm::NeverMarried);
        assert_eq!(
            map_marital_status("keine ahnung"),
            MaritalStatusCdm::Unknown
        );
    }

    #[test]
    fn insurance_kvnr() {
        assert_eq!(classify_insurance("X000001000"), InsuranceType::GkvPkv);
        assert_eq!(classify_insurance("12345"), InsuranceType::Other);
    }

    #[test]
    fn reason_slices() {
        assert_eq!(char_slice("0101", 0, 2).as_deref(), Some("01"));
        assert_eq!(char_slice("0101", 2, 2).as_deref(), Some("01"));
        assert_eq!(char_slice("19", 0, 2).as_deref(), Some("19"));
        assert_eq!(char_slice("19", 2, 1), None);
    }

    #[test]
    fn vital_status() {
        assert_eq!(
            derive_is_alive(None, Some("Gesundes Neugeborenes")),
            Some(true)
        );
        assert_eq!(derive_is_alive(None, Some("Phototherapie")), Some(true));
        assert_eq!(derive_is_alive(None, Some("Totgeburt")), Some(false));
        assert_eq!(
            derive_is_alive(Some(datetime!(2006-01-02 10:00)), None),
            Some(false)
        );
        assert_eq!(derive_is_alive(None, Some("  ")), None);
        assert_eq!(derive_is_alive(None, None), None);
    }

    #[test]
    fn dst_handling() {
        let cfg = LoaderConfig::default();
        // Winter: +01:00
        let w = to_offset(cfg, "t", "k", "c", datetime!(2006-01-01 12:30)).unwrap();
        assert_eq!(w.offset().whole_hours(), 1);
        // Sommer: +02:00
        let s = to_offset(cfg, "t", "k", "c", datetime!(2006-07-01 12:30)).unwrap();
        assert_eq!(s.offset().whole_hours(), 2);
        // Lücke bei Umstellung (2006-03-26 02:30 existiert nicht)
        assert!(matches!(
            to_offset(cfg, "t", "k", "c", datetime!(2006-03-26 02:30)),
            Err(LoadError::NonexistentLocalTime { .. })
        ));
        // doppelte Stunde (2006-10-29 02:30) -> die frühere (+02:00)
        let a = to_offset(cfg, "t", "k", "c", datetime!(2006-10-29 02:30)).unwrap();
        assert_eq!(a.offset().whole_hours(), 2);
    }

    #[test]
    fn yes_no() {
        assert_eq!(
            parse_yes_no(Some("J".into()), "t", "k", "c").unwrap(),
            Some(true)
        );
        assert_eq!(
            parse_yes_no(Some(" n ".into()), "t", "k", "c").unwrap(),
            Some(false)
        );
        assert_eq!(parse_yes_no(None, "t", "k", "c").unwrap(), None);
        assert!(parse_yes_no(Some("vielleicht".into()), "t", "k", "c").is_err());
    }
}
