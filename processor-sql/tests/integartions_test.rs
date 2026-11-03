//! End-to-End-Tests: echte PostgreSQL, echtes Schema, echte Queries.
//!
//! `#[sqlx::test]` legt pro Test eine frische, leere Datenbank an, wendet die
//! Migrationen aus `./migrations` an, lädt optional die Fixtures und räumt danach auf.
//! Die Tests sind dadurch voneinander unabhängig und laufen parallel.
//!
//! Start:  DATABASE_URL=postgres://postgres@localhost/postgres cargo test
//! (der DB-Benutzer braucht das Recht CREATEDB)
//!
//! docker run -p 5432:5432 -e POSTGRES_PASSWORD=devpassword123 -e POSTGRES_USER=devadmin -e POSTGRES_DB=devdb --name rust_test_db postgres:18

#[cfg(test)]
mod tests {
    use adt_config::config::LoaderConfig;
    use chrono::NaiveDate;
    use fhir_core::canonical_model::canonical_encounter::EncounterCdm;
    use fhir_core::canonical_model::canonical_location::{LocationCdm, LocationCdmType};
    use fhir_core::canonical_model::canonical_meta::{
        MappingOpEncounter, MappingOpPatient, ProcessingOperation,
    };
    use fhir_core::canonical_model::canonical_obervation::ObservationCdm;
    use futures::stream::{BoxStream, StreamExt};
    use sqlx::PgPool;

    use time::macros::datetime;
    // ----------------------------------------------------------------------
    // Hilfsfunktionen
    // ----------------------------------------------------------------------

    use fhir_core::canonical_model::canonical_patient::{
        AddressCdm, CdmDates, GenderCdm, Insurance, InsuranceType, MaritalStatusCdm, PatientCdm,
        PersonName,
    };
    use processor_sql::cdm_loader::{
        load_encounters, load_observations, load_patients, stream_encounters,
        stream_inpatient_encounters, stream_observations, stream_outpatient_encounters,
        stream_patients,
    };
    use processor_sql::loading_errors::LoadError;

    /// Stream komplett lesen und in Treffer/Fehler trennen. Dass das überhaupt klappt,
    /// zeigt schon: ein fehlerhafter Datensatz stoppt den Stream nicht.
    async fn drain<T>(mut s: BoxStream<'_, Result<T, LoadError>>) -> (Vec<T>, Vec<LoadError>) {
        let (mut ok, mut err) = (Vec::new(), Vec::new());
        while let Some(item) = s.next().await {
            match item {
                Ok(v) => ok.push(v),
                Err(e) => err.push(e),
            }
        }
        (ok, err)
    }

    // Die Queries haben kein ORDER BY -> Tests dürfen sich nicht auf die Reihenfolge verlassen.
    fn patient<'a>(v: &'a [PatientCdm], pid: &str) -> &'a PatientCdm {
        v.iter()
            .find(|p| p.pid == pid)
            .unwrap_or_else(|| panic!("Patient {pid} fehlt"))
    }

    fn encounter<'a>(v: &'a [EncounterCdm], id: &str) -> &'a EncounterCdm {
        v.iter()
            .find(|e| e.meta.id == id)
            .unwrap_or_else(|| panic!("Encounter {id} fehlt"))
    }

    fn date(y: i32, m: u32, d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, d).unwrap()
    }

    fn all_update_as_create() -> (
        ProcessingOperation,
        ProcessingOperation,
        ProcessingOperation,
    ) {
        let op = ProcessingOperation::UpdateAsCreate;
        (op, op, op)
    }

    // ----------------------------------------------------------------------
    // Smoke-Test: alle Queries laufen auch auf leeren Tabellen
    // ----------------------------------------------------------------------
    #[sqlx::test(migrations = "./db/migrations/")]
    async fn all_queries_run_on_empty_database(pool: PgPool) {
        let cfg = LoaderConfig::default();
        let (p, pe) = drain(stream_patients(&pool, cfg)).await;
        let (e, ee) = drain(stream_encounters(&pool, cfg)).await;
        let (o, oe) = drain(stream_observations(&pool, cfg)).await;
        assert!(p.is_empty() && e.is_empty() && o.is_empty());
        assert!(pe.is_empty() && ee.is_empty() && oe.is_empty());
    }

    // ----------------------------------------------------------------------
    // Patient
    // ----------------------------------------------------------------------
    #[sqlx::test(migrations = "./db/migrations", fixtures("cdm_sample.sql"))]
    async fn patients_are_mapped(pool: PgPool) {
        let (patients, errors) = drain(stream_patients(&pool, LoaderConfig::default())).await;

        // 3 gute Patienten, 1 mit ungültigem Geschlechts-Code
        assert_eq!(patients.len(), 3);
        assert_eq!(errors.len(), 1);
        assert!(
            matches!(&errors[0], LoadError::InvalidValue { table: "patient", key, column: "geschlecht", value, .. }
            if key == "777777" && value == "Q"),
            "unerwarteter Fehler: {:?}",
            errors[0]
        );

        // --- vollständig befüllter Patient (Werte aus der ODS-Beispieldatei) ---
        let ops = all_update_as_create();
        let given = vec![Some("Max".to_owned()), Some("Peter".to_owned())];
        assert_eq!(
            patient(&patients, "888888"),
            &PatientCdm {
                meta: MappingOpPatient {
                    id: "888888".into(),
                    operation: ops.0
                },
                pid: "888888".into(),
                encounter_number: None,
                gender: Some(GenderCdm::Male),
                date_of_birth: Some(CdmDates::Date(date(1964, 8, 15))),
                marital_status: Some(MaritalStatusCdm::Married), // "verheiratet"
                nationality: None,
                is_multiple_birth: None,
                names: vec![
                    Some(PersonName {
                        family: Some("NachName".into()),
                        is_maiden: Some(false),
                        given_name: given.clone(),
                        name_prefix: Some("Dipl.Ing.".into()), // titel
                        name_extension: Some("Prinz".into()),  // name_suffix
                        name_affix: Some("zu".into()),         // name_prefix (Vorsatzwort)
                    }),
                    Some(PersonName {
                        family: Some("Geburtsname".into()),
                        is_maiden: Some(true),
                        given_name: given,
                        name_prefix: None,
                        name_extension: None,
                        name_affix: None,
                    }),
                ],
                multiple_birth_order: None,
                mother_case_number_birth: Some("222222222".into()), // aus fall.fallnr_mutter
                is_deceased_indicator: Some(false),
                occupation: None,
                time_of_death: None,
                replaced_by_pid: Some("55555555".into()),
                address: vec![Some(AddressCdm {
                    street_and_number: vec![Some("Musterstrasse 1".into())],
                    city: Some("Musterstadt".into()),
                    zip_code: Some("33333".into()),
                    country: None,
                })],
                // zwei Fälle mit je einer Versichertennummer, alphabetisch sortiert
                insurance: vec![
                    Some(Insurance {
                        insurance_number: "X000001000".into(),
                        assigner_id: String::new(),
                        valid_from: None,
                        valid_to: None,
                        insurance_type: Some(InsuranceType::GkvPkv),
                    }),
                    Some(Insurance {
                        insurance_number: "Y000002000".into(),
                        assigner_id: String::new(),
                        valid_from: None,
                        valid_to: None,
                        insurance_type: Some(InsuranceType::GkvPkv),
                    }),
                ],
            }
        );

        // --- nur PID vorhanden: alles Fehlende muss None / leer sein ---
        let p = patient(&patients, "666666");
        assert_eq!(p.gender, None);
        assert_eq!(p.date_of_birth, None);
        assert_eq!(p.marital_status, None);
        assert!(p.names.is_empty() && p.address.is_empty() && p.insurance.is_empty());
        assert_eq!(p.mother_case_number_birth, None);
        assert_eq!(p.replaced_by_pid, None);
        assert_eq!(p.time_of_death, None);

        // --- verstorben im Sommer: Offset +02:00, "W" -> weiblich, "S" -> ledig ---
        let p = patient(&patients, "999999");
        assert_eq!(p.gender, Some(GenderCdm::Female));
        assert_eq!(p.marital_status, Some(MaritalStatusCdm::NeverMarried));
        assert_eq!(p.is_deceased_indicator, Some(true));
        assert_eq!(
            p.time_of_death,
            Some(CdmDates::Datetime(datetime!(2006-07-01 12:30 +2)))
        );
        // Nachname ohne Vornamen ergibt trotzdem einen Namenseintrag
        assert_eq!(p.names.len(), 1);
        assert_eq!(
            p.names[0].as_ref().unwrap().family.as_deref(),
            Some("Muster")
        );
        assert!(p.names[0].as_ref().unwrap().given_name.is_empty());
        // Versichertennummer ohne KVNR-Format
        assert_eq!(
            p.insurance[0].as_ref().unwrap().insurance_type,
            Some(InsuranceType::Other)
        );
    }

    // ----------------------------------------------------------------------
    // Encounter
    // ----------------------------------------------------------------------
    #[sqlx::test(migrations = "./db/migrations", fixtures("cdm_sample.sql"))]
    async fn inpatient_encounter_is_mapped(pool: PgPool) {
        let (enc, _) = drain(stream_inpatient_encounters(&pool, LoaderConfig::default())).await;
        let ops = all_update_as_create();

        // vollständige Bewegung aus der ODS-Beispieldatei (Winter: +01:00)
        assert_eq!(
            encounter(&enc, "12334566_34433434"),
            &EncounterCdm {
                meta: MappingOpEncounter {
                    id: "12334566_34433434".into(),
                    operation_lv1: ops.0,
                    operation_lv2: ops.1,
                    operation_lv3: ops.2,
                },
                pid: "888888".into(),
                visit_number: "12334566".into(),
                bed_status: "I".into(),
                admission_datetime: datetime!(2006-01-01 12:30 +1),
                admission_reason_1_2: Some("01".into()),
                admission_reason_3_4: Some("01".into()),
                movement_id: "34433434".into(),
                movement_start: datetime!(2006-01-01 12:30 +1),
                movement_end: Some(datetime!(2006-01-01 12:36 +1)),
                discharge_date: Some(datetime!(2006-01-13 12:47 +1)),
                discharge_reason_12: Some("19".into()),
                discharge_reason_3: None, // "19" hat nur 2 Stellen
                diagnosis: None,
                mothers_enc_number: Some("222222222".into()),
                ward_short_name: Some("GEBSTKREIS".into()),
                department_long_name: None,
                department_short_name: Some("GYN".into()),
                clinical_department_code: None,
                is_icu_location: false,
                is_registration: false,
                locations: Some(vec![
                    LocationCdm {
                        name: "GEBSTKREIS".into(),
                        manging_organization: Some("GYN".into()),
                        is_icu: false,
                        typ: LocationCdmType::Ward,
                        is_movement_finished: true,
                    },
                    LocationCdm {
                        name: "GEB K9".into(),
                        manging_organization: Some("GYN".into()),
                        is_icu: false,
                        typ: LocationCdmType::Room,
                        is_movement_finished: true,
                    },
                    LocationCdm {
                        name: "2".into(),
                        manging_organization: Some("GYN".into()),
                        is_icu: false,
                        typ: LocationCdmType::Bed,
                        is_movement_finished: true,
                    },
                ]),
            }
        );

        // nur Pflichtspalten: pat_status-Fallback aus dem Fall, Sommerzeit (+02:00), alles Optionale None
        let e = encounter(&enc, "555_1");
        assert_eq!(e.bed_status, "O");
        assert_eq!(e.admission_datetime, datetime!(2006-03-26 12:00 +2));
        assert_eq!(e.movement_end, None);
        assert_eq!(e.locations, None);
        assert_eq!(e.ward_short_name, None);
        assert_eq!(e.department_short_name, None);
        assert_eq!(e.discharge_date, None);
        assert_eq!(e.admission_reason_1_2, None);

        // Intensivstation: Flag wird bis in die Location durchgereicht
        let e = encounter(&enc, "556_7");
        assert!(e.is_icu_location);
        let locs = e.locations.as_ref().unwrap();
        assert_eq!(locs.len(), 1);
        assert!(locs[0].is_icu && locs[0].typ == LocationCdmType::Ward);
    }

    #[sqlx::test(migrations = "./db/migrations", fixtures("cdm_sample.sql"))]
    async fn outpatient_encounter_is_mapped(pool: PgPool) {
        let (enc, errors) =
            drain(stream_outpatient_encounters(&pool, LoaderConfig::default())).await;
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(enc.len(), 1);

        let e = &enc[0];
        assert_eq!(e.meta.id, "12334566_12312312");
        assert_eq!(e.movement_start, datetime!(2006-01-01 01:30 +1));
        assert_eq!(e.movement_end, None);
        assert_eq!(e.ward_short_name.as_deref(), Some("GEBPOLAMB"));
        assert_eq!(e.department_short_name.as_deref(), Some("GEB"));
        assert_eq!(e.clinical_department_code.as_deref(), Some("2500"));
        // ambulant: per Konvention immer abgeschlossen, obwohl kein Ende vorhanden ist
        assert!(
            e.locations
                .as_ref()
                .unwrap()
                .iter()
                .all(|l| l.is_movement_finished)
        );
    }

    #[sqlx::test(migrations = "./db/migrations", fixtures("cdm_sample.sql"))]
    async fn broken_encounters_yield_typed_errors_without_stopping_the_stream(pool: PgPool) {
        let (ok, errors) = drain(stream_encounters(&pool, LoaderConfig::default())).await;

        // 3 stationäre + 1 ambulanter Encounter gehen durch, 2 Datensätze sind fehlerhaft
        assert_eq!(ok.len(), 4);
        assert_eq!(errors.len(), 2);

        // Bewegung ohne Fall
        assert!(
            errors.iter().any(|e| matches!(e,
            LoadError::MissingParent { table: "fall_bewegung", key, parent_table: "fall" }
            if key == "404/1")),
            "MissingParent fehlt: {errors:?}"
        );
        // Aufnahmezeit in der Sommerzeit-Lücke
        assert!(
            errors.iter().any(|e| matches!(e,
            LoadError::NonexistentLocalTime { table: "fall", key, column: "aufndat", .. }
            if key == "557")),
            "NonexistentLocalTime fehlt: {errors:?}"
        );
        // Fehlermeldungen sind für Menschen lesbar und nennen den Datensatz
        assert!(errors.iter().all(|e| !e.to_string().is_empty()));
    }

    // ----------------------------------------------------------------------
    // Observation
    // ----------------------------------------------------------------------
    #[sqlx::test(migrations = "./db/migrations", fixtures("cdm_sample.sql"))]
    async fn observations_are_mapped(pool: PgPool) {
        let (obs, errors) = drain(stream_observations(&pool, LoaderConfig::default())).await;

        // Fälle ohne Messwert/Vitalstatus (555, 557, 12334567) erzeugen KEINE Observation
        assert_eq!(obs.len(), 2);

        // Fall 558 hat eine negative Größe
        assert_eq!(errors.len(), 1);
        assert!(matches!(&errors[0],
        LoadError::InvalidValue { table: "fall", key, column: "groesse", .. } if key == "558"));

        let neugeborenes = obs
            .iter()
            .find(|o| o.encounter_number == "12334566")
            .unwrap();
        assert_eq!(
            neugeborenes,
            &ObservationCdm {
                pid: "888888".into(),
                encounter_number: "12334566".into(),
                effective_date: datetime!(2006-01-01 12:30 +1),
                is_alive: Some(true), // "Gesundes Neugeborenes"
                head_circumference: None,
                weight: Some(3650),
                length: Some(53),
            }
        );

        // verstorben_am gesetzt -> is_alive = false, sonst keine Messwerte
        let verstorben = obs.iter().find(|o| o.encounter_number == "556").unwrap();
        assert_eq!(verstorben.is_alive, Some(false));
        assert_eq!(
            (
                verstorben.weight,
                verstorben.length,
                verstorben.head_circumference
            ),
            (None, None, None)
        );
        assert_eq!(verstorben.effective_date, datetime!(2006-06-30 08:00 +2));
    }

    // ----------------------------------------------------------------------
    // load_*-Wrapper brechen beim ersten Fehler ab
    // ----------------------------------------------------------------------
    #[sqlx::test(migrations = "./db/migrations", fixtures("cdm_sample.sql"))]
    async fn load_wrappers_fail_fast(pool: PgPool) {
        let cfg = LoaderConfig::default();
        assert!(matches!(
            load_patients(&pool, cfg).await,
            Err(LoadError::InvalidValue { .. })
        ));
        assert!(load_encounters(&pool, cfg).await.is_err());
        assert!(load_observations(&pool, cfg).await.is_err());
    }

    // ----------------------------------------------------------------------
    // Datenbankfehler werden als LoadError::Database gemeldet
    // ----------------------------------------------------------------------

    // Achtung: #[sqlx::test] wendet ein vorhandenes `migrations/`-Verzeichnis AUTOMATISCH an,
    // selbst ohne Angabe. Hier soll die DB aber leer bleiben -> explizit abschalten.
    #[sqlx::test(migrations = false)]
    async fn missing_tables_yield_database_error(pool: PgPool) {
        // bewusst OHNE Migration: die Tabellen existieren nicht
        let (_, errors) = drain(stream_patients(&pool, LoaderConfig::default())).await;
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            &errors[0],
            LoadError::Database {
                table: "patient",
                ..
            }
        ));
    }
}
