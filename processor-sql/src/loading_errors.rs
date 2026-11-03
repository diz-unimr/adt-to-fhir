// ======================================================================
// Fehlertyp
// ======================================================================

use time::PrimitiveDateTime;

/// Fehler beim Laden/Mappen. Jeder Fehler nennt Tabelle und Schlüssel des
/// betroffenen Datensatzes, damit er in den Quelldaten gefunden werden kann.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// Datenbankfehler (Verbindung, SQL, Dekodierung einer Spalte).
    #[error("Datenbankfehler beim Lesen von `{table}`: {source}")]
    Database {
        table: &'static str,
        #[source]
        source: sqlx::Error,
    },

    /// Ein Pflichtfeld des Ziel-Structs ist in der Quelle NULL oder leer.
    #[error("{table} [{key}]: Pflichtfeld `{column}` ist leer")]
    MissingRequired {
        table: &'static str,
        key: String,
        column: &'static str,
    },

    /// Der übergeordnete Datensatz (z.B. der Fall zu einer Bewegung) existiert nicht.
    #[error("{table} [{key}]: kein passender Datensatz in `{parent_table}`")]
    MissingParent {
        table: &'static str,
        key: String,
        parent_table: &'static str,
    },

    /// Ein Wert hat ein unerwartetes Format / ist nicht zuordenbar.
    #[error("{table} [{key}]: Spalte `{column}` hat ungültigen Wert `{value}` ({reason})")]
    InvalidValue {
        table: &'static str,
        key: String,
        column: &'static str,
        value: String,
        reason: &'static str,
    },

    /// Lokale Zeit existiert in der Zeitzone nicht (Lücke bei Umstellung auf Sommerzeit).
    #[error(
        "{table} [{key}]: Zeitpunkt {value} in Spalte `{column}` existiert in Zeitzone {timezone} nicht (Sommerzeit-Lücke)"
    )]
    NonexistentLocalTime {
        table: &'static str,
        key: String,
        column: &'static str,
        value: PrimitiveDateTime,
        timezone: String,
    },
}
