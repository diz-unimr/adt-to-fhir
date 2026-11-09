use anyhow::anyhow;
use config::{Config, Environment, File};
use serde::{Deserialize, Serialize};
use time_tz::Tz;
use validator::Validate;
#[derive(Default, Debug, Deserialize, Clone, Validate)]
pub struct App {
    pub log_level: String,
    pub telemetry_endpoint: String,
}

#[derive(Default, Debug, Deserialize, Clone)]
pub struct ProcessorConfig {
    pub kafka: Kafka,
    pub data_source: DataSource,
    pub db_connection_url: Option<String>,
}

#[derive(Deserialize, Clone, Debug, Validate)]
pub struct Kafka {
    pub brokers: String,
    pub security_protocol: String,
    pub ssl: Option<Ssl>,
    pub consumer_group: String,
    pub input_topic: String,
    pub output_topic: String,
    pub offset_reset: String,
    #[validate(range(min = 1, max = 20))]
    pub num_partitions: i32,
}
impl Default for Kafka {
    fn default() -> Kafka {
        Kafka {
            brokers: "localhost:9092".to_string(),
            security_protocol: "plaintext".to_string(),
            ssl: None,
            consumer_group: "adt-to-fhir".to_string(),
            input_topic: "adt-hl7".to_string(),
            output_topic: "adt-fhir".to_string(),
            offset_reset: "earliest".to_string(),
            num_partitions: 1,
        }
    }
}

#[derive(Deserialize, Clone)]
pub struct Fhir {
    pub check_mode: CheckMode,
    pub facility_id: String,
    pub bundle_identifier_system: String,
    pub person: PatientConfig,
    pub fall: FallConfig,
    pub location: LocationConfig,
    pub meta_source: String,
    pub condition: SystemConfig,
    pub observation: ObservationConfig,
    pub organization: OrganizationConfig,
}

#[derive(Default, Debug, Deserialize, Clone)]
pub struct PatientConfig {
    pub profile: String,
    pub system: String,
    pub other_insurance_system: String,
}

#[derive(Default, Debug, Deserialize, Clone)]
pub struct FallConfig {
    pub profile: String,
    pub system: String,
    pub einrichtungskontakt: SystemConfig,
    pub abteilungskontakt: SystemConfig,
    pub versorgungsstellenkontakt: SystemConfig,
}
#[derive(Default, Debug, Deserialize, Clone)]
pub struct LocationConfig {
    pub system_ward: String,
    pub system_room: String,
    pub system_bed: String,
}

#[derive(Default, Debug, Deserialize, Clone)]
pub struct ObservationConfig {
    pub system: String,
    pub profile_head_circumference: String,
    pub profile_weight: String,
    pub profile_vital_status: String,
    pub profile_height: String,
}

#[derive(Default, Debug, Deserialize, Clone)]
pub struct OrganizationConfig {
    pub department: SystemConfig,
    pub ward: SystemConfig,
}

#[derive(Default, Debug, Deserialize, Clone)]
pub struct SystemConfig {
    pub system: String,
}

#[derive(Default, Debug, Deserialize, Clone)]
pub struct Ssl {
    pub ca_location: Option<String>,
    pub certificate_location: Option<String>,
    pub key_location: Option<String>,
    pub key_password: Option<String>,
}

#[derive(Deserialize, Clone)]
pub struct AppConfig {
    pub app: App,
    pub processor_config: ProcessorConfig,
    pub fhir: Fhir,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckMode {
    Strict,
    Lenient,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum DataSource {
    Database,
    #[default]
    KafkaTopic,
}

impl AppConfig {
    pub fn new() -> anyhow::Result<Self> {
        Self::with_env(Environment::default().separator("."))
    }
    pub fn with_env(env: Environment) -> anyhow::Result<Self> {
        Config::builder()
            // default config from file
            .add_source(File::with_name("app.yaml"))
            // override values from environment variables
            .add_source(env)
            .build()?
            // .map_err(|e| anyhow!(e))
            .try_deserialize::<Self>()
            // validate
            .map(|c| match c.processor_config.kafka.validate() {
                Ok(()) => Ok(c),
                Err(e) => Err(anyhow!(e)),
            })?
    }
}

#[derive(Debug, Clone, Copy)]
pub struct LoaderConfig {
    // todo: integrate into app.yaml
    /// Zeitzone, in der die (zeitzonenlosen) `TIMESTAMP`-Spalten gespeichert sind.
    /// Daraus wird der `OffsetDateTime` inkl. Sommerzeit berechnet.
    pub timezone: &'static Tz,
}

impl Default for LoaderConfig {
    fn default() -> Self {
        Self {
            timezone: time_tz::timezones::db::europe::BERLIN,
        }
    }
}

#[cfg(test)]
mod tests {
    // config test are in main crate, since app.yaml is also there
}
