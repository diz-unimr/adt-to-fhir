use crate::canonical_model::canonical_location::{LocationCdm, LocationCdmType};
use crate::fhir_error::FhirMappingError;
use crate::mapping::misc::{
    EntryRequestType, build_usual_identifier_by_components, build_usual_identifier_by_value,
    bundle_entry, get_cc_with_one_code, get_meta, resource_ref,
};
use adt_config::config::Fhir;
use fhir_model::r4b::resources::{BundleEntry, Location, ResourceType};

pub fn map(input: &[LocationCdm], config: &Fhir) -> Result<Vec<BundleEntry>, FhirMappingError> {
    let mapped_locations = input
        .iter()
        .map(|loc| map_to_fhir(loc, config))
        .collect::<Result<Vec<_>, _>>()?;

    let bundle_entries = mapped_locations
        .into_iter()
        .map(|res| bundle_entry(res, EntryRequestType::UpdateAsCreate, config))
        .collect::<Result<Vec<_>, _>>()?;

    Ok(bundle_entries)
}
static LOCATION_TYPE_SYSTEM: &str = "http://terminology.hl7.org/CodeSystem/location-physical-type";
pub fn map_to_fhir(input: &LocationCdm, config: &Fhir) -> Result<Location, FhirMappingError> {
    match input.typ {
        LocationCdmType::Ward => {
            let mut location = Location::builder()
                .meta(get_meta(config)?)
                .physical_type(get_cc_with_one_code(
                    "wa".to_string(),
                    LOCATION_TYPE_SYSTEM.to_string(),
                )?)
                .identifier(vec![Some(build_usual_identifier_by_components(
                    get_location_identifier(input.name.as_str(), input.is_icu),
                    config.location.system_ward.to_string(),
                )?)])
                .build()?;
            if input.is_icu {
                location.r#type = vec![Some(get_cc_with_one_code(
                    "ICU".to_string(),
                    "http://terminology.hl7.org/CodeSystem/v3-RoleCode".to_string(),
                )?)]
            }
            if let Some(dep_id) = &input.manging_organization {
                location.managing_organization = Some(resource_ref(
                    &ResourceType::Organization,
                    dep_id.as_str(),
                    config.organization.ward.system.as_str(),
                )?)
            }

            Ok(location)
        }
        LocationCdmType::Room => Ok(Location::builder()
            .meta(get_meta(config)?)
            .physical_type(get_cc_with_one_code(
                "ro".to_string(),
                LOCATION_TYPE_SYSTEM.to_string(),
            )?)
            .identifier(vec![Some(build_usual_identifier_by_value(
                input.name.to_string(),
                config.location.system_room.to_string(),
            )?)])
            .build()?),
        LocationCdmType::Bed => Ok(Location::builder()
            .meta(get_meta(config)?)
            .physical_type(get_cc_with_one_code(
                "bd".to_string(),
                LOCATION_TYPE_SYSTEM.to_string(),
            )?)
            .identifier(vec![Some(build_usual_identifier_by_value(
                input.name.to_string(),
                config.location.system_bed.to_string(),
            )?)])
            .build()?),
    }
}
// location may be used by an ICU facility
// this status may change over time, but it will not change while a patient is assigned to it.
// therefore it will suffice to add ICU status to every location identifier, if needed.
fn get_location_identifier(location_id: &str, is_icu: bool) -> Vec<&str> {
    // location may be assigned to a ICU to be able to reference both states, we add status here.
    if is_icu {
        vec![location_id, "ICU"]
    } else {
        vec![location_id]
    }
}
