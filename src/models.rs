use crate::utils::serde_optional_e164;
use bytes::Bytes;
use libsignal_core::E164;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

/// Attachment represents an attachment received from a peer
#[derive(Debug, Serialize, Deserialize)]
pub struct Attachment<R> {
    pub content_type: String,
    pub reader: R,
}

/// Mirror of the protobuf ContactDetails message
/// but with stronger types (e.g. `ServiceAddress` instead of optional uuid and string phone numbers)
/// and some helper functions
#[derive(Debug, Serialize, Deserialize)]
pub struct Contact {
    pub uuid: Uuid,
    #[serde(with = "serde_optional_e164")]
    pub phone_number: Option<E164>,
    pub name: String,
    pub expire_timer: u32,
    pub expire_timer_version: u32,
    pub inbox_position: u32,
    #[serde(skip)]
    pub avatar: Option<Attachment<Bytes>>,
}

#[derive(Error, Debug)]
pub enum ParseContactError {
    #[error(transparent)]
    Protobuf(#[from] prost::DecodeError),
    #[error(transparent)]
    Uuid(#[from] uuid::Error),
    #[error("missing UUID")]
    MissingUuid,
    #[error("missing profile key")]
    MissingProfileKey,
    #[error("missing avatar content-type")]
    MissingAvatarContentType,
}

impl Contact {
    pub fn from_proto(
        contact_details: crate::proto::ContactDetails,
        avatar_data: Option<Bytes>,
    ) -> Result<Self, ParseContactError> {
        Ok(Self {
            uuid: crate::utils::parse_uuid_with_fallback(
                contact_details.aci_binary.as_deref(),
                contact_details.aci.as_deref(),
            )
            .ok_or(ParseContactError::MissingUuid)?,
            phone_number: contact_details.number.as_ref().and_then(|n| {
                n.parse::<E164>()
                    .inspect_err(|e| {
                        tracing::warn!(e=%e, "unparseable phone number");
                    })
                    .ok()
            }),
            name: contact_details.name().into(),
            expire_timer: contact_details.expire_timer(),
            expire_timer_version: contact_details.expire_timer_version(),
            inbox_position: contact_details.inbox_position(),
            avatar: contact_details.avatar.and_then(|avatar| {
                if let (Some(content_type), Some(avatar_data)) =
                    (avatar.content_type, avatar_data)
                {
                    Some(Attachment {
                        content_type,
                        reader: avatar_data,
                    })
                } else {
                    tracing::warn!("missing avatar content-type, skipping.");
                    None
                }
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ACI: Uuid = Uuid::from_u128(1);

    fn read(
        aci_binary: Option<Uuid>,
        aci: Option<Uuid>,
    ) -> Result<Contact, ParseContactError> {
        let details = crate::proto::ContactDetails {
            aci_binary: aci_binary.map(|aci| aci.as_bytes().to_vec()),
            aci: aci.map(|aci| aci.to_string()),
            ..Default::default()
        };
        Contact::from_proto(details, None)
    }

    #[test]
    fn a_contact_is_named_by_the_binary_or_the_text_field() {
        assert_eq!(read(None, Some(ACI)).unwrap().uuid, ACI);
        assert_eq!(read(Some(ACI), None).unwrap().uuid, ACI);
    }

    #[test]
    fn a_contact_with_neither_field_is_refused() {
        assert!(matches!(
            read(None, None),
            Err(ParseContactError::MissingUuid)
        ));
    }
}
