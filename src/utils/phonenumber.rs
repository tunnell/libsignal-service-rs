type ParseError = <libsignal_core::E164 as std::str::FromStr>::Err;

#[cfg(feature = "phonenumber")]
pub fn phonenumber_to_signal(
    number: &phonenumber::PhoneNumber,
) -> libsignal_core::E164 {
    format!("+{}{}", number.code().value(), number.national())
        .parse()
        .expect("valid phonenumber")
}

#[cfg(feature = "phonenumber")]
pub fn phonenumber_from_signal(
    number: &libsignal_core::E164,
) -> phonenumber::PhoneNumber {
    phonenumber::parse(None, number.to_string()).expect("valid phonenumber")
}

pub trait TryIntoE164: Sized {
    fn try_into_e164(self) -> Result<libsignal_core::E164, ParseError>;
}

impl TryIntoE164 for &str {
    fn try_into_e164(self) -> Result<libsignal_core::E164, ParseError> {
        self.parse()
    }
}

impl TryIntoE164 for libsignal_core::E164 {
    fn try_into_e164(self) -> Result<libsignal_core::E164, ParseError> {
        Ok(self)
    }
}

#[cfg(feature = "phonenumber")]
impl TryIntoE164 for phonenumber::PhoneNumber {
    fn try_into_e164(self) -> Result<libsignal_core::E164, ParseError> {
        Ok(phonenumber_to_signal(&self))
    }
}

#[cfg(feature = "phonenumber")]
impl TryIntoE164 for &phonenumber::PhoneNumber {
    fn try_into_e164(self) -> Result<libsignal_core::E164, ParseError> {
        Ok(phonenumber_to_signal(self))
    }
}

#[cfg(all(test, feature = "phonenumber"))]
mod tests {
    use super::*;

    #[test]
    fn a_number_becomes_what_its_own_formatter_prints() {
        for text in [
            "+15555550100",
            "+74955550100",
            "+4930555550100",
            "+442055550100",
            "+6495550100",
            "+85225550100",
            "+2250155550100",
        ] {
            let number = phonenumber::parse(None, text).unwrap();
            assert_eq!(number.to_string(), text);
            assert_eq!(phonenumber_to_signal(&number).to_string(), text);
        }
    }

    #[test]
    fn leading_zeros_of_the_national_number_are_kept() {
        for (text, zeros) in [("+390555550100", 1), ("+3900555550100", 2)] {
            let number = phonenumber::parse(None, text).unwrap();
            assert_eq!(number.national().zeros(), zeros);
            assert_eq!(phonenumber_to_signal(&number).to_string(), text);
        }
    }

    #[test]
    fn a_number_is_converted_without_the_table_of_countries() {
        let number: phonenumber::PhoneNumber =
            serde_json::from_value(serde_json::json!({
                "code": { "value": 999, "source": "plus" },
                "national": { "value": 5550100 },
                "extension": null,
                "carrier": null,
            }))
            .unwrap();
        assert_eq!(phonenumber_to_signal(&number).to_string(), "+9995550100");
    }
}
