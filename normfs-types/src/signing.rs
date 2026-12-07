#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u64)]
pub enum SigningKeyType {
    Ed25519 = 1,
    MlDsa65 = 2,
}

impl TryFrom<u64> for SigningKeyType {
    type Error = SigningKeyTypeError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Ed25519),
            2 => Ok(Self::MlDsa65),
            other => Err(SigningKeyTypeError(other)),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SigningKeyTypeError(pub u64);

impl std::fmt::Display for SigningKeyTypeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Unsupported signing key type: {}", self.0)
    }
}

impl std::error::Error for SigningKeyTypeError {}
