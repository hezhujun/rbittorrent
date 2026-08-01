use std::net::IpAddr;

use sha1::{Digest, Sha1};

pub const TOKEN_SECRET_ROTATION_SECONDS: u64 = 5 * 60;

pub type Token = [u8; 20];

#[derive(Debug, Clone)]
pub struct TokenManager {
    current_secret: [u8; 20],
    previous_secret: Option<[u8; 20]>,
    generation: u64,
}

impl TokenManager {
    pub fn new(now_seconds: u64) -> Self {
        Self::from_secret(rand::random(), now_seconds)
    }

    pub fn from_secret(secret: [u8; 20], now_seconds: u64) -> Self {
        Self {
            current_secret: secret,
            previous_secret: None,
            generation: now_seconds / TOKEN_SECRET_ROTATION_SECONDS,
        }
    }

    pub fn issue(&mut self, address: IpAddr, now_seconds: u64) -> Token {
        self.rotate_if_needed(now_seconds);
        token_for(address, self.current_secret)
    }

    pub fn validate(&mut self, address: IpAddr, token: &[u8], now_seconds: u64) -> bool {
        self.rotate_if_needed(now_seconds);
        token == token_for(address, self.current_secret)
            || self
                .previous_secret
                .is_some_and(|secret| token == token_for(address, secret))
    }

    fn rotate_if_needed(&mut self, now_seconds: u64) {
        let generation = now_seconds / TOKEN_SECRET_ROTATION_SECONDS;
        if generation <= self.generation {
            return;
        }
        self.previous_secret = (generation == self.generation + 1).then_some(self.current_secret);
        self.current_secret = rand::random();
        self.generation = generation;
    }
}

fn token_for(address: IpAddr, secret: [u8; 20]) -> Token {
    let mut hasher = Sha1::new();
    match address {
        IpAddr::V4(address) => hasher.update(address.octets()),
        IpAddr::V6(address) => hasher.update(address.octets()),
    }
    hasher.update(secret);
    hasher.finalize().into()
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    use super::*;

    const FIRST_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
    const SECOND_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2));

    #[test]
    fn token_is_valid_only_for_the_ip_that_requested_it() {
        let mut manager = TokenManager::from_secret([7; 20], 0);
        let token = manager.issue(FIRST_IP, 0);

        assert!(manager.validate(FIRST_IP, &token, 0));
        assert!(!manager.validate(SECOND_IP, &token, 0));
        assert!(!manager.validate(FIRST_IP, &[0; 19], 0));
    }

    #[test]
    fn ipv6_token_uses_the_complete_source_address() {
        let first = IpAddr::V6("2001:db8::1".parse::<Ipv6Addr>().unwrap());
        let second = IpAddr::V6("2001:db8::2".parse::<Ipv6Addr>().unwrap());
        let mut manager = TokenManager::from_secret([7; 20], 0);

        let token = manager.issue(first, 0);

        assert!(manager.validate(first, &token, 0));
        assert!(!manager.validate(second, &token, 0));
        assert!(!manager.validate(FIRST_IP, &token, 0));
    }

    #[test]
    fn token_survives_one_secret_rotation_but_not_two() {
        let mut manager = TokenManager::from_secret([7; 20], 0);
        let token = manager.issue(FIRST_IP, 0);

        assert!(manager.validate(FIRST_IP, &token, TOKEN_SECRET_ROTATION_SECONDS));
        assert!(!manager.validate(FIRST_IP, &token, TOKEN_SECRET_ROTATION_SECONDS * 2));
    }

    #[test]
    fn token_issued_after_rotation_survives_the_following_rotation() {
        let mut manager = TokenManager::from_secret([7; 20], 0);
        let token = manager.issue(FIRST_IP, TOKEN_SECRET_ROTATION_SECONDS);

        assert!(manager.validate(FIRST_IP, &token, TOKEN_SECRET_ROTATION_SECONDS * 2));
    }

    #[test]
    fn skipping_multiple_generations_does_not_keep_stale_secret() {
        let mut manager = TokenManager::from_secret([7; 20], 0);
        let token = manager.issue(FIRST_IP, 0);

        assert!(!manager.validate(FIRST_IP, &token, TOKEN_SECRET_ROTATION_SECONDS * 3));
    }
}
