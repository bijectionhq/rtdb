//! Messages for the native database and deployment administration APIs.

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.v1.rs"));
}

pub mod admin {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.admin.v1.rs"));
    }
}

pub mod deployment;
pub mod grant_roots;

pub mod error;
pub mod tokens;
pub mod transact;
pub mod action;

pub mod flight;

pub mod capability_names;
