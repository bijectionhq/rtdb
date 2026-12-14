#![recursion_limit = "256"]
#![forbid(unsafe_code)]

//! Server bindings for the RTDB adapter's data, cell and admin services.

pub mod admin;
pub mod cell;
pub mod data;
mod dispatch;
pub mod ingress;
pub mod protocol;
pub mod verbs;

#[cfg(test)]
mod status_tests;
#[cfg(test)]
mod cell_verb_tests;
