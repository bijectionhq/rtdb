//! Closed system-column and period vocabulary beside the persisted row layout (Pass I §3.5, X13-w'').
//!
//! [`SystemColumn::class`] is the sole stored attribute of each variant; addressability, period
//! membership, DML admissibility, logical type, and canonical spelling all derive from the class
//! by exhaustive `match` with no wildcard arm.

#[path = "system_column_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod system_column_step;
use system_column_step as step;

use rtdb_storage_encoding::logical::LogicalType;

pub use system_column_step::{
    Addressability, Bound, DmlAdmissibility, EventKind, IdentityKind, Period, ProtectedKind, SystemColumn, SystemColumnClass,
};

impl Period {
    pub const ALL: &'static [Self] = &[Self::Valid, Self::System];

    /// The period pseudo-column spelling (`_valid_time` or `_system_time`).
    pub const fn name(self) -> &'static str {
        step::period_name(self)
    }

    pub fn from_name(name: &str) -> Option<Self> {
        step::period_named(Self::ALL, name)
    }

    /// Returns `(from, to)` bound columns for this period.
    pub const fn bounds(self) -> (SystemColumn, SystemColumn) {
        step::bounds(self)
    }

    /// Alias of [`Period::bounds`].
    pub const fn columns(self) -> (SystemColumn, SystemColumn) {
        self.bounds()
    }
}

impl SystemColumn {
    pub const ALL: &'static [Self] = &[
        Self::Id,
        Self::Iid,
        Self::ValidFrom,
        Self::ValidTo,
        Self::SystemFrom,
        Self::SystemTo,
        Self::WrittenBasis,
        Self::RangeEventPosition,
    ];

    /// Columns addressable explicitly by name (`Addressability::Named`).
    pub const NAMED: &'static [Self] = &[
        Self::Iid,
        Self::ValidFrom,
        Self::ValidTo,
        Self::SystemFrom,
        Self::SystemTo,
    ];

    /// The sole stored attribute of each system column.
    pub const fn class(self) -> SystemColumnClass {
        step::class(self)
    }

    /// Canonical column spelling, derived from [`SystemColumn::class`].
    pub const fn name(self) -> &'static str {
        step::column_name(self)
    }

    /// Resolves a canonical system column spelling.
    pub fn from_name(name: &str) -> Option<Self> {
        step::column_named(Self::ALL, name)
    }

    /// Returns `true` if `name` is any system column or period pseudo-column spelling.
    pub fn is_reserved_name(name: &str) -> bool {
        step::reserved(Self::ALL, Period::ALL, name)
    }

    /// Read-surface addressability derived exhaustively from [`SystemColumn::class`].
    pub const fn addressability(self) -> Addressability {
        step::addressability(self.class())
    }

    /// Event metadata cannot bound a resolved cell that clipping or a newer event can change.
    pub const fn requires_resolution(self) -> bool {
        step::requires_resolution(self)
    }

    /// Owning temporal period, derived exhaustively from [`SystemColumn::class`].
    pub const fn period(self) -> Option<Period> {
        step::period(self.class())
    }

    /// DML admissibility derived exhaustively from [`SystemColumn::class`].
    pub const fn dml_admissibility(self) -> DmlAdmissibility {
        step::dml_admissibility(self.class())
    }

    /// Fixed logical type of this system column, or `None` for `_id` (whose type is per-table).
    pub fn logical_type(self) -> Option<LogicalType> {
        let ty = LogicalType::Scalar(step::fixed_scalar(self)?);
        Some(step::with_nullability(self, ty, LogicalType::maybe))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::logical::{ScalarType, TimeUnit};

    #[test]
    fn every_system_column_round_trips_and_derives_addressability_from_class() {
        assert_eq!(
            SystemColumn::ALL.iter().map(|column| column.name()).collect::<Vec<_>>(),
            ["_id", "_iid", "_valid_from", "_valid_to", "_system_from", "_system_to", "_rtdb_written_basis", "_rtdb_range_event_position"],
        );
        for &col in SystemColumn::ALL {
            assert_eq!(SystemColumn::from_name(col.name()), Some(col));
            assert_eq!(Period::from_name(col.name()), None);
            assert!(SystemColumn::is_reserved_name(col.name()));
        }
        assert_eq!(SystemColumn::Id.addressability(), Addressability::Wildcard);
        for &col in SystemColumn::NAMED {
            assert_eq!(col.addressability(), Addressability::Named);
        }
        assert_eq!(SystemColumn::from_name("_rtdb_archive_tx_from"), None);
        assert_eq!(SystemColumn::from_name("_rtdb_archive_tx_to"), None);
        for name in ["", "_ID", "_valid", "_system_time ", "_rtdb_archive_tx_from"] {
            assert!(!SystemColumn::is_reserved_name(name));
        }
        assert_eq!(SystemColumn::WrittenBasis.addressability(), Addressability::Internal);
        assert_eq!(SystemColumn::RangeEventPosition.addressability(), Addressability::Internal);
    }

    #[test]
    fn periods_round_trip_and_map_to_bound_columns() {
        assert_eq!(Period::Valid.name(), "_valid_time");
        assert_eq!(Period::System.name(), "_system_time");
        for &period in Period::ALL {
            assert_eq!(Period::from_name(period.name()), Some(period));
            assert_eq!(SystemColumn::from_name(period.name()), None);
            assert!(SystemColumn::is_reserved_name(period.name()));
            let (from, to) = period.columns();
            assert_eq!(from.period(), Some(period));
            assert_eq!(to.period(), Some(period));
        }
        assert_eq!(Period::Valid.bounds(), (SystemColumn::ValidFrom, SystemColumn::ValidTo));
        assert_eq!(Period::System.bounds(), (SystemColumn::SystemFrom, SystemColumn::SystemTo));
    }

    #[test]
    fn dml_admissibility_and_logical_types_cover_every_variant() {
        assert_eq!(SystemColumn::Id.dml_admissibility(), DmlAdmissibility::KeyField);
        assert_eq!(SystemColumn::Id.logical_type(), None);
        assert_eq!(SystemColumn::Iid.logical_type(), Some(LogicalType::Scalar(ScalarType::FixedSizeBinary(16))));
        for &period in Period::ALL {
            let (from, to) = period.bounds();
            let timestamp = LogicalType::Scalar(ScalarType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: Some("UTC".into()),
            });
            assert_eq!(from.logical_type(), Some(timestamp.clone()));
            assert_eq!(to.logical_type(), Some(LogicalType::Maybe(Box::new(timestamp))));
        }
        assert_eq!(
            SystemColumn::RangeEventPosition.logical_type(),
            Some(LogicalType::Maybe(Box::new(LogicalType::Scalar(ScalarType::Binary)))),
        );
        assert_eq!(SystemColumn::ValidFrom.dml_admissibility(), DmlAdmissibility::ValidTimeBound);
        assert_eq!(SystemColumn::ValidTo.dml_admissibility(), DmlAdmissibility::ValidTimeBound);
        assert_eq!(SystemColumn::SystemFrom.dml_admissibility(), DmlAdmissibility::Forbidden);
        assert_eq!(SystemColumn::WrittenBasis.dml_admissibility(), DmlAdmissibility::Forbidden);
        assert_eq!(SystemColumn::RangeEventPosition.dml_admissibility(), DmlAdmissibility::Forbidden);
        assert_eq!(
            SystemColumn::WrittenBasis.logical_type(),
            Some(LogicalType::Scalar(ScalarType::Binary))
        );
    }
}
