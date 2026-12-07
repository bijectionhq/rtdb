//! Closed system-column and period vocabulary beside the persisted row layout (Pass I §3.5, X13-w'').
//!
//! [`SystemColumn::class`] is the sole stored attribute of each variant; addressability, period
//! membership, DML admissibility, logical type, and canonical spelling all derive from the class
//! by exhaustive `match` with no wildcard arm.

use rtdb_value::logical::{LogicalType, ScalarType, TimeUnit};

/// Bitemporal period axis with its pseudo-column spelling and bound columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Period {
    Valid,
    System,
}

impl Period {
    pub const ALL: &'static [Self] = &[Self::Valid, Self::System];

    /// The period pseudo-column spelling (`_valid_time` or `_system_time`).
    pub const fn name(self) -> &'static str {
        match self {
            Self::Valid => "_valid_time",
            Self::System => "_system_time",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "_valid_time" => Some(Self::Valid),
            "_system_time" => Some(Self::System),
            _ => None,
        }
    }

    /// Returns `(from, to)` bound columns for this period.
    pub const fn bounds(self) -> (SystemColumn, SystemColumn) {
        match self {
            Self::Valid => (SystemColumn::ValidFrom, SystemColumn::ValidTo),
            Self::System => (SystemColumn::SystemFrom, SystemColumn::SystemTo),
        }
    }

    /// Alias of [`Period::bounds`].
    pub const fn columns(self) -> (SystemColumn, SystemColumn) {
        self.bounds()
    }
}

/// Lower (`From`) or upper (`To`) endpoint of a temporal or archive interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Bound {
    From,
    To,
}

/// Row-identity column kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IdentityKind {
    Id,
    Iid,
}

/// Protected row metadata column kind (cross-pass X13: custody columns leave RTDB, leaving only
/// [`ProtectedKind::WrittenBasis`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ProtectedKind {
    WrittenBasis,
}

/// Event-header / evidence column kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EventKind {
    RangeEventPosition,
}

/// The sole stored attribute of a [`SystemColumn`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SystemColumnClass {
    Identity(IdentityKind),
    Temporal { axis: Period, bound: Bound },
    Archive { bound: Bound },
    Protected(ProtectedKind),
    Event(EventKind),
}

/// Query-surface addressability derived from [`SystemColumnClass`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Addressability {
    /// Included in wildcard expansion (`SELECT *`) and addressable by name (`_id`).
    Wildcard,
    /// Excluded from wildcard expansion; addressable explicitly by name (`_iid`, `_valid_*`, `_system_*`).
    Named,
    /// Visible only inside archive-scoped history scans (`_rtdb_archive_tx_from`, `_rtdb_archive_tx_to`).
    ArchiveScope,
    /// Internal storage/evidence metadata; never bindable from SQL or XTQL.
    Internal,
}

/// DML admissibility derived from [`SystemColumnClass`].
/// No system column is a writable document column; keys and valid-time bounds arrive through typed op fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DmlAdmissibility {
    KeyField,
    ValidTimeBound,
    Forbidden,
}

/// Closed vocabulary of RTDB system columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SystemColumn {
    Id,
    Iid,
    ValidFrom,
    ValidTo,
    SystemFrom,
    SystemTo,
    ArchiveTxFrom,
    ArchiveTxTo,
    WrittenBasis,
    RangeEventPosition,
}

impl SystemColumn {
    pub const ALL: &'static [Self] = &[
        Self::Id,
        Self::Iid,
        Self::ValidFrom,
        Self::ValidTo,
        Self::SystemFrom,
        Self::SystemTo,
        Self::ArchiveTxFrom,
        Self::ArchiveTxTo,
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
        match self {
            Self::Id => SystemColumnClass::Identity(IdentityKind::Id),
            Self::Iid => SystemColumnClass::Identity(IdentityKind::Iid),
            Self::ValidFrom => SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::From },
            Self::ValidTo => SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::To },
            Self::SystemFrom => SystemColumnClass::Temporal { axis: Period::System, bound: Bound::From },
            Self::SystemTo => SystemColumnClass::Temporal { axis: Period::System, bound: Bound::To },
            Self::ArchiveTxFrom => SystemColumnClass::Archive { bound: Bound::From },
            Self::ArchiveTxTo => SystemColumnClass::Archive { bound: Bound::To },
            Self::WrittenBasis => SystemColumnClass::Protected(ProtectedKind::WrittenBasis),
            Self::RangeEventPosition => SystemColumnClass::Event(EventKind::RangeEventPosition),
        }
    }

    /// Canonical column spelling, derived from [`SystemColumn::class`].
    pub const fn name(self) -> &'static str {
        match self.class() {
            SystemColumnClass::Identity(IdentityKind::Id) => "_id",
            SystemColumnClass::Identity(IdentityKind::Iid) => "_iid",
            SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::From } => "_valid_from",
            SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::To } => "_valid_to",
            SystemColumnClass::Temporal { axis: Period::System, bound: Bound::From } => "_system_from",
            SystemColumnClass::Temporal { axis: Period::System, bound: Bound::To } => "_system_to",
            SystemColumnClass::Archive { bound: Bound::From } => "_rtdb_archive_tx_from",
            SystemColumnClass::Archive { bound: Bound::To } => "_rtdb_archive_tx_to",
            SystemColumnClass::Protected(ProtectedKind::WrittenBasis) => "_rtdb_written_basis",
            SystemColumnClass::Event(EventKind::RangeEventPosition) => "_rtdb_range_event_position",
        }
    }

    /// Resolves a canonical system column spelling.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "_id" => Some(Self::Id),
            "_iid" => Some(Self::Iid),
            "_valid_from" => Some(Self::ValidFrom),
            "_valid_to" => Some(Self::ValidTo),
            "_system_from" => Some(Self::SystemFrom),
            "_system_to" => Some(Self::SystemTo),
            "_rtdb_archive_tx_from" => Some(Self::ArchiveTxFrom),
            "_rtdb_archive_tx_to" => Some(Self::ArchiveTxTo),
            "_rtdb_written_basis" => Some(Self::WrittenBasis),
            "_rtdb_range_event_position" => Some(Self::RangeEventPosition),
            _ => None,
        }
    }

    /// Returns `true` if `name` is any system column or period pseudo-column spelling.
    pub fn is_reserved_name(name: &str) -> bool {
        Self::from_name(name).is_some() || Period::from_name(name).is_some()
    }

    /// Read-surface addressability derived exhaustively from [`SystemColumn::class`].
    pub const fn addressability(self) -> Addressability {
        match self.class() {
            SystemColumnClass::Identity(IdentityKind::Id) => Addressability::Wildcard,
            SystemColumnClass::Identity(IdentityKind::Iid)
            | SystemColumnClass::Temporal { .. } => Addressability::Named,
            SystemColumnClass::Archive { .. } => Addressability::ArchiveScope,
            SystemColumnClass::Protected(_) | SystemColumnClass::Event(_) => Addressability::Internal,
        }
    }

    /// Owning temporal period, derived exhaustively from [`SystemColumn::class`].
    pub const fn period(self) -> Option<Period> {
        match self.class() {
            SystemColumnClass::Temporal { axis, .. } => Some(axis),
            SystemColumnClass::Identity(_)
            | SystemColumnClass::Archive { .. }
            | SystemColumnClass::Protected(_)
            | SystemColumnClass::Event(_) => None,
        }
    }

    /// DML admissibility derived exhaustively from [`SystemColumn::class`].
    pub const fn dml_admissibility(self) -> DmlAdmissibility {
        match self.class() {
            SystemColumnClass::Identity(IdentityKind::Id) => DmlAdmissibility::KeyField,
            SystemColumnClass::Temporal { axis: Period::Valid, .. } => DmlAdmissibility::ValidTimeBound,
            SystemColumnClass::Identity(IdentityKind::Iid)
            | SystemColumnClass::Temporal { axis: Period::System, .. }
            | SystemColumnClass::Archive { .. }
            | SystemColumnClass::Protected(_)
            | SystemColumnClass::Event(_) => DmlAdmissibility::Forbidden,
        }
    }

    /// Fixed logical type of this system column, or `None` for `_id` (whose type is per-table).
    pub fn logical_type(self) -> Option<LogicalType> {
        let utc_micros = || {
            LogicalType::Scalar(ScalarType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: Some("UTC".into()),
            })
        };
        match self.class() {
            SystemColumnClass::Identity(IdentityKind::Id) => None,
            SystemColumnClass::Identity(IdentityKind::Iid) => {
                Some(LogicalType::Scalar(ScalarType::FixedSizeBinary(16)))
            }
            SystemColumnClass::Temporal { bound: Bound::From, .. } => Some(utc_micros()),
            SystemColumnClass::Temporal { bound: Bound::To, .. } => Some(utc_micros().maybe()),
            SystemColumnClass::Archive { bound: Bound::From } => {
                Some(LogicalType::Scalar(ScalarType::I64))
            }
            SystemColumnClass::Archive { bound: Bound::To } => {
                Some(LogicalType::Scalar(ScalarType::I64).maybe())
            }
            SystemColumnClass::Protected(ProtectedKind::WrittenBasis) => {
                Some(LogicalType::Scalar(ScalarType::Binary))
            }
            SystemColumnClass::Event(EventKind::RangeEventPosition) => {
                Some(LogicalType::Scalar(ScalarType::Binary).maybe())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_system_column_round_trips_and_derives_addressability_from_class() {
        for &col in SystemColumn::ALL {
            assert_eq!(SystemColumn::from_name(col.name()), Some(col));
            assert!(SystemColumn::is_reserved_name(col.name()));
        }
        assert_eq!(SystemColumn::Id.addressability(), Addressability::Wildcard);
        for &col in SystemColumn::NAMED {
            assert_eq!(col.addressability(), Addressability::Named);
        }
        assert_eq!(SystemColumn::ArchiveTxFrom.addressability(), Addressability::ArchiveScope);
        assert_eq!(SystemColumn::ArchiveTxTo.addressability(), Addressability::ArchiveScope);
        assert_eq!(SystemColumn::WrittenBasis.addressability(), Addressability::Internal);
        assert_eq!(SystemColumn::RangeEventPosition.addressability(), Addressability::Internal);
    }

    #[test]
    fn periods_round_trip_and_map_to_bound_columns() {
        for &period in Period::ALL {
            assert_eq!(Period::from_name(period.name()), Some(period));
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
