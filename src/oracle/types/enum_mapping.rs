//! `EnumMapping` for Oracle, used by `#[derive(diesel::types::Enum)]` on enums stored as
//! `SmallInt` or `Integer`
use std::fmt::Display;

use super::super::backend::Oracle;
use crate::oracle::connection::bind_collector::BindValue;
use diesel::backend::Backend;
use diesel::deserialize::FromSql;
use diesel::internal::derives::enum_::{EnumMapping, EnumVariant};
use diesel::internal::derives::multiconnection::IntMapping;
use diesel::types::StringMapping;

pub trait EnumIntegerMapping: TryFrom<i128, Error: Display> + Into<i128> + 'static {
    type SqlType;
}

impl EnumIntegerMapping for i16 {
    type SqlType = diesel::sql_types::SmallInt;
}

impl EnumIntegerMapping for i32 {
    type SqlType = diesel::sql_types::Integer;
}

impl EnumIntegerMapping for i64 {
    type SqlType = diesel::sql_types::BigInt;
}

impl<T> EnumMapping<Oracle> for IntMapping<T, T::SqlType>
where
    T: EnumIntegerMapping,
    T: FromSql<T::SqlType, Oracle> + oracle::sql_type::ToSql,
{
    fn map_to_database_value<'b>(
        output: &mut diesel::serialize::Output<'b, '_, Oracle>,
        variant: &'static EnumVariant,
    ) -> diesel::serialize::Result {
        let v: T = variant.discriminant.try_into().map_err(|e| {
            format!(
                "Failed to convert discriminant to {}: {e}",
                core::any::type_name::<T>()
            )
        })?;
        output.set_value(BindValue::Owned(Box::new(v)));
        Ok(diesel::serialize::IsNull::No)
    }

    fn map_from_database_value(
        raw: <Oracle as Backend>::RawValue<'_>,
        type_name: &'static str,
        variants: &'static [EnumVariant],
    ) -> diesel::deserialize::Result<usize> {
        let i = <T as FromSql<T::SqlType, Oracle>>::from_sql(raw)?;
        IntMapping::<T, T::SqlType>::from_discriminant(type_name, variants, i)
    }
}

impl EnumMapping<Oracle> for StringMapping {
    fn map_to_database_value<'b>(
        output: &mut diesel::serialize::Output<'b, '_, Oracle>,
        variant: &'static EnumVariant,
    ) -> diesel::serialize::Result {
        <&str as diesel::serialize::ToSql<diesel::sql_types::Text, Oracle>>::to_sql(
            &variant.sql_name,
            output,
        )
    }

    fn map_from_database_value(
        raw: <Oracle as Backend>::RawValue<'_>,
        type_name: &'static str,
        variants: &'static [EnumVariant],
    ) -> diesel::deserialize::Result<usize> {
        let s =
            <String as diesel::deserialize::FromSql<diesel::sql_types::Text, Oracle>>::from_sql(
                raw,
            )?;
        Self::from_variant_name(type_name, variants, &s)
    }
}
