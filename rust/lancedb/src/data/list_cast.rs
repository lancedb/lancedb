// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BooleanArray, FixedSizeListArray, GenericListArray, GenericListViewArray,
    MapArray, OffsetSizeTrait, StructArray,
};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, NullBuffer, OffsetBuffer};
use arrow_cast::CastOptions;
use arrow_schema::{ArrowError, DataType, Fields};
use arrow_select::nullif::nullif;
use lance_arrow::list::ListArrayExt;

/// Prepare arrays for Arrow 59's List/LargeList to FixedSizeList cast. It reads
/// from child index zero even when the input's first offset is nonzero.
/// Remove this workaround when the Arrow pin includes arrow-rs #11065, but keep
/// limiting lists and maps to the values a slice can see: other casts convert all
/// values, and one outside the slice may not fit the target type.
#[derive(Debug, Hash, PartialEq, Eq)]
pub enum AlignListCast {
    /// A list cast to a fixed size list of the given size.
    ToFixedSizeList(i32, Option<Box<Self>>),
    List(Option<Box<Self>>),
    ListView(Box<Self>),
    FixedSizeList(Box<Self>),
    Struct(Vec<(usize, Self)>),
    Map(Vec<(usize, Self)>),
    Dictionary(Box<Self>),
}

impl AlignListCast {
    pub(crate) fn new(from: &DataType, to: &DataType) -> Option<Self> {
        Self::new_with_mapping(from, to, false)
    }

    /// Plan alignment for DataFusion's nested cast, which matches struct
    /// children by name and fills missing destination children with nulls.
    pub(crate) fn new_for_datafusion(from: &DataType, to: &DataType) -> Option<Self> {
        Self::new_with_mapping(from, to, true)
    }

    fn new_with_mapping(from: &DataType, to: &DataType, datafusion_cast: bool) -> Option<Self> {
        use DataType::*;

        if from == to {
            return None;
        }
        let same_type_kind = std::mem::discriminant(from) == std::mem::discriminant(to);

        match (from, to) {
            (Dictionary(_, from), Dictionary(_, to)) => Some(Self::Dictionary(Box::new(
                Self::new_with_mapping(from, to, datafusion_cast)?,
            ))),
            (Dictionary(_, values), to) => Some(Self::Dictionary(Box::new(
                Self::new_with_mapping(values, to, false)?,
            ))),
            (List(from) | LargeList(from), FixedSizeList(to, size)) => Some(Self::ToFixedSizeList(
                *size,
                Self::new_with_mapping(from.data_type(), to.data_type(), false).map(Box::new),
            )),
            (
                List(from) | LargeList(from),
                List(to) | LargeList(to) | ListView(to) | LargeListView(to),
            ) => Some(Self::List(
                Self::new_with_mapping(
                    from.data_type(),
                    to.data_type(),
                    datafusion_cast && same_type_kind,
                )
                .map(Box::new),
            )),
            (
                FixedSizeList(from, _),
                List(to) | LargeList(to) | ListView(to) | LargeListView(to),
            ) => Some(Self::FixedSizeList(Box::new(Self::new_with_mapping(
                from.data_type(),
                to.data_type(),
                false,
            )?))),
            (FixedSizeList(from, from_size), FixedSizeList(to, to_size)) => {
                if from_size != to_size {
                    return None;
                }
                Some(Self::FixedSizeList(Box::new(Self::new_with_mapping(
                    from.data_type(),
                    to.data_type(),
                    datafusion_cast,
                )?)))
            }
            (FixedSizeList(from, 1), to) => Some(Self::FixedSizeList(Box::new(
                Self::new_with_mapping(from.data_type(), to, false)?,
            ))),
            (ListView(from) | LargeListView(from), ListView(to) | LargeListView(to)) => {
                Some(Self::ListView(Box::new(Self::new_with_mapping(
                    from.data_type(),
                    to.data_type(),
                    datafusion_cast && same_type_kind,
                )?)))
            }
            // When casting a list view to List/LargeList/FixedSizeList, Arrow
            // already materializes the selected child entries before casting them.
            (List(_) | LargeList(_) | ListView(_) | LargeListView(_), _) => None,
            (
                from,
                List(to) | LargeList(to) | ListView(to) | LargeListView(to) | FixedSizeList(to, 1),
            ) => Self::new_with_mapping(from, to.data_type(), false),
            (Struct(from), Struct(to)) => {
                let children = if datafusion_cast {
                    // DataFusion iterates destination fields, matches source children
                    // by name, and fills missing destination children with nulls.
                    to.iter()
                        .filter_map(|field| {
                            let (index, source) = from.find(field.name())?;
                            Some((
                                index,
                                Self::new_with_mapping(
                                    source.data_type(),
                                    field.data_type(),
                                    true,
                                )?,
                            ))
                        })
                        .collect()
                } else {
                    // Arrow matches by name only if every destination child exists,
                    // then falls back to positions.
                    let same_order = from.len() == to.len()
                        && from.iter().zip(to).all(|(a, b)| a.name() == b.name());
                    let by_name = if same_order {
                        None
                    } else {
                        to.iter()
                            .map(|field| from.find(field.name()).map(|(i, _)| i))
                            .collect::<Option<Vec<_>>>()
                    };
                    match by_name {
                        Some(indices) => indices
                            .into_iter()
                            .zip(to)
                            .filter_map(|(index, field)| {
                                Some((
                                    index,
                                    Self::new_with_mapping(
                                        from[index].data_type(),
                                        field.data_type(),
                                        false,
                                    )?,
                                ))
                            })
                            .collect(),
                        None => Self::positional_children(from, to),
                    }
                };
                (!children.is_empty()).then_some(Self::Struct(children))
            }
            (Map(from, from_sorted), Map(to, to_sorted)) if from_sorted == to_sorted => {
                let (Struct(from), Struct(to)) = (from.data_type(), to.data_type()) else {
                    return None;
                };
                Some(Self::Map(Self::positional_children(from, to)))
            }
            _ => None,
        }
    }

    fn positional_children(from: &Fields, to: &Fields) -> Vec<(usize, Self)> {
        from.iter()
            .zip(to)
            .enumerate()
            .filter_map(|(i, (from, to))| Some((i, Self::new(from.data_type(), to.data_type())?)))
            .collect()
    }

    pub(crate) fn prepare(&self, array: ArrayRef) -> Result<ArrayRef, ArrowError> {
        self.prepare_values(array, None)
    }

    /// `parents` holds the validity of the structs around `array`.
    fn prepare_values(
        &self,
        array: ArrayRef,
        parents: Option<&NullBuffer>,
    ) -> Result<ArrayRef, ArrowError> {
        match self {
            Self::ToFixedSizeList(size, child) => {
                let array = Self::null_hidden_lists(array, parents, *size)?;
                Self::prepare_any_list(array, child.as_deref())
            }
            Self::List(child) => Self::prepare_any_list(array, child.as_deref()),
            Self::ListView(child) => match array.data_type() {
                DataType::ListView(_) => Self::prepare_list_view::<i32>(array, child),
                DataType::LargeListView(_) => Self::prepare_list_view::<i64>(array, child),
                _ => unreachable!("list view cast was planned against the input type"),
            },
            Self::FixedSizeList(child) => {
                let list = array.as_fixed_size_list();
                let values = child.prepare(list.values().clone())?;
                if Arc::ptr_eq(&values, list.values()) {
                    return Ok(array);
                }
                let (field, size, _, nulls) = list.clone().into_parts();
                Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                    field,
                    size,
                    values,
                    nulls,
                    list.len(),
                )?))
            }
            Self::Struct(children) => {
                let Some(prepared) = Self::prepare_struct(array.as_struct(), children, parents)?
                else {
                    return Ok(array);
                };
                Ok(Arc::new(prepared))
            }
            Self::Map(children) => {
                let map = array.as_map();
                // As for lists, limit the cast to the entries this slice can see.
                let first = map.offsets()[0].as_usize();
                let visible = map.offsets().last().unwrap().as_usize() - first;
                let trim = visible != map.entries().len();
                let entries = if trim {
                    map.entries().slice(first, visible)
                } else {
                    map.entries().clone()
                };
                let entries = match Self::prepare_struct(&entries, children, None)? {
                    Some(prepared) => prepared,
                    None if trim => entries,
                    None => return Ok(array),
                };
                let (field, offsets, _, nulls, sorted) = map.clone().into_parts();
                let offsets = if trim {
                    OffsetBuffer::from_lengths(offsets.lengths())
                } else {
                    offsets
                };
                Ok(Arc::new(MapArray::try_new(
                    field, offsets, entries, nulls, sorted,
                )?))
            }
            Self::Dictionary(child) => {
                let dictionary = array.as_any_dictionary();
                let values = child.prepare(dictionary.values().clone())?;
                if Arc::ptr_eq(&values, dictionary.values()) {
                    return Ok(array);
                }
                Ok(dictionary.with_values(values))
            }
        }
    }

    /// Null the lists under a null struct that don't have the target size.
    ///
    /// PyArrow writes an empty list there, and the cast would fail on it although
    /// the null struct hides it anyway.
    fn null_hidden_lists(
        array: ArrayRef,
        parents: Option<&NullBuffer>,
        size: i32,
    ) -> Result<ArrayRef, ArrowError> {
        let Some(parents) = parents else {
            return Ok(array);
        };
        let has_size = |row| match array.data_type() {
            DataType::LargeList(_) => array.as_list::<i64>().value_length(row) == size as i64,
            _ => array.as_list::<i32>().value_length(row) == size,
        };
        let hidden =
            BooleanBuffer::collect_bool(array.len(), |row| parents.is_null(row) && !has_size(row));
        if hidden.count_set_bits() == 0 {
            return Ok(array);
        }
        nullif(&array, &BooleanArray::new(hidden, None))
    }

    fn prepare_any_list(array: ArrayRef, child: Option<&Self>) -> Result<ArrayRef, ArrowError> {
        match array.data_type() {
            DataType::List(_) => Self::prepare_list::<i32>(array, child),
            DataType::LargeList(_) => Self::prepare_list::<i64>(array, child),
            _ => unreachable!("list cast was planned against the input type"),
        }
    }

    fn prepare_list<O: OffsetSizeTrait>(
        array: ArrayRef,
        child: Option<&Self>,
    ) -> Result<ArrayRef, ArrowError> {
        let list = array.as_list::<O>();
        let offsets = list.offsets();
        // An Arrow cast can read the entire child, including a hidden suffix even if
        // the first offset is zero. Limit it to the list's visible window.
        let trim =
            offsets[0].as_usize() != 0 || offsets.last().unwrap().as_usize() != list.values().len();
        let values = if trim {
            list.trimmed_values()
        } else {
            list.values().clone()
        };
        let values = match child {
            Some(child) => child.prepare(values)?,
            None => values,
        };
        if !trim && Arc::ptr_eq(&values, list.values()) {
            return Ok(array);
        }
        let (field, _, _, nulls) = list.clone().into_parts();
        Ok(Arc::new(GenericListArray::<O>::try_new(
            field,
            list.trimmed_offsets(),
            values,
            nulls,
        )?))
    }

    fn prepare_list_view<O: OffsetSizeTrait>(
        array: ArrayRef,
        child: &Self,
    ) -> Result<ArrayRef, ArrowError> {
        let list_view = array.as_list_view::<O>();
        let values = child.prepare(list_view.values().clone())?;
        if Arc::ptr_eq(&values, list_view.values()) {
            return Ok(array);
        }
        let (field, offsets, sizes, _, nulls) = list_view.clone().into_parts();
        Ok(Arc::new(GenericListViewArray::<O>::try_new(
            field, offsets, sizes, values, nulls,
        )?))
    }

    fn prepare_struct(
        array: &StructArray,
        children: &[(usize, Self)],
        parents: Option<&NullBuffer>,
    ) -> Result<Option<StructArray>, ArrowError> {
        let nulls = NullBuffer::union(parents, array.nulls()).filter(|n| n.null_count() > 0);
        let mut columns: Option<Vec<ArrayRef>> = None;
        for (index, child) in children {
            let original = columns
                .as_ref()
                .map_or_else(|| array.column(*index), |columns| &columns[*index]);
            let prepared = child.prepare_values(original.clone(), nulls.as_ref())?;
            if !Arc::ptr_eq(&prepared, original) {
                columns.get_or_insert_with(|| array.columns().to_vec())[*index] = prepared;
            }
        }
        columns
            .map(|columns| {
                StructArray::try_new_with_length(
                    array.fields().clone(),
                    columns,
                    array.nulls().cloned(),
                    array.len(),
                )
            })
            .transpose()
    }
}

/// Run the existing Arrow cast with its default (safe) options.
pub fn cast_with_aligned_lists(array: &ArrayRef, to: &DataType) -> Result<ArrayRef, ArrowError> {
    cast_with_options(array, to, &CastOptions::default())
}

/// Like [`cast_with_aligned_lists`], but a value that doesn't fit is an error
/// instead of a null.
pub fn strict_cast_with_aligned_lists(
    array: &ArrayRef,
    to: &DataType,
) -> Result<ArrayRef, ArrowError> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(array, to, &options)
}

fn cast_with_options(
    array: &ArrayRef,
    to: &DataType,
    options: &CastOptions,
) -> Result<ArrayRef, ArrowError> {
    let Some(alignment) = AlignListCast::new(array.data_type(), to) else {
        return arrow_cast::cast_with_options(array.as_ref(), to, options);
    };
    let prepared = alignment.prepare(array.clone())?;
    arrow_cast::cast_with_options(prepared.as_ref(), to, options)
}

#[cfg(test)]
mod tests {
    use arrow_array::types::{Float32Type, Int8Type, Int64Type};
    use arrow_array::{DictionaryArray, Int8Array, LargeListArray, ListArray, StringArray};
    use arrow_schema::Field;

    use super::*;

    fn sliced_vectors() -> ArrayRef {
        Arc::new(
            LargeListArray::from_iter_primitive::<Float32Type, _, _>([
                Some([Some(1.0), Some(2.0)]),
                Some([Some(3.0), Some(4.0)]),
                Some([Some(5.0), Some(6.0)]),
            ])
            .slice(1, 2),
        )
    }

    fn fixed_vector_type() -> DataType {
        DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Float32, true)), 2)
    }

    #[test]
    fn cast_sliced_dictionary_values() {
        let array: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(
            Int8Array::from(vec![1, 0]),
            sliced_vectors(),
        ));
        let result = cast_with_aligned_lists(&array, &fixed_vector_type()).unwrap();
        let values = result
            .as_fixed_size_list()
            .values()
            .as_primitive::<Float32Type>();
        assert_eq!(values.values().as_ref(), &[5.0, 6.0, 3.0, 4.0]);
    }

    #[test]
    fn cast_list_values_under_null_structs() {
        let vectors = LargeListArray::from_iter_primitive::<Float32Type, _, _>([
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![]),
            Some(vec![Some(3.0), Some(4.0)]),
        ]);
        let inner: Fields = vec![Field::new("v", vectors.data_type().clone(), true)].into();
        let structs = |valid: [bool; 3], outer_valid: [bool; 3]| -> ArrayRef {
            let inner_array = StructArray::new(
                inner.clone(),
                vec![Arc::new(vectors.clone())],
                Some(valid.to_vec().into()),
            );
            let outer: Fields = vec![Field::new("s", inner_array.data_type().clone(), true)].into();
            let values = StructArray::new(
                outer,
                vec![Arc::new(inner_array)],
                Some(outer_valid.to_vec().into()),
            );
            let item = Arc::new(Field::new_list_field(values.data_type().clone(), true));
            Arc::new(ListArray::new(
                item,
                OffsetBuffer::from_lengths([1, 2]),
                Arc::new(values),
                None,
            ))
        };
        let inner_target =
            DataType::Struct(vec![Field::new("v", fixed_vector_type(), true)].into());
        let target = DataType::List(Arc::new(Field::new_list_field(
            DataType::Struct(vec![Field::new("s", inner_target, true)].into()),
            true,
        )));

        // Writes don't turn values that can't be cast into nulls.
        let cast = |array: ArrayRef| strict_cast_with_aligned_lists(&array, &target);

        // The empty list is hidden by its own struct or by the one around that. A
        // hidden list of the right length needs no change.
        for (valid, outer_valid) in [
            ([true, false, false], [true; 3]),
            ([true; 3], [true, false, false]),
        ] {
            let result = cast(structs(valid, outer_valid)).unwrap();
            assert_eq!(result.data_type(), &target);
            let outer = result.as_list::<i32>().values().as_struct();
            let inner = outer.column(0).as_struct();
            assert!(outer.is_null(1) || inner.is_null(1));
            let vectors = inner.column(0).as_fixed_size_list();
            assert!(vectors.is_valid(0) && vectors.is_null(1) && vectors.is_valid(2));
            let first = vectors.value(0);
            assert_eq!(
                first.as_primitive::<Float32Type>().values().as_ref(),
                &[1.0, 2.0]
            );
        }

        // Without a null struct, the length is still an error.
        assert!(cast(structs([true; 3], [true; 3])).is_err());
    }

    #[test]
    fn cast_sliced_map_values_by_position() {
        let vectors = sliced_vectors();
        let key = Field::new("key", DataType::Utf8, false);
        let fields: Fields = vec![
            key.clone(),
            Field::new("value", vectors.data_type().clone(), true),
        ]
        .into();
        let entries_field = Arc::new(Field::new(
            "entries",
            DataType::Struct(fields.clone()),
            false,
        ));
        let entries = StructArray::new(
            fields,
            vec![Arc::new(StringArray::from(vec!["a", "b"])), vectors],
            None,
        );
        let array: ArrayRef = Arc::new(MapArray::new(
            entries_field,
            OffsetBuffer::new(vec![0, 2].into()),
            entries,
            None,
            false,
        ));
        let target = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        key.with_name("label"),
                        Field::new("embedding", fixed_vector_type(), true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );

        let result = cast_with_aligned_lists(&array, &target).unwrap();
        let map = result.as_map();
        assert_eq!(map.data_type(), &target);
        assert_eq!(map.value_offsets(), &[0, 2]);
        assert_eq!(map.keys().as_string::<i32>().value(1), "b");
        let values = map
            .values()
            .as_fixed_size_list()
            .values()
            .as_primitive::<Float32Type>();
        assert_eq!(values.values().as_ref(), &[3.0, 4.0, 5.0, 6.0]);
    }

    #[test]
    fn cast_sliced_map_ignores_hidden_entries() {
        use arrow_array::ListArray;
        use arrow_buffer::NullBuffer;

        // The first and last entries have the wrong vector length.
        let vectors: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>([
            Some(vec![Some(0.0)]),
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(3.0), Some(4.0)]),
            Some(vec![Some(9.0)]),
        ]));
        let key = Field::new("key", DataType::Utf8, false);
        let map_type = |value: DataType| {
            let fields: Fields = vec![key.clone(), Field::new("value", value, true)].into();
            Arc::new(Field::new("entries", DataType::Struct(fields), false))
        };
        let entries_field = map_type(vectors.data_type().clone());
        let DataType::Struct(fields) = entries_field.data_type() else {
            unreachable!()
        };
        let entries = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
                vectors,
            ],
            None,
        );
        let map = MapArray::new(
            entries_field.clone(),
            OffsetBuffer::new(vec![0, 1, 2, 2, 3, 4].into()),
            entries,
            Some(NullBuffer::from(vec![true, true, false, true, true])),
            false,
        );
        let target = DataType::Map(map_type(fixed_vector_type()), false);
        // Table writes use the strict cast. The safe one turns a vector of the
        // wrong length into a null and would hide the problem.
        let cast = |array: &ArrayRef| {
            let prepared = AlignListCast::new(array.data_type(), &target)
                .unwrap()
                .prepare(array.clone())?;
            let strict = arrow_cast::CastOptions {
                safe: false,
                ..Default::default()
            };
            arrow_cast::cast_with_options(&prepared, &target, &strict)
        };

        // Every window hides at least one entry on each side.
        for (start, len, keys) in [(1, 3, vec!["b", "c"]), (3, 1, vec!["c"]), (1, 1, vec!["b"])] {
            let array: ArrayRef = Arc::new(map.slice(start, len));
            let result = cast(&array).unwrap();
            let result = result.as_map();
            assert_eq!(result.data_type(), &target);
            for row in 0..len {
                assert_eq!(result.is_null(row), array.is_null(row));
            }
            let actual = result.keys().as_string::<i32>();
            assert_eq!(actual.iter().flatten().collect::<Vec<_>>(), keys);
            let first = if keys[0] == "b" { 1.0 } else { 3.0 };
            let vectors = result.values().as_fixed_size_list();
            assert_eq!(
                vectors
                    .value(0)
                    .as_primitive::<Float32Type>()
                    .values()
                    .as_ref(),
                &[first, first + 1.0]
            );
        }

        // An empty slice has no visible entry at all.
        let empty: ArrayRef = Arc::new(map.slice(0, 0));
        assert!(cast(&empty).unwrap().is_empty());

        // A visible entry of the wrong length is still an error.
        let array: ArrayRef = Arc::new(map.slice(3, 2));
        assert!(cast(&array).is_err());
    }

    #[test]
    fn cast_sliced_list_and_map_values() {
        // The first and last rows hold a value that doesn't fit the target.
        let lists = ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(300)]),
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(300)]),
        ]);
        let map_field = |value: DataType| {
            let key = Field::new("key", DataType::Int64, false);
            let fields: Fields = vec![key, Field::new("value", value, true)].into();
            Arc::new(Field::new("entries", DataType::Struct(fields), false))
        };
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("key", DataType::Int64, false)),
                lists.values().clone(),
            ),
            (
                Arc::new(Field::new("value", DataType::Int64, true)),
                lists.values().clone(),
            ),
        ]);
        let maps = MapArray::new(
            map_field(DataType::Int64),
            lists.offsets().clone(),
            entries,
            None,
            false,
        );

        let item = Arc::new(Field::new_list_field(DataType::Int8, true));
        let map_type = DataType::Map(map_field(DataType::Int8), false);
        for (array, target) in [
            (Arc::new(lists) as ArrayRef, DataType::List(item)),
            (Arc::new(maps) as ArrayRef, map_type),
        ] {
            let result = strict_cast_with_aligned_lists(&array.slice(1, 1), &target).unwrap();
            assert_eq!(result.data_type(), &target);
            let values = match &target {
                DataType::Map(_, _) => result.as_map().value(0).column(1).clone(),
                _ => result.as_list::<i32>().value(0),
            };
            assert_eq!(values.as_primitive::<Int8Type>().values(), &[1, 2]);

            // A value that the slice holds is still an error.
            assert!(strict_cast_with_aligned_lists(&array.slice(1, 2), &target).is_err());
        }
    }

    #[test]
    fn cast_sliced_list_view_nested_vectors() {
        use arrow_array::{LargeListViewArray, ListViewArray};
        use arrow_buffer::ScalarBuffer;

        for (src_large, dst_large) in [(false, false), (true, true), (false, true), (true, false)] {
            let vectors = sliced_vectors();
            let item_field = Arc::new(Field::new_list_field(vectors.data_type().clone(), true));
            let array: ArrayRef = if src_large {
                Arc::new(LargeListViewArray::new(
                    item_field,
                    ScalarBuffer::from(vec![0i64, 1i64]),
                    ScalarBuffer::from(vec![1i64, 1i64]),
                    vectors,
                    None,
                ))
            } else {
                Arc::new(ListViewArray::new(
                    item_field,
                    ScalarBuffer::from(vec![0i32, 1i32]),
                    ScalarBuffer::from(vec![1i32, 1i32]),
                    vectors,
                    None,
                ))
            };
            let target_item = Arc::new(Field::new_list_field(fixed_vector_type(), true));
            let target = if dst_large {
                DataType::LargeListView(target_item)
            } else {
                DataType::ListView(target_item)
            };

            let result = cast_with_aligned_lists(&array, &target).unwrap();
            assert_eq!(result.data_type(), &target);
            let child = if dst_large {
                result.as_list_view::<i64>().values()
            } else {
                result.as_list_view::<i32>().values()
            };
            let values = child
                .as_fixed_size_list()
                .values()
                .as_primitive::<Float32Type>();
            assert_eq!(
                values.values().as_ref(),
                &[3.0, 4.0, 5.0, 6.0],
                "src_large={src_large}, dst_large={dst_large}"
            );
        }
    }
}
