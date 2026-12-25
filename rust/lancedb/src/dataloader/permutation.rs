// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Contains the [PermutationBuilder] to create a permutation "view" of an existing table.
//!
//! Its entries are rows, or [windows](window) of consecutive rows.
//!
//! A permutation view can apply a filter, divide the data into splits, and shuffle the data.
//! The permutation table only stores the split ids and either row ids or window offsets.  It is not
//! a materialized copy of the underlying data and can be very lightweight.
//!
//! Building a permutation table should be fairly quick (it is an O(N) operation where N is
//! the number of rows in the base table) and memory efficient, even for billions or trillions
//! of rows.

pub mod builder;
pub mod py1e;
pub mod reader;
pub mod shuffle;
pub(crate) mod sort;
pub mod split;
pub mod util;
pub mod window;
