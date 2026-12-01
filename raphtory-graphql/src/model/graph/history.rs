use crate::{
    model::graph::{
        collection::{check_list_allowed, check_page_limit},
        timeindex::{dt_format_str_is_valid, GqlEventTime},
    },
    rayon::blocking_compute,
    GQLError,
};
use async_graphql::{Context, Error};
use dynamic_graphql::{ResolvedObject, ResolvedObjectFields};
use raphtory::db::api::view::history::{
    History, HistoryDateTime, HistoryEventId, HistoryTimestamp, InternalHistoryOps, Intervals,
};
use raphtory_api::core::storage::timeindex::EventTime;
use std::{any::Any, sync::Arc};

/// History of updates for an object in Raphtory.
/// Provides access to temporal properties.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "History")]
pub struct GqlHistory {
    pub(crate) history: History<'static, Arc<dyn InternalHistoryOps>>,
}

/// Creates GqlHistory from History<T> object, note that this consumes the History<T> object.
impl<T: InternalHistoryOps + 'static> From<History<'_, T>> for GqlHistory {
    fn from(history: History<T>) -> Self {
        let arc_ops: Arc<dyn InternalHistoryOps> = {
            // Check if T is already Arc<dyn InternalHistoryOps>
            let any_ref: &dyn Any = &history.0;
            if let Some(arc_obj) = any_ref.downcast_ref::<Arc<dyn InternalHistoryOps>>() {
                Arc::clone(arc_obj)
            } else {
                Arc::new(history.0)
            }
        };
        Self {
            history: History::new(arc_ops),
        }
    }
}

#[ResolvedObjectFields]
impl GqlHistory {
    /// Get the earliest time entry associated with this history or null if the history is empty.
    pub async fn earliest_time(&self) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history.earliest_time().into()).await?)
    }

    /// Get the latest time entry associated with this history or null if the history is empty.
    pub async fn latest_time(&self) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history.latest_time().into()).await?)
    }

    /// List all time entries present in this history.
    pub async fn list(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<GqlEventTime>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history.iter().map(|t| t.into()).collect()).await?)
    }

    /// List all time entries present in this history in reverse order.
    pub async fn list_rev(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<GqlEventTime>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(
            blocking_compute(move || self_clone.history.iter_rev().map(|t| t.into()).collect())
                .await?,
        )
    }

    /// Fetch one page of EventTime entries with a number of items up to a specified limit,
    /// optionally offset by a specified amount. `pageIndex` sets the number of pages to skip (defaults to 0).
    ///
    /// For example, if `page(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> async_graphql::Result<Vec<GqlEventTime>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone
                .history
                .iter()
                .skip(start)
                .take(limit)
                .map(|t| t.into())
                .collect()
        })
        .await?)
    }

    /// Fetch one page of EventTime entries with a number of items up to a specified limit,
    /// optionally offset by a specified amount. `pageIndex` sets the number of pages to skip (defaults to 0).
    ///
    /// For example, if `pageRev(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page_rev(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> async_graphql::Result<Vec<GqlEventTime>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone
                .history
                .iter_rev()
                .skip(start)
                .take(limit)
                .map(|t| t.into())
                .collect()
        })
        .await?)
    }

    /// Returns true if the history is empty.
    pub async fn is_empty(&self) -> Result<bool, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history.is_empty()).await?)
    }

    /// Returns a new history with the iteration order of the entries reversed.
    pub async fn reverse(&self) -> Result<GqlHistory, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history.reverse().into()).await?)
    }

    /// Get the number of entries contained in the history.
    pub async fn count(&self) -> Result<u64, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history.len() as u64).await?)
    }

    /// Whether an entry equal to the given time is present. With `eventId`,
    /// an entry must match both the timestamp and the event id; without it,
    /// any entry at the timestamp matches.
    pub async fn contains(
        &self,
        #[graphql(desc = "Timestamp to look for (milliseconds since the Unix epoch).")]
        timestamp: i64,
        #[graphql(desc = "Optional event id the entry must also match.")] event_id: Option<usize>,
    ) -> Result<bool, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || match event_id {
            Some(event_id) => self_clone
                .history
                .iter()
                .any(|x| x == EventTime::new(timestamp, event_id)),
            None => self_clone.history.iter().any(|x| x == timestamp),
        })
        .await?)
    }

    /// Returns a HistoryTimestamp object which accesses timestamps (milliseconds since the Unix epoch)
    /// instead of EventTime entries.
    pub async fn timestamps(&self) -> Result<GqlHistoryTimestamp, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || GqlHistoryTimestamp {
            history_t: HistoryTimestamp::new(self_clone.history.0.clone()), // clone the Arc, not the underlying object
        })
        .await?)
    }

    /// Returns a HistoryDateTime object which accesses datetimes instead of EventTime entries.
    /// Useful for converting millisecond timestamps into easily readable datetime strings.
    /// Optionally, a format string can be passed to format the output. Defaults to RFC 3339 if not provided (e.g., "2023-12-25T10:30:45.123Z").
    /// Refer to chrono::format::strftime for formatting specifiers and escape sequences.
    pub async fn datetimes(
        &self,
        #[graphql(
            desc = "Optional format string for the rendered datetime. Uses `%`-style specifiers — for example `%Y-%m-%d` for `2024-01-15`, `%Y-%m-%d %H:%M:%S` for `2024-01-15 10:30:00`, or `%H:%M` for `10:30`. Defaults to RFC 3339 (e.g. `2024-01-15T10:30:45.123+00:00`) when omitted."
        )]
        format_string: Option<String>,
    ) -> Result<GqlHistoryDateTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || GqlHistoryDateTime {
            history_dt: HistoryDateTime::new(self_clone.history.0.clone()), // clone the Arc, not the underlying object
            format_string,
        })
        .await?)
    }

    /// Returns a HistoryEventId object which accesses event ids of EventTime entries.
    /// They are used for ordering within the same timestamp.
    pub async fn event_id(&self) -> Result<GqlHistoryEventId, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || GqlHistoryEventId {
            history_s: HistoryEventId::new(self_clone.history.0.clone()), // clone the Arc, not the underlying object
        })
        .await?)
    }

    /// Inter-event gap analysis for this history. The returned `Intervals`
    /// object exposes each gap (in milliseconds) between consecutive events,
    /// plus summary statistics — `min` / `max` / `mean` / `median` — and
    /// paginated access via `list` / `listRev` / `page` / `pageRev`.
    pub async fn intervals(&self) -> Result<GqlIntervals, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || GqlIntervals {
            intervals: Intervals::new(self_clone.history.0.clone()), // clone the Arc, not the underlying object
        })
        .await?)
    }
}

/// History object that provides access to timestamps (milliseconds since the Unix epoch) instead of `EventTime` entries.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "HistoryTimestamp")]
pub struct GqlHistoryTimestamp {
    history_t: HistoryTimestamp<Arc<dyn InternalHistoryOps>>,
}

#[ResolvedObjectFields]
impl GqlHistoryTimestamp {
    /// Get the number of timestamps (one per entry).
    pub async fn count(&self) -> Result<u64, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history_t.iter().count() as u64).await?)
    }

    /// Whether the given value is present among the timestamps.
    pub async fn contains(
        &self,
        #[graphql(desc = "Timestamp to look for (milliseconds since the Unix epoch).")] value: i64,
    ) -> Result<bool, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history_t.iter().any(|v| v == value)).await?)
    }

    /// List all timestamps.
    pub async fn list(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<i64>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history_t.collect()).await?)
    }

    /// List all timestamps in reverse order.
    pub async fn list_rev(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<i64>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history_t.collect_rev()).await?)
    }

    /// Fetch one page of timestamps with a number of items up to a specified limit, optionally offset by a specified amount.
    /// `pageIndex` sets the number of pages to skip (defaults to 0).
    ///
    /// For example, if `page(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> async_graphql::Result<Vec<i64>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone
                .history_t
                .iter()
                .skip(start)
                .take(limit)
                .collect()
        })
        .await?)
    }

    /// Fetch one page of timestamps in reverse order with a number of items up to a specified limit,
    /// optionally offset by a specified amount. `pageIndex` sets the number of pages to skip (defaults to 0).
    ///
    /// For example, if `pageRev(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page_rev(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> async_graphql::Result<Vec<i64>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone
                .history_t
                .iter_rev()
                .skip(start)
                .take(limit)
                .collect()
        })
        .await?)
    }
}

/// History object that provides access to datetimes instead of `EventTime` entries.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "HistoryDateTime")]
pub struct GqlHistoryDateTime {
    history_dt: HistoryDateTime<Arc<dyn InternalHistoryOps>>,
    format_string: Option<String>,
}

#[ResolvedObjectFields]
impl GqlHistoryDateTime {
    /// List all datetimes formatted as strings.
    /// If `filterBroken` is true, time conversion errors are ignored. If false, a time conversion
    /// error is returned. Defaults to false.
    pub async fn list(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "If true, ignore unconvertible timestamps; if false, raise an error on the first conversion failure. Defaults to false."
        )]
        filter_broken: Option<bool>,
    ) -> Result<Vec<String>, Error> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        blocking_compute(move || {
            let fmt_string = self_clone.format_string.as_deref().unwrap_or("%+"); // %+ is RFC 3339
            if !dt_format_str_is_valid(fmt_string) {
                return Err(Error::new(format!(
                    "Invalid datetime format string: '{}'",
                    fmt_string
                )));
            }
            self_clone
                .history_dt
                .iter()
                .filter_map(|t| match t {
                    Ok(dt) => Some(Ok(dt.format(fmt_string).to_string())),
                    Err(e) => {
                        if filter_broken.unwrap_or(false) {
                            None
                        } else {
                            Some(Err(Error::new(e.to_string())))
                        }
                    }
                })
                .collect()
        })
        .await?
    }

    /// List all datetimes formatted as strings in reverse chronological order.
    /// If `filterBroken` is true, time conversion errors are ignored. If false, a time conversion
    /// error is returned. Defaults to false.
    pub async fn list_rev(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "If true, ignore unconvertible timestamps; if false, raise an error on the first conversion failure. Defaults to false."
        )]
        filter_broken: Option<bool>,
    ) -> Result<Vec<String>, Error> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        blocking_compute(move || {
            let fmt_string = self_clone.format_string.as_deref().unwrap_or("%+"); // %+ is RFC 3339
            if !dt_format_str_is_valid(fmt_string) {
                return Err(Error::new(format!(
                    "Invalid datetime format string: '{}'",
                    fmt_string
                )));
            }
            self_clone
                .history_dt
                .iter_rev()
                .filter_map(|t| match t {
                    Ok(dt) => Some(Ok(dt.format(fmt_string).to_string())),
                    Err(e) => {
                        if filter_broken.unwrap_or(false) {
                            None
                        } else {
                            Some(Err(Error::new(e.to_string())))
                        }
                    }
                })
                .collect()
        })
        .await?
    }

    /// Fetch one page of datetimes formatted as string with a number of items up to a specified limit,
    /// optionally offset by a specified amount. `pageIndex` sets the number of pages to skip (defaults to 0).
    /// If `filterBroken` is true, time conversion errors are ignored. If false, a time conversion
    /// error is returned. Defaults to false.
    ///
    /// For example, if `page(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
        #[graphql(
            desc = "If true, skip timestamps whose conversion fails; if false, raise an error on the first conversion failure. Defaults to false."
        )]
        filter_broken: Option<bool>,
    ) -> Result<Vec<String>, Error> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            let fmt_string = self_clone.format_string.as_deref().unwrap_or("%+"); // %+ is RFC 3339
            if !dt_format_str_is_valid(fmt_string) {
                return Err(Error::new(format!(
                    "Invalid datetime format string: '{}'",
                    fmt_string
                )));
            }
            self_clone
                .history_dt
                .iter()
                .filter_map(|t| match t {
                    // filter_map first to make sure we take the right number of items
                    Ok(dt) => Some(Ok(dt.format(fmt_string).to_string())),
                    Err(e) => {
                        if filter_broken.unwrap_or(false) {
                            None
                        } else {
                            Some(Err(Error::new(e.to_string())))
                        }
                    }
                })
                .skip(start)
                .take(limit)
                .collect()
        })
        .await?
    }

    /// Fetch one page of datetimes formatted as string in reverse chronological order with a number of items up to a specified limit,
    /// optionally offset by a specified amount. `pageIndex` sets the number of pages to skip (defaults to 0).
    /// If `filterBroken` is true, time conversion errors are ignored. If false, a time conversion
    /// error is returned. Defaults to false.
    ///
    /// For example, if `pageRev(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page_rev(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
        #[graphql(
            desc = "If true, skip timestamps whose conversion fails; if false, raise an error on the first conversion failure. Defaults to false."
        )]
        filter_broken: Option<bool>,
    ) -> Result<Vec<String>, Error> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            let fmt_string = self_clone.format_string.as_deref().unwrap_or("%+"); // %+ is RFC 3339
            if !dt_format_str_is_valid(fmt_string) {
                return Err(Error::new(format!(
                    "Invalid datetime format string: '{}'",
                    fmt_string
                )));
            }
            self_clone
                .history_dt
                .iter_rev()
                .filter_map(|t| match t {
                    // filter_map first to make sure we take the right number of items
                    Ok(dt) => Some(Ok(dt.format(fmt_string).to_string())),
                    Err(e) => {
                        if filter_broken.unwrap_or(false) {
                            None
                        } else {
                            Some(Err(Error::new(e.to_string())))
                        }
                    }
                })
                .skip(start)
                .take(limit)
                .collect()
        })
        .await?
    }
}

/// History object that provides access to event ids instead of `EventTime` entries.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "HistoryEventId")]
pub struct GqlHistoryEventId {
    history_s: HistoryEventId<Arc<dyn InternalHistoryOps>>,
}

#[ResolvedObjectFields]
impl GqlHistoryEventId {
    /// Get the number of event ids (one per entry).
    pub async fn count(&self) -> Result<u64, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.history_s.iter().count() as u64).await?)
    }

    /// Whether the given value is present among the event ids.
    pub async fn contains(
        &self,
        #[graphql(desc = "Event id to look for.")] value: u64,
    ) -> Result<bool, GQLError> {
        let self_clone = self.clone();
        Ok(
            blocking_compute(move || self_clone.history_s.iter().any(|v| v as u64 == value))
                .await?,
        )
    }

    /// List event ids.
    pub async fn list(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<u64>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            self_clone
                .history_s
                .iter()
                .map(|s: usize| s as u64)
                .collect()
        })
        .await?)
    }

    /// List event ids in reverse order.
    pub async fn list_rev(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<u64>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            self_clone
                .history_s
                .iter_rev()
                .map(|s: usize| s as u64)
                .collect()
        })
        .await?)
    }

    /// Fetch one page of event ids with a number of items up to a specified limit,
    /// optionally offset by a specified amount. `pageIndex` sets the number of pages to skip (defaults to 0).
    ///
    /// For example, if `page(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> async_graphql::Result<Vec<u64>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone
                .history_s
                .iter()
                .skip(start)
                .take(limit)
                .map(|s: usize| s as u64)
                .collect()
        })
        .await?)
    }

    /// Fetch one page of event ids in reverse chronological order with a number of items up to a specified limit,
    /// optionally offset by a specified amount. `pageIndex` sets the number of pages to skip (defaults to 0).
    ///
    /// For example, if `pageRev(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page_rev(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> async_graphql::Result<Vec<u64>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone
                .history_s
                .iter_rev()
                .skip(start)
                .take(limit)
                .map(|s: usize| s as u64)
                .collect()
        })
        .await?)
    }
}

/// Provides access to the intervals between temporal entries of an object.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "Intervals")]
pub struct GqlIntervals {
    pub(crate) intervals: Intervals<Arc<dyn InternalHistoryOps>>,
}

#[ResolvedObjectFields]
impl GqlIntervals {
    /// Get the number of intervals (one per consecutive pair of entries,
    /// so one less than the history's count; zero for an empty history).
    pub async fn count(&self) -> Result<u64, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.intervals.iter().count() as u64).await?)
    }

    /// Whether the given value is present among the intervals.
    pub async fn contains(
        &self,
        #[graphql(desc = "Interval to look for, in milliseconds.")] value: i64,
    ) -> Result<bool, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.intervals.iter().any(|v| v == value)).await?)
    }

    /// List time intervals between consecutive timestamps in milliseconds.
    pub async fn list(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<i64>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.intervals.collect()).await?)
    }

    /// List millisecond time intervals between consecutive timestamps in reverse order.
    pub async fn list_rev(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<i64>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.intervals.collect_rev()).await?)
    }

    /// Fetch one page of intervals between consecutive timestamps with a number of items up to a specified limit,
    /// optionally offset by a specified amount. `pageIndex` sets the number of pages to skip (defaults to 0).
    ///
    /// For example, if `page(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> async_graphql::Result<Vec<i64>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone
                .intervals
                .iter()
                .skip(start)
                .take(limit)
                .collect()
        })
        .await?)
    }

    /// Fetch one page of intervals between consecutive timestamps in reverse order with a number of items up to a specified limit,
    /// optionally offset by a specified amount. `pageIndex` sets the number of pages to skip (defaults to 0).
    ///
    /// For example, if `page(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page_rev(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> async_graphql::Result<Vec<i64>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone
                .intervals
                .iter_rev()
                .skip(start)
                .take(limit)
                .collect()
        })
        .await?)
    }

    /// Compute the mean interval between consecutive timestamps. Returns null if there are fewer than 2 timestamps.
    pub async fn mean(&self) -> Result<Option<f64>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.intervals.mean()).await?)
    }

    /// Compute the median interval between consecutive timestamps. Returns null if there are fewer than 2 timestamps.
    pub async fn median(&self) -> Result<Option<i64>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.intervals.median()).await?)
    }

    /// Compute the maximum interval between consecutive timestamps. Returns null if there are fewer than 2 timestamps.
    pub async fn max(&self) -> Result<Option<i64>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.intervals.max()).await?)
    }

    /// Compute the minimum interval between consecutive timestamps. Returns null if there are fewer than 2 timestamps.
    pub async fn min(&self) -> Result<Option<i64>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.intervals.min()).await?)
    }
}
