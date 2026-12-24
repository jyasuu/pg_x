use anyhow::{bail, Result};

use super::table_prefix::{split_table_prefix, TableKey};
use crate::replication::event::{MaskStrategy, WalEvent};

#[derive(Debug, Clone, Default)]
pub(crate) struct TableTransform {
    pub(crate) drop_cols: Vec<String>,
    pub(crate) renames: Vec<(String, String)>,
    pub(crate) masks: Vec<(String, MaskStrategy)>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnTransforms {
    pub(crate) entries: Vec<(TableKey, TableTransform)>,
}

impl ColumnTransforms {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Assemble the column transforms from config then CLI sources.
    ///
    /// Deterministic ordering: config rules are merged first, CLI rules second.
    /// A global rule (`None` key) and a table-specific rule (`Some` key) stay
    /// distinct entries and both apply, with drops and renames accumulated in
    /// first-seen order.
    pub(crate) fn from_sources(
        config_drop_cols: &[String],
        config_rename: &[String],
        config_mask_cols: &[String],
        cli_drop_cols: &[String],
        cli_rename: &[String],
        cli_mask_cols: &[String],
    ) -> Result<Self> {
        let mut t = ColumnTransforms::new();
        for arg in config_drop_cols.iter().chain(cli_drop_cols) {
            let (key, cols) = parse_drop_cols_arg(arg)?;
            t.merge(key, cols, Vec::new(), Vec::new());
        }
        for arg in config_rename.iter().chain(cli_rename) {
            let (key, pairs) = parse_rename_arg(arg)?;
            t.merge(key, Vec::new(), pairs, Vec::new());
        }
        for arg in config_mask_cols.iter().chain(cli_mask_cols) {
            let (key, masks) = parse_mask_cols_arg(arg)?;
            t.merge(key, Vec::new(), Vec::new(), masks);
        }
        Ok(t)
    }

    fn merge(
        &mut self,
        key: TableKey,
        drop_cols: Vec<String>,
        renames: Vec<(String, String)>,
        masks: Vec<(String, MaskStrategy)>,
    ) {
        match self.entries.iter_mut().find(|(k, _)| k == &key) {
            Some((_, tt)) => {
                tt.drop_cols.extend(drop_cols);
                tt.renames.extend(renames);
                tt.masks.extend(masks);
            }
            None => self.entries.push((
                key,
                TableTransform {
                    drop_cols,
                    renames,
                    masks,
                },
            )),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries
            .iter()
            .all(|(_, t)| t.drop_cols.is_empty() && t.renames.is_empty() && t.masks.is_empty())
    }

    pub(crate) fn apply(&self, event: &mut WalEvent) {
        let tn = event
            .table_name()
            .map(|(s, t)| (s.to_string(), t.to_string()));
        let (schema, table) = match tn {
            Some(ref p) => p,
            None => return,
        };
        for (key, transform) in &self.entries {
            let applies = match key {
                Some((ref s, ref t)) => s == schema && t == table,
                None => true,
            };
            if applies {
                event.apply_transforms(&transform.drop_cols, &transform.renames, &transform.masks);
            }
        }
    }
}

pub(crate) fn parse_drop_cols_arg(arg: &str) -> Result<(TableKey, Vec<String>)> {
    let (table_key, rest) = split_table_prefix(arg)?;
    let cols: Vec<String> = rest
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if cols.is_empty() {
        bail!("drop-cols: no columns specified in '{arg}'");
    }
    Ok((table_key, cols))
}

pub(crate) fn parse_rename_arg(arg: &str) -> Result<(TableKey, Vec<(String, String)>)> {
    let (table_key, rest) = split_table_prefix(arg)?;
    let mut pairs = Vec::new();
    for part in rest.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let mut eq_split = part.splitn(2, '=');
        let old = eq_split.next().unwrap().trim().to_string();
        let new = eq_split
            .next()
            .ok_or_else(|| anyhow::anyhow!("rename: expected 'old=new' format, got '{part}'"))?
            .trim()
            .to_string();
        if old.is_empty() || new.is_empty() {
            bail!("rename: empty name in rename pair '{part}'");
        }
        pairs.push((old, new));
    }
    if pairs.is_empty() {
        bail!("rename: no rename pairs specified in '{arg}'");
    }
    Ok((table_key, pairs))
}

/// `--mask-cols "[schema.table:]col[=hash|redact],..."`; bare column = hash.
pub(crate) fn parse_mask_cols_arg(arg: &str) -> Result<(TableKey, Vec<(String, MaskStrategy)>)> {
    let (table_key, rest) = split_table_prefix(arg)?;
    let mut masks = Vec::new();
    for part in rest.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let (col, strategy) = match part.split_once('=') {
            Some((col, name)) => {
                let strategy = match name.trim() {
                    "hash" => MaskStrategy::Hash,
                    "redact" => MaskStrategy::Redact,
                    other => bail!("mask-cols: unknown strategy '{other}' (expected hash|redact)"),
                };
                (col.trim().to_string(), strategy)
            }
            None => (part.to_string(), MaskStrategy::Hash),
        };
        if col.is_empty() {
            bail!("mask-cols: empty column in '{part}'");
        }
        masks.push((col, strategy));
    }
    if masks.is_empty() {
        bail!("mask-cols: no columns specified in '{arg}'");
    }
    Ok((table_key, masks))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> String {
        v.to_string()
    }

    #[test]
    fn from_sources_accumulates_drops_for_the_same_key() {
        let t = ColumnTransforms::from_sources(
            &[s("public.orders:a,b")],
            &[],
            &[],
            &[s("public.orders:c")],
            &[],
            &[],
        )
        .unwrap();
        assert_eq!(t.entries.len(), 1);
        let (key, tt) = &t.entries[0];
        assert_eq!(key, &Some((s("public"), s("orders"))));
        assert_eq!(tt.drop_cols, vec![s("a"), s("b"), s("c")]);
        assert!(tt.renames.is_empty());
    }

    #[test]
    fn from_sources_merges_drop_and_rename_for_the_same_key() {
        let t = ColumnTransforms::from_sources(
            &[s("public.orders:a")],
            &[s("public.orders:x=y")],
            &[],
            &[],
            &[],
            &[],
        )
        .unwrap();
        assert_eq!(t.entries.len(), 1);
        let (_, tt) = &t.entries[0];
        assert_eq!(tt.drop_cols, vec![s("a")]);
        assert_eq!(tt.renames, vec![(s("x"), s("y"))]);
    }

    #[test]
    fn global_and_specific_rules_stay_distinct_and_in_order() {
        let t = ColumnTransforms::from_sources(
            &[s("public.orders:a")],
            &[],
            &[],
            &[s("secret")],
            &[],
            &[],
        )
        .unwrap();
        assert_eq!(t.entries.len(), 2);
        assert_eq!(
            t.entries[0].0,
            Some((s("public"), s("orders"))),
            "config first"
        );
        assert_eq!(t.entries[1].0, None, "CLI second");
    }

    #[test]
    fn cli_drops_come_after_config_drops() {
        let t = ColumnTransforms::from_sources(
            &[s("public.orders:config_col")],
            &[],
            &[],
            &[s("public.orders:cli_col")],
            &[],
            &[],
        )
        .unwrap();
        assert_eq!(
            t.entries[0].1.drop_cols,
            vec![s("config_col"), s("cli_col")]
        );
    }

    #[test]
    fn from_sources_rejects_bad_args() {
        assert!(
            ColumnTransforms::from_sources(&[s("orders:a")], &[], &[], &[], &[], &[]).is_err(),
            "bare table prefix rejected"
        );
        assert!(
            ColumnTransforms::from_sources(&[], &[], &[], &[s(":a")], &[], &[]).is_err(),
            "empty prefix rejected"
        );
        assert!(
            ColumnTransforms::from_sources(&[], &[], &[], &[s(",")], &[], &[]).is_err(),
            "empty cols rejected"
        );
        assert!(
            ColumnTransforms::from_sources(&[], &[], &[], &[], &[s("no-equals")], &[]).is_err(),
            "missing '=' rejected"
        );
    }

    #[test]
    fn mask_cols_parse_strategies_and_defaults() {
        let (key, masks) = parse_mask_cols_arg("public.users:email,ssn=redact,name=hash").unwrap();
        assert_eq!(key, Some((s("public"), s("users"))));
        assert_eq!(
            masks,
            vec![
                (s("email"), MaskStrategy::Hash),
                (s("ssn"), MaskStrategy::Redact),
                (s("name"), MaskStrategy::Hash),
            ]
        );
        assert!(parse_mask_cols_arg("email=bogus").is_err());
        assert!(parse_mask_cols_arg("=hash").is_err());
        assert!(parse_mask_cols_arg(",").is_err());
    }

    #[test]
    fn mask_cols_merge_into_existing_entry() {
        let t = ColumnTransforms::from_sources(
            &[s("public.users:note")],
            &[],
            &[s("public.users:email")],
            &[],
            &[],
            &[s("public.users:ssn=redact")],
        )
        .unwrap();
        assert_eq!(t.entries.len(), 1);
        assert_eq!(t.entries[0].1.masks.len(), 2);
        assert!(!t.is_empty());
    }

    /// Perf evidence for A4: `cargo test --release -- --ignored --nocapture
    /// filter_transform_perf`. Not a pass/fail gate; prints ns/event.
    #[test]
    #[ignore]
    fn filter_transform_perf() {
        use crate::commands::replicate::filter::RowFilter;
        use crate::replication::event::{ColVal, Row, WalEvent};
        use std::time::Instant;
        let mk = || WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".into(),
            table: "orders".into(),
            schema_version: None,
            snapshot: false,
            new: {
                let mut r = Row::new();
                for (k, v) in [
                    ("id", "12345"),
                    ("status", "active"),
                    ("amount", "250.50"),
                    ("email", "user@example.com"),
                    ("note", "internal"),
                    ("customer_name", "Ada"),
                ] {
                    r.insert(k.into(), ColVal::Text(v.into()));
                }
                r
            },
        };
        let n = 200_000u32;
        let bench = |label: &str, mut f: Box<dyn FnMut(&mut WalEvent)>| {
            let mut events: Vec<WalEvent> = (0..n).map(|_| mk()).collect();
            let t = Instant::now();
            for e in &mut events {
                f(e);
            }
            let ns = t.elapsed().as_nanos() as f64 / n as f64;
            println!("{label}: {ns:.0} ns/event ({:.0} events/sec)", 1e9 / ns);
            std::hint::black_box(&events);
        };
        bench("baseline (no filter/transform)", Box::new(|_| {}));
        let filter = RowFilter::from_sources(
            &[],
            &["public.orders:status = 'active' AND amount > 100".to_string()],
        )
        .unwrap();
        bench(
            "where filter only",
            Box::new(move |e| {
                std::hint::black_box(filter.should_forward(e));
            }),
        );
        let transforms = ColumnTransforms::from_sources(
            &[],
            &[],
            &[],
            &["public.orders:note".to_string()],
            &["public.orders:customer_name=name".to_string()],
            &["public.orders:email".to_string()],
        )
        .unwrap();
        bench(
            "drop+rename+mask(hash)",
            Box::new(move |e| transforms.apply(e)),
        );
    }
}
