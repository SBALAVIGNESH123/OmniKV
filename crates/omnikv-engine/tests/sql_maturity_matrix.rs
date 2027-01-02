use omni_engine::OmniKV;
use omni_engine::catalog::{Catalog, ColumnType, RowFormat};
use omni_engine::optimizer::{AccessMethod, Optimizer, PlanNode, TableStats};
use omni_engine::plan_exec::PlanCache;
use omni_engine::prepared::QueryEngine;
use omni_engine::secondary_index::{IndexDefinition, IndexFieldType};
use omni_engine::sql::parse_sql;
use omni_engine::sql_exec::{ExecResult, SqlExecutor};
use std::collections::HashMap;
use std::sync::Arc;
use tempfile::TempDir;

fn table_stats(indexes: Vec<IndexDefinition>) -> HashMap<String, TableStats> {
    HashMap::from([(
        "users".to_string(),
        TableStats {
            table_name: "users".to_string(),
            row_count: 10_000,
            avg_row_bytes: 256,
            indexes,
            histograms: vec![],
            primary_key: "id".to_string(),
            pk_type: Some(ColumnType::Text),
            row_format: RowFormat::Typed,
        },
    )])
}

fn secondary_index(
    id: u32,
    name: &str,
    field: &str,
    field_type: IndexFieldType,
) -> IndexDefinition {
    IndexDefinition {
        id,
        name: name.to_string(),
        collection: "users".to_string(),
        fields: vec![(field.to_string(), field_type)],
        unique: false,
        encoding_version: omni_engine::secondary_index::CURRENT_INDEX_ENCODING_VERSION,
        namespace: omni_engine::secondary_index::IndexNamespace::Sql,
    }
}

fn optimize(sql: &str, indexes: Vec<IndexDefinition>) -> PlanNode {
    let statement = parse_sql(sql).unwrap_or_else(|err| panic!("parse failed for {sql}: {err}"));
    Optimizer::new(table_stats(indexes))
        .optimize(&statement)
        .unwrap_or_else(|err| panic!("optimize failed for {sql}: {err}"))
}

fn scan_access(plan: &PlanNode) -> &AccessMethod {
    match plan {
        PlanNode::Scan { access, .. } => access,
        PlanNode::Filter { child, .. }
        | PlanNode::Project { child, .. }
        | PlanNode::Sort { child, .. }
        | PlanNode::Limit { child, .. }
        | PlanNode::Aggregate { child, .. } => scan_access(child),
        PlanNode::HashJoin { .. } => panic!("expected a single-table scan plan"),
    }
}

fn open_temp_db() -> (Arc<OmniKV>, TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let manifest = dir.path().join("manifest.json");
    let wal = dir.path().join("data.wal");
    let db = OmniKV::open(
        manifest.to_str().expect("manifest path"),
        wal.to_str().expect("wal path"),
    )
    .expect("open temp database");
    (db, dir)
}

fn run(exec: &SqlExecutor, sql: &str) -> ExecResult {
    exec.execute(&parse_sql(sql).unwrap_or_else(|err| panic!("{sql}: {err}")))
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn rows(exec: &SqlExecutor, sql: &str) -> Vec<Vec<Option<String>>> {
    let ExecResult::Rows { rows, .. } = run(exec, sql) else {
        panic!("expected rows from {sql}")
    };
    rows
}

fn plan(exec: &SqlExecutor, sql: &str) -> String {
    rows(exec, sql)
        .into_iter()
        .flatten()
        .flatten()
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn supplied_histograms_distinguish_nulls_from_values() {
    let (db, _dir) = open_temp_db();
    let catalog = Arc::new(Catalog::new(db.clone()));
    let exec = SqlExecutor::new(db.clone(), catalog.clone());
    run(
        &exec,
        "CREATE TABLE obs (id INTEGER PRIMARY KEY, v INTEGER, missing TEXT)",
    );
    run(
        &exec,
        "INSERT INTO obs VALUES (1,1,NULL),(2,1,NULL),(3,2,NULL),(4,2,NULL),(5,NULL,NULL),(6,NULL,NULL)",
    );
    let stats =
        omni_engine::optimizer::gather_stats_at_checked(&catalog, None, &db, db.get_seq()).unwrap();
    let optimizer = Optimizer::new(stats);
    for (predicate, count) in [
        ("v = 1", 2),
        ("v <> 1", 2),
        ("NOT (v = 1)", 2),
        ("v IS NULL", 2),
        ("missing IS NULL", 6),
    ] {
        let sql = format!("SELECT id FROM obs WHERE {predicate}");
        let plan = optimizer.optimize(&parse_sql(&sql).unwrap()).unwrap();
        assert_eq!(plan.estimated_rows(), count, "{sql}");
        assert_eq!(rows(&exec, &sql).len() as u64, count);
    }
}

#[test]
fn estimates_follow_correlated_values_and_the_statement_snapshot() {
    let (db, _dir) = open_temp_db();
    let catalog = Arc::new(Catalog::new(db.clone()));
    let exec = SqlExecutor::new(db.clone(), catalog.clone());
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, tag TEXT, score INTEGER)",
    );
    run(
        &exec,
        "INSERT INTO events VALUES (1,'10',10),(2,'10',10),(3,'10',10),(4,'2',2),(5,NULL,NULL),(6,'NULL',NULL)",
    );
    let seq = db.snapshot();
    let snapshot = SqlExecutor::with_snapshot(db.clone(), catalog, seq);
    let query = "SELECT id FROM events WHERE tag < '2' AND score >= 10 ORDER BY id";
    for (filter, expected) in [
        ("tag = '10'", 3),
        ("events.tag <> '10'", 2),
        ("score IS NULL", 2),
        ("NOT (score = 2)", 3),
        ("tag IN ('10', '10', NULL)", 3),
        ("tag = '10' OR score = 10", 3),
        ("score IS NOT NULL", 4),
    ] {
        let sql = format!("SELECT id FROM events WHERE {filter}");
        let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {sql}"));
        assert!(
            analyzed.contains(&format!(
                "Scan on events (est. rows={expected}, actual rows={expected},"
            )),
            "{analyzed}"
        );
    }
    let original = rows(&exec, query);
    assert_eq!(
        original,
        ["1", "2", "3"].map(|id| vec![Some(id.to_string())])
    );
    run(&exec, "DELETE FROM events WHERE id = 1");
    for (view, expected) in [(&snapshot, 3), (&exec, 2)] {
        let explanation = plan(view, &format!("EXPLAIN {query}"));
        assert!(
            explanation.contains(&format!("Scan on events  (rows={expected},")),
            "{explanation}"
        );
        assert_eq!(rows(view, query).len(), expected);
    }
    db.unregister_snapshot(seq);
    run(&exec, "DROP TABLE events");
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, tag TEXT, score INTEGER)",
    );
    run(
        &exec,
        "INSERT INTO events VALUES (7,'10',10),(8,'10',10),(9,'10',10),(10,'10',10)",
    );
    let after = plan(&exec, &format!("EXPLAIN ANALYZE {query}"));
    assert!(
        after.contains("Scan on events (est. rows=4, actual rows=4,"),
        "{after}"
    );
}

#[test]
fn scan_estimates_change_the_build_side_without_changing_outer_join_results() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    for sql in [
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, tier INTEGER)",
        "CREATE TABLE prices (id INTEGER PRIMARY KEY, tier INTEGER)",
        "INSERT INTO orders VALUES (1,7),(2,7),(3,7),(4,7),(5,8),(6,8)",
        "INSERT INTO prices VALUES (1,10),(4,40),(5,50)",
    ] {
        run(&exec, sql);
    }
    let query = |from: &str, tier: usize| {
        format!(
            "SELECT orders.id, prices.tier FROM {from} ON orders.id = prices.id WHERE orders.tier = {tier} ORDER BY orders.id"
        )
    };
    for from in ["orders LEFT JOIN prices", "prices RIGHT JOIN orders"] {
        let common = query(from, 7);
        let rare = query(from, 8);
        for (sql, build) in [(&common, "prices"), (&rare, "orders")] {
            let explained = plan(&exec, &format!("EXPLAIN {sql}"));
            let first = explained
                .lines()
                .find(|line| line.contains("Scan on"))
                .unwrap();
            assert!(first.contains(build), "{explained}");
        }
        assert_eq!(
            rows(&exec, &common),
            [
                vec![Some("1".into()), Some("10".into())],
                vec![Some("2".into()), None],
                vec![Some("3".into()), None],
                vec![Some("4".into()), Some("40".into())],
            ]
        );
        assert_eq!(
            rows(&exec, &rare),
            [
                vec![Some("5".into()), Some("50".into())],
                vec![Some("6".into()), None],
            ]
        );
    }
    let anti = "SELECT orders.id FROM orders LEFT JOIN prices ON orders.id = prices.id WHERE orders.tier = 7 AND prices.tier IS NULL ORDER BY orders.id";
    assert_eq!(
        rows(&exec, anti),
        [vec![Some("2".into())], vec![Some("3".into())]]
    );
}

#[test]
fn primary_key_scan_fallback_keeps_the_filter_estimate() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, label TEXT)",
    );
    let values = (1..=100)
        .map(|id| format!("({id},'event')"))
        .collect::<Vec<_>>()
        .join(",");
    run(&exec, &format!("INSERT INTO events VALUES {values}"));
    run(&exec, "CREATE TABLE labels (keyval TEXT PRIMARY KEY)");
    run(&exec, "INSERT INTO labels VALUES ('abc'),('def')");
    for (sql, path) in [
        ("SELECT id FROM events WHERE id = 42", "Seq Scan on events"),
        (
            "SELECT keyval FROM labels WHERE keyval = 'abc'",
            "PK Lookup on labels",
        ),
    ] {
        let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {sql}"));
        let scan = analyzed
            .lines()
            .find(|line| line.starts_with(path))
            .unwrap_or_else(|| panic!("{analyzed}"));
        assert!(scan.contains("est. rows=1, actual rows=1,"), "{scan}");
    }
}

#[test]
fn scan_choice_uses_candidate_rows_across_indexes() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, category INTEGER, status INTEGER)",
    );
    let values = (1..=100)
        .map(|id| format!("({id},{},{})", i32::from(id <= 99), i32::from(id == 42)))
        .collect::<Vec<_>>()
        .join(",");
    run(&exec, &format!("INSERT INTO events VALUES {values}"));
    let manager = omni_engine::secondary_index::IndexManager::new(db);
    let add_index = |name: &str, field: &str| {
        manager
            .create_index(
                name,
                "events",
                vec![(field.into(), IndexFieldType::Integer)],
                false,
            )
            .unwrap();
        manager.rebuild_index(name).unwrap();
    };
    add_index("a_category", "category");
    let check = |filter: &str, method: &str, count: usize| {
        let query = format!("SELECT id FROM events WHERE {filter} ORDER BY id");
        let expected = format!("{method} on events");
        let explain = plan(&exec, &format!("EXPLAIN {query}"));
        assert!(explain.contains(&expected), "{explain}");
        let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {query}"));
        assert!(
            analyzed.contains(&format!(
                "{expected} (est. rows={count}, actual rows={count},"
            )),
            "{analyzed}"
        );
        assert_eq!(rows(&exec, &query).len(), count);
    };
    check("category = 1", "Seq Scan", 99);
    check("category = 0", "Index Scan (a_category)", 1);
    check("category = 1 AND status = 1", "Seq Scan", 1);
    check("category < 1", "Seq Scan", 1);
    add_index("z_status", "status");
    check("category = 1 AND status = 1", "Index Scan (z_status)", 1);
    check("status = 0 AND category = 0", "Index Scan (a_category)", 1);
    let tied = plan(
        &exec,
        "EXPLAIN SELECT id FROM events WHERE status = 1 AND category = 0",
    );
    assert!(tied.contains("Index Scan (a_category)"), "{tied}");
    assert_eq!(
        rows(
            &exec,
            "SELECT id FROM events WHERE status = 1 AND category = 0"
        ),
        Vec::<Vec<Option<String>>>::new()
    );
    check("category = 1 AND status = 0", "Seq Scan", 98);
    assert_eq!(
        rows(
            &exec,
            "SELECT id FROM events WHERE category = 1 AND status = 1"
        ),
        [vec![Some("42".into())]]
    );
}

#[test]
fn missing_range_estimate_does_not_override_other_scan_costs() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, tag TEXT, flag INTEGER)",
    );
    let tag = "x".repeat(257);
    let values = (1..=40)
        .map(|id| format!("({id},'{tag}',{})", i32::from(id == 7)))
        .collect::<Vec<_>>()
        .join(",");
    run(&exec, &format!("INSERT INTO events VALUES {values}"));
    let manager = omni_engine::secondary_index::IndexManager::new(db);
    for (name, column, ty) in [
        ("a_tag", "tag", IndexFieldType::String),
        ("z_flag", "flag", IndexFieldType::Integer),
    ] {
        manager
            .create_index(name, "events", vec![(column.into(), ty)], false)
            .unwrap();
        manager.rebuild_index(name).unwrap();
    }
    let selective = format!("SELECT id FROM events WHERE tag = '{tag}' AND flag = 1");
    let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {selective}"));
    assert!(analyzed.contains("Index Scan (z_flag)"), "{analyzed}");
    assert_eq!(rows(&exec, &selective), [vec![Some("7".into())]]);
    let broad = format!("SELECT id FROM events WHERE tag = '{tag}' AND flag = 0");
    let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {broad}"));
    assert!(analyzed.contains("Seq Scan on events"), "{analyzed}");
    assert_eq!(rows(&exec, &broad).len(), 39);
    let unmeasured = plan(
        &exec,
        &format!("EXPLAIN SELECT id FROM events WHERE tag = '{tag}'"),
    );
    assert!(unmeasured.contains("Seq Scan on events"), "{unmeasured}");
}

#[test]
fn equality_can_displace_a_broad_range_beyond_eight_indexes() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    let columns = (0..8)
        .map(|n| format!("c{n} INTEGER"))
        .collect::<Vec<_>>()
        .join(",");
    run(
        &exec,
        &format!("CREATE TABLE events (id INTEGER PRIMARY KEY, {columns}, flag INTEGER)"),
    );
    let values = (1..=40)
        .map(|id| format!("({id},0,0,0,0,0,0,0,0,{id})"))
        .collect::<Vec<_>>()
        .join(",");
    run(&exec, &format!("INSERT INTO events VALUES {values}"));
    let manager = omni_engine::secondary_index::IndexManager::new(db);
    for column in (0..8).map(|n| format!("c{n}")).chain(["flag".to_owned()]) {
        manager
            .create_index(
                &column,
                "events",
                vec![(column.clone(), IndexFieldType::Integer)],
                false,
            )
            .unwrap();
        manager.rebuild_index(&column).unwrap();
    }
    let ranges = (0..8)
        .map(|n| format!("c{n} >= 0"))
        .collect::<Vec<_>>()
        .join(" AND ");
    for suffix in [String::new(), " AND id IS NOT NULL".repeat(9)] {
        let sql = format!("SELECT id FROM events WHERE {ranges} AND flag = 7{suffix}");
        let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {sql}"));
        assert!(analyzed.contains("Index Scan (flag)"), "{analyzed}");
        assert_eq!(rows(&exec, &sql), [vec![Some("7".into())]]);
    }
}

#[test]
fn selective_ninth_equality_beats_eight_common_equalities() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    let columns = (0..8)
        .map(|n| format!("c{n} INTEGER"))
        .collect::<Vec<_>>()
        .join(",");
    run(
        &exec,
        &format!("CREATE TABLE events (id INTEGER PRIMARY KEY, {columns}, target INTEGER)"),
    );
    for batch in 0..20 {
        let values = (0..100)
            .map(|i| {
                let id = 10000 + batch * 100 + i;
                format!("({id},1,1,1,1,1,1,1,1,{id})")
            })
            .collect::<Vec<_>>()
            .join(",");
        run(&exec, &format!("INSERT INTO events VALUES {values}"));
    }
    let filters = (0..8)
        .map(|n| format!("c{n} = 1"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let sql = format!("SELECT id FROM events WHERE {filters} AND target = 11999");
    let expected = rows(&exec, &sql);
    assert_eq!(expected, [vec![Some("11999".into())]]);
    let manager = omni_engine::secondary_index::IndexManager::new(db);
    for column in (0..8).map(|n| format!("c{n}")).chain(["target".to_owned()]) {
        manager
            .create_index(
                &column,
                "events",
                vec![(column.clone(), IndexFieldType::Integer)],
                false,
            )
            .unwrap();
        manager.rebuild_index(&column).unwrap();
    }
    for _ in 0..2 {
        let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {sql}"));
        assert!(analyzed.contains("Index Scan (target)"), "{analyzed}");
        assert_eq!(rows(&exec, &sql), expected);
    }
}

#[test]
fn tied_rare_indexes_get_another_sample_before_pruning() {
    use rand::{SeedableRng, rngs::SmallRng, seq::SliceRandom};

    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    let columns = (0..11).map(|n| format!("c{n}")).collect::<Vec<_>>();
    let schema = columns
        .iter()
        .map(|col| format!("{col} INTEGER"))
        .collect::<Vec<_>>()
        .join(",");
    run(
        &exec,
        &format!("CREATE TABLE events (id INTEGER PRIMARY KEY, {schema}, target INTEGER)"),
    );

    // Hide every match from the first 32 draws. Only target has one candidate.
    let mut order = (0..1000).collect::<Vec<_>>();
    order.shuffle(&mut SmallRng::seed_from_u64(1));
    let key = order[999];
    for batch in 0..10 {
        let values = (batch * 100..(batch + 1) * 100)
            .map(|i| {
                let hit = i == key || order[32..64].contains(&i);
                let values = format!("{},", u8::from(hit)).repeat(columns.len());
                format!("({},{values}{})", 10000 + i, u8::from(i == key))
            })
            .collect::<Vec<_>>()
            .join(",");
        run(&exec, &format!("INSERT INTO events VALUES {values}"));
    }
    let predicate = columns
        .iter()
        .map(|col| format!("{col} = 1"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let sql = format!("SELECT id FROM events WHERE {predicate} AND target = 1");
    let expected = rows(&exec, &sql);
    assert_eq!(expected, [vec![Some((10000 + key).to_string())]]);
    let manager = omni_engine::secondary_index::IndexManager::new(db);
    for name in columns.iter().map(String::as_str).chain(["target"]) {
        manager
            .create_index(
                name,
                "events",
                vec![(name.into(), IndexFieldType::Integer)],
                false,
            )
            .unwrap();
        manager.rebuild_index(name).unwrap();
        assert_eq!(
            manager.lookup(name, &["1".into()]).unwrap().len(),
            if name == "target" { 1 } else { 33 }
        );
    }
    for _ in 0..2 {
        let profile = plan(&exec, &format!("EXPLAIN ANALYZE {sql}"));
        assert!(profile.contains("Index Scan (target)"), "{profile}");
        assert!(profile.contains("rows examined=1,"), "{profile}");
        assert_eq!(rows(&exec, &sql), expected);
    }
}

fn examined(profile: &str) -> usize {
    let mut counts = profile.lines().filter_map(|line| {
        let (_, value) = line.split_once("rows examined=")?;
        Some(value.split_once(',').unwrap().0.parse().unwrap())
    });
    let count = counts.next().unwrap_or_else(|| panic!("{profile}"));
    assert!(counts.next().is_none(), "{profile}");
    count
}

#[test]
fn scan_profile_counts_visible_rows_before_filters_and_limit() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(
        &exec,
        "CREATE TABLE items (id TEXT PRIMARY KEY, flag INTEGER, ordinal INTEGER)",
    );
    run(
        &exec,
        "INSERT INTO items VALUES ('a',0,1),('b',1,2),('c',0,3),('d',1,4),('e',0,5),('f',1,6)",
    );
    for (predicate, method, visited, returned) in [
        ("id = 'd' AND flag = 0", "PK Lookup", 1, 0),
        ("id = 'missing'", "PK Lookup", 0, 0),
        ("flag = 1 LIMIT 1", "Seq Scan", 2, 1),
        ("flag = 1 LIMIT 1 OFFSET 1", "Seq Scan", 4, 1),
        ("flag = 1 LIMIT 1 OFFSET 3", "Seq Scan", 6, 0),
        ("flag = 9", "Seq Scan", 6, 0),
    ] {
        let sql = format!("SELECT id FROM items WHERE {predicate}");
        let text = plan(&exec, &format!("EXPLAIN ANALYZE {sql}"));
        assert!(text.contains(method), "{text}");
        assert_eq!(examined(&text), visited, "{text}");
        assert_eq!(rows(&exec, &sql).len(), returned);
        assert!(!plan(&exec, &format!("EXPLAIN {sql}")).contains("rows examined="));
    }
    let manager = omni_engine::secondary_index::IndexManager::new(db);
    manager
        .create_index(
            "flags",
            "items",
            vec![("flag".into(), IndexFieldType::Integer)],
            false,
        )
        .unwrap();
    manager.rebuild_index("flags").unwrap();
    let text = plan(
        &exec,
        "EXPLAIN ANALYZE SELECT id FROM items WHERE flag = 1 AND ordinal = 4",
    );
    assert!(
        text.contains("Index Scan (flags)") && text.contains("actual rows=1, rows examined=3,"),
        "{text}"
    );
    run(&exec, "CREATE TABLE other (id TEXT PRIMARY KEY)");
    run(&exec, "INSERT INTO other VALUES ('a')");
    let join = plan(
        &exec,
        "EXPLAIN ANALYZE SELECT items.id FROM items JOIN other ON items.id = other.id",
    );
    assert_eq!(join.matches("rows examined=").count(), 2, "{join}");
    assert!(
        join.contains("on items (est. rows=6, actual rows=6, rows examined=6,"),
        "{join}"
    );
    assert!(
        join.contains("on other (est. rows=1, actual rows=1, rows examined=1,"),
        "{join}"
    );
}

#[test]
fn limit_discounts_only_a_streaming_scan() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(
        &exec,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, flag INTEGER)",
    );
    let values = (100..200)
        .map(|id| format!("({id},{})", id % 2))
        .collect::<Vec<_>>()
        .join(",");
    run(&exec, &format!("INSERT INTO items VALUES {values}"));
    let manager = omni_engine::secondary_index::IndexManager::new(db);
    manager
        .create_index(
            "by_flag",
            "items",
            vec![("flag".into(), IndexFieldType::Integer)],
            false,
        )
        .unwrap();
    manager.rebuild_index("by_flag").unwrap();
    let zero = "SELECT id FROM items WHERE flag = 1 LIMIT 0";
    assert!(plan(&exec, &format!("EXPLAIN {zero}")).contains("Seq Scan on items"));
    let profile = plan(&exec, &format!("EXPLAIN ANALYZE {zero}"));
    assert!(
        profile.contains("Limit 0") && !profile.contains("Scan on items"),
        "{profile}"
    );
    for (projection, suffix, expected) in [
        ("id", "LIMIT 1", "Seq Scan"),
        ("id", "LIMIT 1 OFFSET 49", "Index Scan (by_flag)"),
        ("id", "ORDER BY id LIMIT 1", "Index Scan (by_flag)"),
        ("COUNT(*)", "LIMIT 1", "Index Scan (by_flag)"),
        ("id", "GROUP BY id LIMIT 1", "Index Scan (by_flag)"),
    ] {
        let query = format!("SELECT {projection} FROM items WHERE flag = 1 {suffix}");
        for explain in ["EXPLAIN", "EXPLAIN ANALYZE"] {
            let text = plan(&exec, &format!("{explain} {query}"));
            assert!(
                text.contains(&format!("{expected} on items")),
                "{query}: {text}"
            );
        }
    }
    assert_eq!(
        rows(&exec, "SELECT COUNT(*) FROM items WHERE flag = 1 LIMIT 1"),
        [vec![Some("50".into())]]
    );
}

#[test]
fn empty_table_estimates_zero_rows_until_populated() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    run(
        &exec,
        "CREATE TABLE empty_rows (id TEXT PRIMARY KEY, flag INTEGER)",
    );
    for suffix in ["", " WHERE id = 'a'", " WHERE flag = 1"] {
        let query = format!("EXPLAIN ANALYZE SELECT id FROM empty_rows{suffix}");
        let text = plan(&exec, &query);
        assert!(text.contains("est. rows=0, actual rows=0,"), "{text}");
    }
    let text = plan(&exec, "EXPLAIN ANALYZE SELECT COUNT(*) FROM empty_rows");
    assert!(
        text.contains("Aggregate [GROUP BY ] (est. rows=1, actual rows=1,"),
        "{text}"
    );
}

#[derive(Clone, Copy, Debug)]
enum Layout {
    Spread,
    Start,
    Middle,
    End,
}

fn seed_flags(
    exec: &SqlExecutor,
    size: usize,
    hits: usize,
    layout: Layout,
    padding: usize,
) -> Vec<String> {
    let (column, payload) = if padding == 0 {
        ("", String::new())
    } else {
        (", payload TEXT", format!(",'{}'", "x".repeat(padding)))
    };
    run(
        exec,
        &format!("CREATE TABLE items (id INTEGER PRIMARY KEY, flag INTEGER{column})"),
    );
    let mut expected = Vec::new();
    for batch in 0..size / 100 {
        let values = (batch * 100..(batch + 1) * 100)
            .map(|i| {
                let hit = match layout {
                    Layout::Spread => (i * 37) % size < hits,
                    Layout::Start => i < hits,
                    Layout::Middle => ((size - hits) / 2..(size - hits) / 2 + hits).contains(&i),
                    Layout::End => i >= size - hits,
                };
                let id = i + 10000;
                if hit {
                    expected.push(id.to_string());
                }
                format!("({id},{}{payload})", i32::from(hit))
            })
            .collect::<Vec<_>>()
            .join(",");
        run(exec, &format!("INSERT INTO items VALUES {values}"));
    }
    expected
}

#[test]
fn limit_accounts_for_where_matches_start_in_key_order() {
    for (clustered, method) in [(true, "Index Scan (flags)"), (false, "Seq Scan")] {
        let (db, _dir) = open_temp_db();
        let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
        let expected = seed_flags(
            &exec,
            2000,
            100,
            if clustered {
                Layout::End
            } else {
                Layout::Spread
            },
            0,
        );
        let manager = omni_engine::secondary_index::IndexManager::new(db);
        manager
            .create_index(
                "flags",
                "items",
                vec![("flag".into(), IndexFieldType::Integer)],
                false,
            )
            .unwrap();
        manager.rebuild_index("flags").unwrap();
        let sql = "SELECT id FROM items WHERE flag = 1 LIMIT 1";
        for explain in ["EXPLAIN", "EXPLAIN ANALYZE"] {
            let text = plan(&exec, &format!("{explain} {sql}"));
            assert!(text.contains(&format!("{method} on items")), "{text}");
        }
        let profile = plan(&exec, &format!("EXPLAIN ANALYZE {sql}"));
        assert_eq!(
            examined(&profile),
            if clustered { 100 } else { 1 },
            "{profile}"
        );
        assert_eq!(rows(&exec, sql), [vec![Some(expected[0].clone())]]);
    }
}

#[test]
fn limit_equal_to_output_uses_the_actual_match_position() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(
        &exec,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, flag INTEGER, rank_id INTEGER)",
    );
    let values = (0..100)
        .map(|i| format!("({},{},{i})", 100 + i, i % 2))
        .collect::<Vec<_>>()
        .join(",");
    run(&exec, &format!("INSERT INTO items VALUES {values}"));
    let manager = omni_engine::secondary_index::IndexManager::new(db);
    manager
        .create_index(
            "flags",
            "items",
            vec![("flag".into(), IndexFieldType::Integer)],
            false,
        )
        .unwrap();
    manager.rebuild_index("flags").unwrap();
    for (rank, expected) in [(50, "Seq Scan"), (98, "Index Scan (flags)")] {
        let query = format!("SELECT id FROM items WHERE flag = 0 AND rank_id = {rank} LIMIT 1");
        let text = plan(&exec, &format!("EXPLAIN ANALYZE {query}"));
        assert!(
            text.contains(&format!("{expected} on items (est. rows=1, actual rows=1,")),
            "{text}"
        );
        assert_eq!(rows(&exec, &query), [vec![Some((100 + rank).to_string())]]);
    }
}

#[test]
fn limit_zero_skips_a_text_primary_key_lookup() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(&exec, "CREATE TABLE items (id TEXT PRIMARY KEY)");
    let prefix = exec.catalog.get_table("items").unwrap().row_prefix();
    let mut batch = omni_engine::WriteBatch::new();
    for id in 10000..11000 {
        batch
            .set(&format!("{prefix}{id}"), format!(r#"{{"id":"{id}"}}"#))
            .unwrap();
    }
    batch
        .set(&format!("{prefix}z"), "invalid JSON".into())
        .unwrap();
    db.commit_batch(&batch).unwrap();
    let query = "SELECT id FROM items WHERE id = 'z'";
    let Err(err) = exec.execute(&parse_sql(query).unwrap()) else {
        panic!("expected a malformed row error")
    };
    assert!(err.contains("decode"), "{err}");
    for suffix in ["LIMIT 0", "LIMIT 0 OFFSET 1"] {
        let sql = format!("{query} {suffix}");
        assert_eq!(rows(&exec, &sql), Vec::<Vec<Option<String>>>::new());
        let text = plan(&exec, &format!("EXPLAIN ANALYZE {sql}"));
        assert!(
            text.contains("Limit 0") && !text.contains("PK Lookup"),
            "{text}"
        );
        let text = plan(&exec, &format!("EXPLAIN {sql}"));
        assert!(!text.contains("PK Lookup"), "{text}");
    }
    for invalid in [
        "SELECT missing FROM items LIMIT 0",
        "SELECT id FROM missing LIMIT 0",
    ] {
        assert!(exec.execute(&parse_sql(invalid).unwrap()).is_err());
    }
}

#[test]
fn limit_zero_keeps_table_validation_in_both_executors() {
    use omni_engine::plan_exec::PlanExecutor;
    let (db, _dir) = open_temp_db();
    let catalog = Arc::new(Catalog::new(db.clone()));
    let exec = SqlExecutor::new(db.clone(), catalog.clone());
    run(&exec, "CREATE TABLE items (id TEXT PRIMARY KEY)");
    let prefix = catalog.get_table("items").unwrap().row_prefix();
    let mut batch = omni_engine::WriteBatch::new();
    batch
        .set(&format!("{prefix}z"), "invalid JSON".into())
        .unwrap();
    db.commit_batch(&batch).unwrap();
    for table in ["items", "missing"] {
        let plan = PlanNode::Limit {
            child: Box::new(PlanNode::Scan {
                table: table.into(),
                access: AccessMethod::PkLookup {
                    key_value: "z".into(),
                },
                filter: None,
                estimated_rows: 1,
                estimated_cost: 1.0,
            }),
            count: 0,
        };
        let direct = PlanExecutor::for_plan(db.clone(), catalog.clone(), &plan).execute_plan(&plan);
        let streaming = omni_engine::volcano::try_compile_plan(&plan, &db, &catalog)
            .and_then(|mut iter| iter.try_collect_all());
        for result in [direct, streaming] {
            if table == "items" {
                assert_eq!(result.unwrap(), Vec::<omni_engine::sql_exec::Row>::new());
            } else {
                assert!(result.unwrap_err().contains("missing"));
            }
        }
    }
}

#[test]
fn limit_with_offset_uses_the_position_of_the_last_requested_match() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    run(
        &exec,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, flag INTEGER)",
    );
    run(
        &exec,
        "INSERT INTO items VALUES (1,1),(2,0),(3,1),(4,0),(5,0),(6,0)",
    );
    for (offset, cost) in [(0, "1.1"), (1, "3.3"), (2, "6.6")] {
        let query = format!("SELECT id FROM items WHERE flag = 1 LIMIT 1 OFFSET {offset}");
        let text = plan(&exec, &format!("EXPLAIN {query}"));
        assert!(text.contains(&format!("rows=2, cost={cost}")), "{text}");
    }
}

fn median_plan_us(db: &Arc<OmniKV>, catalog: &Arc<Catalog>, sql: &str, cold: bool) -> u128 {
    let stmt = parse_sql(&format!("EXPLAIN {sql}")).unwrap();
    let mut exec = SqlExecutor::new(db.clone(), catalog.clone());
    exec.execute(&stmt).unwrap();
    let mut times = [0; 7];
    for elapsed in &mut times {
        if cold {
            exec = SqlExecutor::new(db.clone(), catalog.clone());
        }
        let start = std::time::Instant::now();
        exec.execute(&stmt).unwrap();
        *elapsed = start.elapsed().as_micros();
    }
    times.sort_unstable();
    times[3]
}

fn median_scan_us(
    db: &Arc<OmniKV>,
    catalog: &Arc<Catalog>,
    index_id: u32,
    where_clause: Option<&omni_engine::sql::WhereExpr>,
    target: Option<usize>,
    expected: &[String],
) -> (u128, u128) {
    use std::time::Instant;
    let measure = |access| {
        let node = PlanNode::Scan {
            table: "items".into(),
            access,
            filter: where_clause.cloned(),
            estimated_rows: 0,
            estimated_cost: 0.0,
        };
        let start = Instant::now();
        let mut scan = omni_engine::volcano::compile_plan(&node, db, catalog);
        let mut ids = Vec::new();
        while Some(ids.len()) != target {
            let Some(mut row) = scan.try_next_row().unwrap() else {
                break;
            };
            ids.push(row.remove("id").flatten().unwrap());
        }
        let elapsed = start.elapsed().as_micros();
        assert_eq!(ids, expected);
        elapsed
    };
    let index = || {
        measure(AccessMethod::IndexScan {
            index_name: "flags".into(),
            index_id,
        })
    };
    let seq = || measure(AccessMethod::SeqScan);
    let mut times = (0..7)
        .map(|i| {
            if i % 2 == 0 {
                (seq(), index())
            } else {
                let t = index();
                (seq(), t)
            }
        })
        .collect::<Vec<_>>();
    times.sort_unstable_by_key(|pair| pair.0);
    let seq_us = times[3].0;
    times.sort_unstable_by_key(|pair| pair.1);
    let index_us = times[3].1;
    (seq_us, index_us)
}

#[test]
#[ignore = "manual scan cost comparison"]
fn compare_scan_costs() {
    use Layout::*;
    use omni_engine::sql::SqlStatement;
    for (size, hits, layout, padding) in [
        (100, 50, Spread, 0),
        (2000, 10, Spread, 0),
        (2000, 100, Spread, 0),
        (2000, 100, Start, 0),
        (2000, 100, Middle, 0),
        (2000, 100, End, 0),
        (2000, 1000, Spread, 0),
        (2000, 1000, End, 0),
        (2000, 1900, Spread, 0),
        (2000, 100, Spread, 1024),
        (2000, 100, Middle, 1024),
        (2000, 100, End, 1024),
    ] {
        let (db, _dir) = open_temp_db();
        let catalog = Arc::new(Catalog::new(db.clone()));
        let exec = SqlExecutor::new(db.clone(), catalog.clone());
        let expected = seed_flags(&exec, size, hits, layout, padding);
        let manager = omni_engine::secondary_index::IndexManager::new(db.clone());
        let index_id = manager
            .create_index(
                "flags",
                "items",
                vec![("flag".into(), IndexFieldType::Integer)],
                false,
            )
            .unwrap();
        manager.rebuild_index("flags").unwrap();
        let candidates = manager.lookup("flags", &["1".into()]).unwrap().len();
        assert_eq!(candidates, hits);
        for (limit, offset) in [(None, 0), (Some(1), 0), (Some(10), 0), (Some(5), hits / 2)] {
            let suffix = limit.map_or_else(String::new, |n| format!(" LIMIT {n} OFFSET {offset}"));
            let target = limit.map(|n| n + offset);
            let last = target.unwrap_or(candidates).min(candidates);
            let seq_visits = match target {
                Some(k) if k <= candidates => expected[k - 1].parse::<usize>().unwrap() - 10000 + 1,
                _ => size,
            };
            let sql = format!("SELECT id FROM items WHERE flag = 1{suffix}");
            let SqlStatement::Select { where_clause, .. } = parse_sql(&sql).unwrap() else {
                unreachable!()
            };
            let cold_us = median_plan_us(&db, &catalog, &sql, true);
            let warm_us = median_plan_us(&db, &catalog, &sql, false);
            let chosen = plan(&exec, &format!("EXPLAIN ANALYZE {sql}"));
            let visited = examined(&chosen);
            let indexed = chosen.contains("Index Scan");
            assert_eq!(
                visited,
                if indexed { candidates } else { seq_visits },
                "{sql}: {chosen}"
            );
            let actual = rows(&exec, &sql)
                .into_iter()
                .map(|mut row| row.remove(0).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(actual, expected[offset..last]);
            let (seq_us, index_us) = median_scan_us(
                &db,
                &catalog,
                index_id,
                where_clause.as_ref(),
                target,
                &expected[..last],
            );
            let scan = chosen.lines().find(|s| s.contains("Scan")).unwrap().trim();
            println!(
                "{size} rows, {candidates} candidates, layout={layout:?} padding={padding} limit={limit:?} offset={offset} first={} seq_visits={seq_visits} cold_us={cold_us} warm_us={warm_us} seq_us={seq_us} index_us={index_us} {scan}",
                expected[0].parse::<usize>().unwrap() - 10000 + 1
            );
        }
    }
}

#[test]
#[ignore = "manual comparison of fresh and reused planner statistics"]
fn compare_statistics_refresh() {
    use std::time::Instant;
    for size in [500, 10000] {
        let (db, _dir) = open_temp_db();
        let catalog = Arc::new(Catalog::new(db.clone()));
        let exec = SqlExecutor::new(db.clone(), catalog.clone());
        seed_flags(&exec, size, size / 10, Layout::Spread, 0);
        db.compact_sstables().unwrap();
        let stmt = parse_sql("EXPLAIN SELECT id FROM items WHERE flag = 1 LIMIT 5").unwrap();
        let measure = |executor: &SqlExecutor| {
            let start = Instant::now();
            let ExecResult::Rows { rows, .. } = executor.execute(&stmt).unwrap() else {
                panic!()
            };
            (start.elapsed().as_micros(), rows)
        };
        measure(&exec);
        for mode in ["unrelated", "append", "update", "late_update", "delete"] {
            let mut reused = Vec::new();
            let mut fresh = Vec::new();
            for i in 0..21 {
                let id = 20000 + i;
                match mode {
                    "unrelated" => {
                        let mut batch = omni_engine::WriteBatch::new();
                        batch.set("unrelated", id.to_string()).unwrap();
                        db.commit_batch(&batch).unwrap();
                    }
                    "append" => {
                        run(&exec, &format!("INSERT INTO items VALUES ({id},1)"));
                    }
                    "update" | "late_update" => {
                        let row = if mode == "update" { i } else { size - 1 - i };
                        let flag = usize::from((row * 37) % size >= size / 10);
                        run(
                            &exec,
                            &format!("UPDATE items SET flag = {flag} WHERE id = {}", 10000 + row),
                        );
                    }
                    _ => {
                        run(&exec, &format!("DELETE FROM items WHERE id = {id}"));
                    }
                }
                let cold = SqlExecutor::new(db.clone(), catalog.clone());
                let ((a, left), (b, right)) = if i % 2 == 0 {
                    (measure(&exec), measure(&cold))
                } else {
                    let b = measure(&cold);
                    (measure(&exec), b)
                };
                assert_eq!(left, right, "size={size} mode={mode} step={i}");
                reused.push(a);
                fresh.push(b);
            }
            reused.sort_unstable();
            fresh.sort_unstable();
            println!(
                "size={size} mode={mode} reused_us={} fresh_us={}",
                reused[10], fresh[10]
            );
        }
    }
}

#[test]
fn sequential_scan_wins_an_exact_cost_tie() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, qty INTEGER)",
    );
    let values = (1..=50)
        .map(|id| format!("({id},{id})"))
        .collect::<Vec<_>>()
        .join(",");
    run(&exec, &format!("INSERT INTO events VALUES {values}"));
    let manager = omni_engine::secondary_index::IndexManager::new(db);
    manager
        .create_index(
            "qty_idx",
            "events",
            vec![("qty".into(), IndexFieldType::Integer)],
            false,
        )
        .unwrap();
    manager.rebuild_index("qty_idx").unwrap();
    for (limit, method) in [
        (39, "Index Scan (qty_idx)"),
        (40, "Seq Scan"),
        (41, "Seq Scan"),
    ] {
        let query = format!("SELECT id FROM events WHERE qty <= {limit}");
        let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {query}"));
        assert!(
            analyzed.contains(&format!(
                "{method} on events (est. rows={limit}, actual rows={limit},"
            )),
            "{analyzed}"
        );
    }
}

#[test]
fn correlated_matches_in_the_tail_are_estimated_together() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, region TEXT, postal_group TEXT)",
    );
    for batch in 0..40 {
        let values = (0..100)
            .map(|i| {
                let id = 10000 + batch * 100 + i;
                if batch >= 10 && i % 3 == 0 {
                    format!("({id},'south','S')")
                } else {
                    format!("({id},'north','N')")
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        run(&exec, &format!("INSERT INTO events VALUES {values}"));
    }
    let query = "SELECT id FROM events WHERE region = 'south' AND postal_group = 'S'";
    let actual = rows(&exec, query).len();
    assert_eq!(actual, 1020);
    let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {query}"));
    let scan = analyzed
        .lines()
        .find(|s| s.contains("Scan on events"))
        .unwrap();
    let estimate = scan
        .split_once("est. rows=")
        .unwrap()
        .1
        .split(',')
        .next()
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let independent = actual * actual / 4000;
    assert!(
        estimate.abs_diff(actual) < independent.abs_diff(actual) / 2,
        "{scan}"
    );
}

#[test]
fn index_cost_tracks_inclusive_candidates_before_filtering() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, category INTEGER, status INTEGER)",
    );
    let values = (1..=100)
        .map(|id| {
            format!(
                "({id},{},{})",
                if id == 100 { 2 } else { i32::from(id <= 50) },
                i32::from(id == 42)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    run(&exec, &format!("INSERT INTO events VALUES {values}"));
    let manager = omni_engine::secondary_index::IndexManager::new(db.clone());
    manager
        .create_index(
            "category_idx",
            "events",
            vec![("CATEGORY".into(), IndexFieldType::Integer)],
            false,
        )
        .unwrap();
    manager.rebuild_index("category_idx").unwrap();
    let indexed = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    let cost = |filter: &str, expected: usize| {
        let sql = format!("SELECT id FROM events WHERE {filter}");
        let explained = plan(&indexed, &format!("EXPLAIN {sql}"));
        let scan = explained
            .lines()
            .find(|line| line.contains("Index Scan (category_idx)"))
            .unwrap_or_else(|| panic!("{explained}"));
        assert!(scan.contains(&format!("rows={expected},")), "{scan}");
        let analyzed = plan(&indexed, &format!("EXPLAIN ANALYZE {sql}"));
        assert!(
            analyzed.contains(&format!(
                "Index Scan (category_idx) on events (est. rows={expected}, actual rows={expected},"
            )),
            "{analyzed}"
        );
        scan.split_once("cost=")
            .unwrap()
            .1
            .trim_end_matches(')')
            .parse::<f64>()
            .unwrap()
    };
    let common = cost("category = 1", 50);
    let rare = cost("category = 2", 1);
    assert!(common > rare);
    assert_eq!(common, cost("category = 1 AND status = 1", 1));
    assert_eq!(common, cost("events.category = 1 AND status = 1", 1));
    assert_eq!(
        common,
        cost("category >= 1 AND category <= 1 AND status = 1", 1)
    );
    assert_eq!(cost("category >= 1", 51), cost("category > 1", 1));
    let complex = format!("category = 2{}", " AND id IS NOT NULL".repeat(16));
    assert_eq!(rare, cost(&complex, 1));
    assert_eq!(
        rows(
            &indexed,
            "SELECT id FROM events WHERE category = 1 AND status = 1"
        ),
        [vec![Some("42".into())]]
    );
}

#[test]
fn indexed_and_sequential_scans_agree_on_filtered_rows() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(
        &exec,
        "CREATE TABLE sales (id INTEGER PRIMARY KEY, qty INTEGER, label TEXT)",
    );
    run(
        &exec,
        "INSERT INTO sales VALUES (1,5,'A'),(2,4,'A'),(3,5,'B'),(4,5,'A'),(5,NULL,'A'),(6,4,'A'),(7,1,'B'),(8,2,'B'),(9,3,'A')",
    );
    let sql = "SELECT id FROM sales WHERE qty >= 4 AND label = 'A' ORDER BY id";
    let expected = ["1", "2", "4", "6"].map(|id| vec![Some(id.to_string())]);
    let check = |view: &SqlExecutor, path: &str| {
        let analyzed = plan(view, &format!("EXPLAIN ANALYZE {sql}"));
        assert!(
            analyzed.contains(&format!("{path} on sales (est. rows=4, actual rows=4,")),
            "{analyzed}"
        );
        assert_eq!(rows(view, sql), expected);
    };
    check(&exec, "Seq Scan");
    let manager = omni_engine::secondary_index::IndexManager::new(db.clone());
    manager
        .create_index(
            "qty_idx",
            "sales",
            vec![("qty".into(), IndexFieldType::Integer)],
            false,
        )
        .unwrap();
    manager.rebuild_index("qty_idx").unwrap();
    let indexed = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    check(&indexed, "Index Scan (qty_idx)");
}

#[test]
fn estimates_include_matches_past_the_first_thousand_keys() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, flag INTEGER)",
    );
    for batch in 0..20 {
        let values = (0..100)
            .map(|i| format!("({},{})", 10000 + batch * 100 + i, i32::from(batch >= 10)))
            .collect::<Vec<_>>()
            .join(",");
        run(&exec, &format!("INSERT INTO events VALUES {values}"));
    }
    let query = "SELECT id FROM events WHERE flag = 1";
    let analyzed = plan(&exec, &format!("EXPLAIN ANALYZE {query}"));
    assert!(
        analyzed.contains("Scan on events (est. rows=1000, actual rows=1000,"),
        "{analyzed}"
    );
    let mixed = "EXPLAIN SELECT id FROM events WHERE flag = 0 OR id >= 11500";
    let first = plan(&exec, mixed);
    assert_eq!(first, plan(&exec, mixed));
    let estimated: usize = first
        .split_once("rows=")
        .unwrap()
        .1
        .split(',')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert!((1350..=1650).contains(&estimated), "{first}");
    assert_eq!(
        rows(&exec, mixed.strip_prefix("EXPLAIN ").unwrap()).len(),
        1500
    );
}

#[test]
fn estimates_a_long_conjunction_without_assuming_independence() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    let columns = (0..24)
        .map(|i| format!("c{i} INTEGER"))
        .collect::<Vec<_>>()
        .join(",");
    run(
        &exec,
        &format!("CREATE TABLE flags (id INTEGER PRIMARY KEY,{columns})"),
    );
    let values = (1..=100)
        .map(|i| {
            let flags = if i <= 82 { ",1" } else { ",0" };
            format!("({i}{})", flags.repeat(24))
        })
        .collect::<Vec<_>>()
        .join(",");
    run(&exec, &format!("INSERT INTO flags VALUES {values}"));
    let filter = (0..24)
        .map(|i| format!("c{i} = 1"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let analyzed = plan(
        &exec,
        &format!("EXPLAIN ANALYZE SELECT id FROM flags WHERE {filter}"),
    );
    assert!(
        analyzed.contains("est. rows=82, actual rows=82,"),
        "{analyzed}"
    );
}

#[test]
fn complex_filter_uses_distinct_counts_when_sampling_is_disabled() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    run(
        &exec,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, kind INTEGER)",
    );
    run(
        &exec,
        "INSERT INTO items VALUES (1,1),(2,1),(3,1),(4,2),(5,2),(6,2),(7,NULL),(8,NULL)",
    );
    let predicate = format!("kind = 1{}", " AND id IS NOT NULL".repeat(16));
    let analyzed = plan(
        &exec,
        &format!("EXPLAIN ANALYZE SELECT id FROM items WHERE {predicate}"),
    );
    assert!(
        analyzed.contains("Scan on items (est. rows=3, actual rows=3,"),
        "{analyzed}"
    );
}

#[test]
fn malformed_optional_tail_does_not_break_a_limited_scan() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    run(
        &exec,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, flag INTEGER)",
    );
    let prefix = exec.catalog.get_table("events").unwrap().row_prefix();
    let mut batch = omni_engine::WriteBatch::new();
    for id in 10000..11000 {
        batch
            .set(
                &format!("{prefix}{id}"),
                format!(r#"{{"id":"{id}","flag":"1"}}"#),
            )
            .unwrap();
    }
    batch
        .set(&format!("{prefix}11000"), "invalid JSON".to_string())
        .unwrap();
    db.commit_batch(&batch).unwrap();
    let query = "SELECT id FROM events WHERE flag = 1";
    assert_eq!(
        rows(&exec, &format!("{query} LIMIT 1")),
        [vec![Some("10000".into())]]
    );
    let Err(error) = exec.execute(&parse_sql(query).unwrap()) else {
        panic!("full scan missed a malformed row");
    };
    assert!(error.contains("row decode failed"), "{error}");
    let mut corrupt = omni_engine::WriteBatch::new();
    corrupt
        .set(&format!("{prefix}10000"), "invalid JSON".to_string())
        .unwrap();
    db.commit_batch(&corrupt).unwrap();
    let Err(error) = exec.execute(&parse_sql(&format!("{query} LIMIT 1")).unwrap()) else {
        panic!("prefix corruption must fail planning");
    };
    assert!(error.contains("during statistics collection"), "{error}");
}

#[test]
fn tail_estimate_is_independent_of_which_category_has_wide_rows() {
    let (db, _dir) = open_temp_db();
    let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
    let estimate = |table: &str, wide: usize| {
        run(
            &exec,
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, flag INTEGER, payload TEXT)"),
        );
        let prefix = exec.catalog.get_table(table).unwrap().row_prefix();
        let mut batch = omni_engine::WriteBatch::new();
        let padding = "x".repeat(960);
        for i in 0..5000 {
            let id = i + 10000;
            let flag = i % 2;
            let payload = if i >= 1000 && flag == wide {
                &padding[..]
            } else {
                ""
            };
            batch
                .set(
                    &format!("{prefix}{id}"),
                    format!(r#"{{"id":"{id}","flag":"{flag}","payload":"{payload}"}}"#),
                )
                .unwrap();
        }
        db.commit_batch(&batch).unwrap();
        [
            ("flag = 1", 2500),
            ("id >= 12500", 2500),
            ("flag = 1 OR id < 14900", 4950),
        ]
        .map(|(predicate, actual)| {
            let sql = format!("EXPLAIN ANALYZE SELECT id FROM {table} WHERE {predicate}");
            let analyzed = plan(&exec, &sql);
            let scan = analyzed
                .lines()
                .find(|line| line.contains("Scan on"))
                .unwrap();
            assert!(scan.contains(&format!("actual rows={actual},")), "{scan}");
            let predicted = scan
                .split_once("est. rows=")
                .unwrap()
                .1
                .split(',')
                .next()
                .unwrap()
                .parse::<usize>()
                .unwrap();
            eprintln!("{table} {predicate}: estimated {predicted}, returned {actual}");
            assert!(predicted.abs_diff(actual) <= 1000, "{scan}");
            predicted
        })
    };
    assert_eq!(estimate("wide_hits", 1), estimate("narrow_hits", 0));
}

#[test]
fn sql_ast_golden_outputs_cover_common_statement_paths() {
    let cases = [
        (
            "INSERT INTO users (id, name, active) VALUES (1, 'Alice', TRUE)",
            r#"Insert { table: "users", columns: ["id", "name", "active"], values: [[Integer(1), Text("Alice"), Boolean(true)]] }"#,
        ),
        (
            "SELECT id, name FROM users WHERE status = 'active' AND age >= 18 ORDER BY name DESC LIMIT 10 OFFSET 5",
            r#"Select { columns: [Named("id"), Named("name")], from: Table("users"), where_clause: Some(And(Comparison { column: "status", op: Eq, value: Text("active") }, Comparison { column: "age", op: Gte, value: Integer(18) })), group_by: [], having: None, order_by: [OrderByItem { column: "name", desc: true }], limit: Some(10), offset: Some(5) }"#,
        ),
        (
            "UPDATE users SET name = 'Bob' WHERE id = 1",
            r#"Update { table: "users", assignments: [("name", Text("Bob"))], where_clause: Some(Comparison { column: "id", op: Eq, value: Integer(1) }) }"#,
        ),
        (
            "DELETE FROM users WHERE id = 1",
            r#"Delete { table: "users", where_clause: Some(Comparison { column: "id", op: Eq, value: Integer(1) }) }"#,
        ),
    ];

    for (sql, expected_debug) in cases {
        let statement =
            parse_sql(sql).unwrap_or_else(|err| panic!("parse failed for {sql}: {err}"));
        assert_eq!(format!("{statement:?}"), expected_debug, "{sql}");
    }
}

#[test]
fn unsupported_sql_returns_clear_contract_errors() {
    let cases = [
        (
            "ALTER TABLE users ADD COLUMN age INTEGER",
            "Unsupported: ALTER",
        ),
        (
            "SELECT * FROM users WHERE age BETWEEN 18 AND 65",
            "Unknown operator: BETWEEN",
        ),
        ("SELECT id users", "Expected FROM"),
    ];

    for (sql, expected_error) in cases {
        let error = parse_sql(sql).expect_err(sql);
        assert!(
            error.contains(expected_error),
            "expected {expected_error:?} in error {error:?} for {sql}"
        );
    }
}

#[test]
fn planner_selects_primary_key_lookup_for_id_equality() {
    let plan = optimize("SELECT * FROM users WHERE id = 42", vec![]);

    match scan_access(&plan) {
        AccessMethod::PkLookup { key_value } => assert_eq!(key_value, "42"),
        other => panic!("expected primary-key lookup, got {other:?}"),
    }
}

#[test]
fn planner_selects_secondary_index_scan_for_indexed_predicate() {
    let email_index = secondary_index(7, "users_email_idx", "email", IndexFieldType::String);
    let plan = optimize(
        "SELECT * FROM users WHERE email = 'alice@example.com'",
        vec![email_index],
    );

    match scan_access(&plan) {
        AccessMethod::IndexScan {
            index_name,
            index_id,
        } => {
            assert_eq!(index_name, "users_email_idx");
            assert_eq!(*index_id, 7);
        }
        other => panic!("expected secondary-index scan, got {other:?}"),
    }
}

#[test]
fn planner_selects_index_scan_for_range_predicate_when_index_exists() {
    let age_index = secondary_index(8, "users_age_idx", "age", IndexFieldType::Integer);
    let plan = optimize("SELECT * FROM users WHERE age >= 18", vec![age_index]);

    match scan_access(&plan) {
        AccessMethod::IndexScan {
            index_name,
            index_id,
        } => {
            assert_eq!(index_name, "users_age_idx");
            assert_eq!(*index_id, 8);
        }
        other => panic!("expected range predicate to use age index, got {other:?}"),
    }
}

#[test]
fn planner_falls_back_to_seq_scan_without_matching_index() {
    let name_index = secondary_index(9, "users_name_idx", "name", IndexFieldType::String);
    let plan = optimize(
        "SELECT * FROM users WHERE email = 'missing@example.com'",
        vec![name_index],
    );

    assert!(
        matches!(scan_access(&plan), AccessMethod::SeqScan),
        "expected sequential scan fallback, got {:?}",
        scan_access(&plan)
    );
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "This regression covers the complete SQL secondary-index lifecycle in one isolated database."
)]
fn sql_dml_maintains_and_executes_secondary_indexes() {
    let (db, _dir) = open_temp_db();
    let catalog = Arc::new(Catalog::new(db.clone()));
    let executor = SqlExecutor::new(db.clone(), catalog);
    executor
        .execute(
            &parse_sql("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, age INTEGER)")
                .unwrap(),
        )
        .expect("create table");
    executor
        .execute(&parse_sql("INSERT INTO users VALUES (1, 'old@example.com', 19)").unwrap())
        .expect("insert initial row");

    let index_manager = omni_engine::secondary_index::IndexManager::new(db.clone());
    index_manager
        .create_index(
            "users_email_idx",
            "users",
            vec![("email".into(), IndexFieldType::String)],
            true,
        )
        .expect("create index");
    index_manager
        .rebuild_index("users_email_idx")
        .expect("rebuild index");
    index_manager
        .create_index(
            "users_age_idx",
            "users",
            vec![("age".into(), IndexFieldType::Integer)],
            false,
        )
        .expect("create numeric index");
    index_manager
        .rebuild_index("users_age_idx")
        .expect("rebuild numeric index");

    // Reopen the catalog so the SQL executor sees the persisted index catalog.
    let executor = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
    assert_eq!(
        index_manager
            .lookup("users_email_idx", &[serde_json::json!("old@example.com")])
            .unwrap(),
        vec!["1".to_string()]
    );
    executor
        .execute(&parse_sql("INSERT INTO users VALUES (2, 'new@example.com', 30)").unwrap())
        .expect("indexed insert");

    let ExecResult::Rows { rows, .. } = executor
        .execute(&parse_sql("SELECT id FROM users WHERE email = 'new@example.com'").unwrap())
        .expect("indexed select")
    else {
        panic!("expected rows");
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("2"));

    let ExecResult::Rows { rows, .. } = executor
        .execute(
            &parse_sql("SELECT id FROM users WHERE age >= 20 AND age <= 40 ORDER BY id").unwrap(),
        )
        .expect("numeric indexed range select")
    else {
        panic!("expected numeric range rows");
    };
    assert_eq!(
        rows.into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        vec![Some("2".to_string())]
    );

    executor
        .execute(&parse_sql("UPDATE users SET email = 'updated@example.com' WHERE id = 2").unwrap())
        .expect("indexed update");
    assert_eq!(
        index_manager
            .lookup("users_email_idx", &[serde_json::json!("new@example.com")])
            .unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        index_manager
            .lookup(
                "users_email_idx",
                &[serde_json::json!("updated@example.com")]
            )
            .unwrap(),
        vec!["2".to_string()]
    );
    executor
        .execute(&parse_sql("UPDATE users SET email = 'updated@example.com' WHERE id = 2").unwrap())
        .expect("unchanged indexed update");
    assert_eq!(
        index_manager
            .lookup(
                "users_email_idx",
                &[serde_json::json!("updated@example.com")]
            )
            .unwrap(),
        vec!["2".to_string()]
    );

    let duplicate = executor
        .execute(&parse_sql("INSERT INTO users VALUES (3, 'updated@example.com', 40)").unwrap());
    assert!(
        duplicate.is_err(),
        "unique index must reject duplicate values"
    );

    executor
        .execute(&parse_sql("DELETE FROM users WHERE id = 2").unwrap())
        .expect("indexed delete");
    assert_eq!(
        index_manager
            .lookup(
                "users_email_idx",
                &[serde_json::json!("updated@example.com")]
            )
            .unwrap(),
        Vec::<String>::new()
    );
}

#[test]
fn optimized_plan_cache_invalidation_drops_cached_plans() {
    let cache = PlanCache::new(4);
    let plan = optimize("SELECT * FROM users WHERE id = 42", vec![]);
    let query = "SELECT * FROM users WHERE id = 42";

    cache.put(query.to_string(), plan);
    assert!(cache.get(query).is_some(), "plan should be cached");

    cache.invalidate();
    assert!(cache.get(query).is_none(), "plan should be invalidated");
}

#[test]
fn prepared_query_cache_clear_resets_plans_and_statistics() {
    let (db, _dir) = open_temp_db();
    let engine = QueryEngine::new(db, 4);
    let query = "SELECT * WHERE key = $1";

    let first = engine.prepare(query).expect("first prepare");
    let second = engine.prepare(query).expect("second prepare");

    assert_ne!(first.id, second.id);
    assert_eq!(engine.cache_stats(), (1, 1, 1));

    engine.clear_cache();
    assert_eq!(engine.cache_stats(), (0, 0, 0));

    let third = engine.prepare(query).expect("third prepare after clear");
    assert_ne!(second.id, third.id);
    assert_eq!(engine.cache_stats(), (0, 1, 1));
}
